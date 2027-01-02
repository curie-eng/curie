"""Contract tests for the compose release generator (compose/generate_release_compose.py).

The generator turns compose.dev.yaml into a self-contained release compose file via
three text transforms: (1) replace the curie-worker build overlay with a pinned
worker-local image, (2) inline otel/collector-config.yaml as a top-level `configs:`
block (re-indented 6 spaces, `${env:` escaped to `$${env:`) and repoint the
otel-collector service at it, and (3) pin every ghcr curie-* image tag to the
release version. These tests assert on those transforms and on invariants preserved
from the dev stack. They deliberately do NOT compare byte-for-byte against the
hand-maintained compose.release.yaml, which has drifted from dev.
"""

import importlib.util
import json
import os
import re
import shutil
import subprocess
import sys
import textwrap
from pathlib import Path

import pytest
import yaml

REPO_ROOT = Path(__file__).resolve().parents[2]
SCRIPT = REPO_ROOT / "compose" / "generate_release_compose.py"
DEV_PATH = REPO_ROOT / "compose.dev.yaml"
OTEL_PATH = REPO_ROOT / "otel" / "collector-config.yaml"
# Artifacts that must carry the SAME data-tier image pins as compose (#2319).
CHART_VALUES_PATH = REPO_ROOT / "charts" / "curie" / "values.yaml"
CI_WORKFLOW_PATH = REPO_ROOT / ".github" / "workflows" / "ci.yaml"

DEV_TEXT = DEV_PATH.read_text()
OTEL_TEXT = OTEL_PATH.read_text()

CURIE_LATEST_RE = re.compile(r"ghcr\.io/curie-eng/curie-[a-z-]+:latest")
CURIE_IMAGE_RE = re.compile(r"ghcr\.io/curie-eng/curie-[a-z-]+:(\S+)")
# `${env:` not preceded by a `$` -> an UNescaped collector-config reference.
UNESCAPED_ENV_RE = re.compile(r"(?<!\$)\$\{env:")


def load_generate():
    """Import the standalone generator script by path (compose/ is not on sys.path)."""
    spec = importlib.util.spec_from_file_location("generate_release_compose", SCRIPT)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module.generate


def run_cli(*args):
    return subprocess.run(
        [sys.executable, str(SCRIPT), *args],
        cwd=REPO_ROOT,
        capture_output=True,
        text=True,
    )


def service_names(text):
    """Extract the set of service keys (2-space-indented `  name:` under `services:`)."""
    names = set()
    in_services = False
    for line in text.splitlines():
        if re.match(r"^services:\s*$", line):
            in_services = True
            continue
        if in_services and re.match(r"^\S", line):
            break  # next top-level key (e.g. `volumes:`)
        if in_services:
            m = re.match(r"^ {2}([A-Za-z0-9_-]+):\s*$", line)
            if m:
                names.add(m.group(1))
    return names


def service_block(text, name):
    """Return the text of a single service block, header through last body line."""
    out = []
    capturing = False
    for line in text.splitlines():
        if re.match(rf"^ {{2}}{re.escape(name)}:\s*$", line):
            capturing = True
            out.append(line)
            continue
        if capturing:
            # A new 2-space-indented header/comment or a top-level key ends the block.
            if re.match(r"^ {2}\S", line) or re.match(r"^\S", line):
                break
            out.append(line)
    return "\n".join(out)


def test_worker_build_overlay_becomes_pinned_image():
    generate = load_generate()
    out = generate(DEV_TEXT, OTEL_TEXT, version="9.9.9")

    worker = service_block(out, "curie-worker")
    assert worker, "curie-worker service block not found in generated output"
    assert "image: ghcr.io/curie-eng/curie-worker-local:9.9.9" in worker
    assert "build:" not in worker
    assert "worker-local.Dockerfile" not in worker
    assert "worker-local.Dockerfile" not in out


def test_otel_config_is_inlined_and_escaped():
    generate = load_generate()
    out = generate(DEV_TEXT, OTEL_TEXT, version="9.9.9")

    # A new top-level configs block holds the collector config as a literal scalar.
    assert re.search(r"^configs:\s*$", out, re.MULTILINE)
    assert "otel_collector_config:" in out
    assert "content: |" in out

    # The inlined content is the collector config re-indented 6 spaces with the
    # `${env:` interpolation escaped to `$${env:` (compose interpolation escape).
    expected_block = textwrap.indent(OTEL_TEXT.replace("${env:", "$${env:"), "      ")
    assert expected_block in out

    # The escaped auth line is present, and NO unescaped `${env:` remains anywhere.
    assert "$${env:LANGFUSE_OTLP_AUTH_HEADER}" in out
    assert UNESCAPED_ENV_RE.search(out) is None


def test_otel_collector_references_config_not_host_mount():
    generate = load_generate()
    out = generate(DEV_TEXT, OTEL_TEXT, version="9.9.9")

    collector = service_block(out, "otel-collector")
    assert collector, "otel-collector service block not found in generated output"
    assert "source: otel_collector_config" in collector
    assert "target: /etc/otel/collector-config.yaml" in collector
    # The host bind-mount of the config file is gone.
    assert "./otel/collector-config.yaml" not in out


def test_compose_mounts_require_no_client_host_paths_except_daemon_socket():
    for label, document in compose_docs():
        for name, service in document["services"].items():
            for mount in service.get("volumes", []):
                if isinstance(mount, dict):
                    if mount.get("type") != "bind":
                        continue
                    source, target = mount["source"], mount["target"]
                else:
                    parts = mount.split(":")
                    if len(parts) == 1:
                        continue
                    source, target = parts[:2]
                    if not source.startswith(("/", ".", "~", "$")):
                        continue
                assert (source, target) == (
                    "/var/run/docker.sock",
                    "/var/run/docker.sock",
                ), f"{label} {name} requires a client-host bind: {mount!r}"
        for name, config in document.get("configs", {}).items():
            assert "file" not in config, f"{label} config {name} requires a client-host file"


def test_curie_images_pinned_non_curie_untouched():
    generate = load_generate()
    out = generate(DEV_TEXT, OTEL_TEXT, version="9.9.9")

    # Every curie-* image is pinned to the release version; none left at :latest.
    assert CURIE_LATEST_RE.search(out) is None
    tags = CURIE_IMAGE_RE.findall(out)
    assert tags, "expected at least one ghcr curie-* image in the output"
    assert all(tag == "9.9.9" for tag in tags)

    # Non-curie images are never rewritten.
    assert (
        "image: postgres:16.15-alpine@sha256:"
        "cf78e76683b9ca8c5733cbbdce6c9262b45b6767934dd0a95e671f9a0fc20685" in out
    )
    assert "image: otel/opentelemetry-collector-contrib:0.119.0" in out


def test_data_tier_pins_agree_across_artifacts():
    """The data-tier image pins are the same bytes everywhere they are named (#2319).

    Postgres is one pin in the chart and in compose. Valkey is that same kind of
    pin in the chart, in compose, and in the rust job's service container. A
    stack that names two builds has not been tested together. ClickHouse is the
    ONE documented exception (#2210): compose stays on
    the SSE4.2-safe 24.8 line so an AVX-less developer host can boot, while the
    chart needs the AVX-only 25.12 line for the Langfuse migration set. That split
    is asserted as a split -- compose must sit on a tag the chart itself lists as
    SSE4.2-safe -- so it stays deliberate rather than becoming accidental drift.
    """
    values = yaml.safe_load(CHART_VALUES_PATH.read_text())
    workflow = yaml.safe_load(CI_WORKFLOW_PATH.read_text())

    # Postgres: chart == compose (dev and release).
    chart_postgres = values["postgres"]["image"]
    for label, doc in compose_docs():
        assert doc["services"]["postgres"]["image"] == chart_postgres, (
            f"{label} postgres image must match the chart's postgres.image {chart_postgres!r}"
        )

    # Valkey: chart == compose (dev and release) == the rust job's service container.
    chart_valkey = values["valkey"]["image"]
    for label, doc in compose_docs():
        assert doc["services"]["valkey"]["image"] == chart_valkey, (
            f"{label} valkey image must match the chart's valkey.image {chart_valkey!r}"
        )
    workflow_valkey = workflow["jobs"]["rust-test"]["services"]["valkey"]["image"]
    assert workflow_valkey == chart_valkey, (
        f"ci.yaml jobs.rust-test.services.valkey.image {workflow_valkey!r} must be the "
        f"chart's valkey.image {chart_valkey!r} so the valkey_or_skip tests cover "
        "the shipped default"
    )

    # ClickHouse: the documented split, each side on a full patch build.
    safe_tags = [str(tag) for tag in values["clickhouse"]["sse42SafeTags"]]
    for label, doc in compose_docs():
        compose_clickhouse_tag = doc["services"]["clickhouse"]["image"].rsplit(":", 1)[1]
        assert re.fullmatch(r"\d+(?:\.\d+){3}", compose_clickhouse_tag), (
            f"{label} ClickHouse tag {compose_clickhouse_tag!r} must be a "
            "four-component patch build, not a moving 24.8 alias"
        )
        assert any(compose_clickhouse_tag.startswith(f"{tag}.") for tag in safe_tags), (
            f"{label} ClickHouse {compose_clickhouse_tag!r} must be on one of the "
            f"chart's SSE4.2-safe lines {safe_tags!r} -- that is the documented "
            "reason it differs from the chart default (#2210)"
        )


def test_rustfs_and_aws_bucket_bootstrap_preserve_the_s3_consumer_contract():
    """The bundled store is RustFS and clients speak generic S3 APIs."""
    for label, doc in compose_docs():
        services = doc["services"]
        assert "minio" not in services, f"{label} still exposes the retired object store"
        assert "minio-init" not in services, f"{label} still exposes the retired bootstrap client"

        rustfs = services.get("rustfs")
        assert rustfs is not None, f"{label} must expose the bundled RustFS server"
        assert rustfs.get("image") == "rustfs/rustfs:1.0.0-beta.12"
        rustfs_env = env_map(rustfs)
        for key in (
            "RUSTFS_VOLUMES",
            "RUSTFS_ADDRESS",
            "RUSTFS_CONSOLE_ADDRESS",
            "RUSTFS_ACCESS_KEY",
            "RUSTFS_SECRET_KEY",
        ):
            assert key in rustfs_env, f"{label} RustFS server is missing {key}"
        healthcheck = rustfs.get("healthcheck", {})
        health_command = " ".join(str(part) for part in healthcheck.get("test", []))
        assert re.search(r"/health(?=$|[\s\"'])", health_command), (
            f"{label} RustFS healthcheck must call /health, got {health_command!r}"
        )

        bootstrap = services.get("rustfs-init")
        assert bootstrap is not None, f"{label} must bootstrap the Langfuse bucket through RustFS"
        assert bootstrap.get("image") == rustfs.get("image")
        assert (
            bootstrap.get("depends_on", {}).get("rustfs", {}).get("condition") == "service_healthy"
        )
        bootstrap_command = str(bootstrap.get("entrypoint", ""))
        assert "curl " in bootstrap_command and "--aws-sigv4" in bootstrap_command
        assert "http://rustfs:9000" in bootstrap_command
        assert "mc " not in bootstrap_command
        assert "/data" in (bootstrap.get("tmpfs") or ()), (
            f"{label} rustfs-init must cover rustfs image's VOLUME /data with tmpfs"
        )
        for svc_name, svc in services.items():
            image = str(svc.get("image", ""))
            assert "amazon/aws-cli" not in image, (
                f"{label} service {svc_name} still pulls heavy amazon/aws-cli image: {image}"
            )

        for consumer in ("langfuse-web", "langfuse-worker"):
            consumer_env = env_map(services[consumer])
            assert consumer_env["LANGFUSE_S3_EVENT_UPLOAD_ENDPOINT"] == "http://rustfs:9000"
            assert consumer_env["LANGFUSE_S3_MEDIA_UPLOAD_ENDPOINT"] == "http://rustfs:9000"
            assert consumer_env["LANGFUSE_S3_EVENT_UPLOAD_FORCE_PATH_STYLE"] == "true"
            assert consumer_env["LANGFUSE_S3_MEDIA_UPLOAD_FORCE_PATH_STYLE"] == "true"


def test_invariants_preserved_from_dev():
    generate = load_generate()
    out = generate(DEV_TEXT, OTEL_TEXT, version="9.9.9")

    assert "x-core-profiles: &core_profiles [core, full]" in out
    assert "x-ui-profiles: &ui_profiles [ui, full]" in out
    assert "x-observability-profiles: &observability_profiles [observability, full]" in out
    assert out.count("profiles: *core_profiles") == 7
    assert out.count("profiles: *ui_profiles") == 1
    assert out.count("profiles: *observability_profiles") == 5
    assert "x-storage-profiles: &storage_profiles [storage, observability, full]" in out
    assert out.count("profiles: *storage_profiles") == 3

    # No service is added or dropped by the transforms.
    assert service_names(out) == service_names(DEV_TEXT)


def test_default_version_latest_leaves_latest_tags():
    generate = load_generate()
    out = generate(DEV_TEXT, OTEL_TEXT, version="latest")

    worker = service_block(out, "curie-worker")
    assert "image: ghcr.io/curie-eng/curie-worker-local:latest" in worker
    assert "build:" not in worker

    tags = CURIE_IMAGE_RE.findall(out)
    assert tags
    assert all(tag == "latest" for tag in tags)


def test_cli_prints_generated_yaml():
    result = run_cli("--version", "9.9.9")
    assert result.returncode == 0, result.stderr
    out = result.stdout

    assert "image: ghcr.io/curie-eng/curie-worker-local:9.9.9" in out
    assert CURIE_LATEST_RE.search(out) is None
    assert re.search(r"^configs:\s*$", out, re.MULTILINE)
    assert "$${env:LANGFUSE_OTLP_AUTH_HEADER}" in out
    assert service_names(out) == service_names(DEV_TEXT)


def test_cli_default_version_is_latest():
    result = run_cli()
    assert result.returncode == 0, result.stderr
    out = result.stdout

    assert "image: ghcr.io/curie-eng/curie-worker-local:latest" in out
    tags = CURIE_IMAGE_RE.findall(out)
    assert tags
    assert all(tag == "latest" for tag in tags)


# --- Dispatcher <-> API wiring (#442) ---------------------------------------
#
# The dispatcher resolves Slack approval clicks by calling the platform API. It
# must therefore be told where the API is. Unwired, it falls back to its code
# default http://localhost:8000, which inside its own bridge-network container
# is the dispatcher itself, and every Approve click dead-ends.
#
# These assert the resolved VALUE, not the presence of a key: both "absent" and
# "wired to the wrong host" must fail. They run against the dev document (the
# source of truth) and the generated release document (the shipped asset), since
# the generator copies env through untouched and a guard on only one of the two
# leaves the other free to drift.


def env_map(spec):
    """Service `environment:` as a dict, normalizing compose's two forms.

    The dispatcher and API use map form (`KEY: value`); the worker uses list
    form (`- KEY=value`). Both are valid compose and both appear in this file.
    """
    env = spec.get("environment", {})
    if isinstance(env, dict):
        return {key: "" if value is None else str(value) for key, value in env.items()}
    out = {}
    for item in env:
        key, sep, value = str(item).partition("=")
        out[key] = value if sep else ""
    return out


SHELL_DEFAULT_RE = re.compile(r"^\$\{[A-Za-z_][A-Za-z0-9_]*:?-(.*)\}$")
SHELL_INTERPOLATION_RE = re.compile(
    r"^\$\{(?P<name>[A-Za-z_][A-Za-z0-9_]*)(?P<colon>:?)-(?P<default>.*)\}$"
)


def resolve_shell_default(value):
    """Resolve compose's `${VAR:-default}` / `${VAR-default}` forms to the default
    an operator gets with nothing exported in their shell.

    `env_map` returns the raw literal from compose.dev.yaml, so a var written as
    `${OTEL_EXPORTER_OTLP_ENDPOINT-http://otel-collector:4318}` comes back as
    that literal string, not the resolved endpoint. The acceptance criterion
    here is about what a plain `curie local up` does with no shell overrides,
    so the default inside the wrapper is the value under test, not the wrapper. A
    plain literal (no `${...}` wrapper) passes through untouched.

    Both forms appear on purpose and resolve identically for THIS helper's
    question (nothing exported), so both are accepted: `:-` substitutes the
    default when the var is unset OR empty, while `-` substitutes only when it is
    UNSET. The endpoint uses the `-` form specifically so `curie local up
    --minimal` can suppress it with an explicit empty override; under `:-` an
    empty value could never mean "no endpoint". Still intentionally narrow: no
    `${VAR}` or `${VAR:?err}` forms. Nested defaults recurse.
    """
    if value is None:
        return None
    match = SHELL_DEFAULT_RE.match(value)
    return resolve_shell_default(match.group(1)) if match else value


def resolve_shell_interpolation(value, environ):
    """Resolve the two Compose default operators used by this contract."""
    match = SHELL_INTERPOLATION_RE.match(value or "")
    if not match:
        return value
    name = match.group("name")
    if name not in environ:
        return resolve_shell_interpolation(match.group("default"), environ)
    resolved = environ[name]
    if match.group("colon") and resolved == "":
        return resolve_shell_interpolation(match.group("default"), environ)
    return resolved


def compose_docs():
    """The dev document and the generated release document, parsed and labelled."""
    generate = load_generate()
    return [
        ("compose.dev.yaml", yaml.safe_load(DEV_TEXT)),
        ("compose.release.yaml", yaml.safe_load(generate(DEV_TEXT, OTEL_TEXT, version="9.9.9"))),
    ]


def test_runner_network_excludes_data_tier():
    """The dedicated `curie_runner` network carries only the runner's
    documented dependencies, never the data tier (#631).

    A hardened runner joins `curie_runner` (CURIE_DOCKER_NETWORK). Membership
    of that network is the local mirror of the K8s data-tier NetworkPolicy: the
    stores (postgres/valkey/rustfs/clickhouse) must NOT be on it, so a
    trusted-but-buggy bundle cannot reach their embedded credentials by service
    name, while otel-collector (telemetry), ollama (local model), and curie-api
    (state) must be, so the documented flows still resolve.
    """
    runner_net = "curie_runner"
    data_tier = {"postgres", "valkey", "rustfs", "clickhouse"}
    required_members = {"otel-collector", "ollama", "curie-api"}
    for label, doc in compose_docs():
        # The network is declared with an explicit, project-independent name so
        # `--network curie_runner` resolves regardless of the compose project.
        networks = doc.get("networks") or {}
        assert runner_net in networks, f"{label}: {runner_net} network not declared"
        assert (networks[runner_net] or {}).get("name") == runner_net, (
            f"{label}: {runner_net} must pin an explicit `name:` so the worker's "
            f"--network {runner_net} resolves regardless of compose project name"
        )

        def members_of(svc, _doc=doc):
            nets = _doc["services"][svc].get("networks") or []
            # networks may be a list or a mapping; normalize to a set of names.
            return set(nets) if isinstance(nets, list) else set(nets.keys())

        for store in data_tier & set(doc["services"]):
            assert runner_net not in members_of(store), (
                f"{label}: data-tier service {store!r} is ON the {runner_net} "
                f"network; a runner could reach the store's credentials directly"
            )
        for dep in required_members & set(doc["services"]):
            assert runner_net in members_of(dep), (
                f"{label}: {dep!r} is NOT on the {runner_net} network; a hardened "
                f"runner cannot resolve its documented dependency by name"
            )


def test_dispatcher_api_base_url_is_in_network():
    """The dispatcher points at the API by compose service name, not localhost.

    `http://curie-api:8000` is the in-network form the UI already uses
    (`CURIE_API_TARGET`). The published host port (28000) is correct only for
    the host-networked worker and is unreachable from the dispatcher's bridge
    network.
    """
    for label, doc in compose_docs():
        env = env_map(doc["services"]["curie-dispatcher"])
        assert env.get("CURIE_API_URL") == "http://curie-api:8000", (
            f"{label}: curie-dispatcher CURIE_API_URL is "
            f"{env.get('CURIE_API_URL')!r}; the dispatcher cannot reach the "
            f"API and Slack approval clicks dead-end"
        )


def test_dispatcher_api_key_matches_the_api():
    """The dispatcher authenticates with the key the API actually accepts.

    Asserted as a relationship between the two services rather than against the
    literal dev key, so rotating the key on one side without the other fails
    here instead of at click time with a 401.
    """
    for label, doc in compose_docs():
        dispatcher = env_map(doc["services"]["curie-dispatcher"])
        api = env_map(doc["services"]["curie-api"])

        assert "CURIE_API_KEY" in dispatcher, (
            f"{label}: curie-dispatcher has no CURIE_API_KEY; its auth to the "
            f"API is an accident of two defaults agreeing"
        )
        assert dispatcher["CURIE_API_KEY"] == api["API_KEY"], (
            f"{label}: curie-dispatcher CURIE_API_KEY "
            f"{dispatcher['CURIE_API_KEY']!r} != curie-api API_KEY "
            f"{api['API_KEY']!r}; approval resolve calls will be rejected"
        )


def test_approval_chat_attester_secret_is_independent_and_minimally_distributed():
    """Slack approval attestation uses its own HMAC key on both compose forms.

    The API key authenticates administrators and must not also let its holder
    forge a Slack click. Only the attestation producer (dispatcher) and verifier
    (API) receive this key; the worker and browser UI must not.
    """
    env_name = "CURIE_APPROVAL_CHAT_ATTESTER_SECRET"
    for label, doc in compose_docs():
        services = doc["services"]
        dispatcher = env_map(services["curie-dispatcher"])
        api = env_map(services["curie-api"])

        assert dispatcher.get(env_name), f"{label}: dispatcher has no {env_name}"
        assert api.get(env_name), f"{label}: API has no {env_name}"
        assert dispatcher[env_name] == api[env_name], (
            f"{label}: dispatcher and API use different chat attestation keys"
        )
        assert api[env_name] != api["API_KEY"], (
            f"{label}: chat attestation key reuses the platform API key"
        )
        for service_name in ("curie-worker", "curie-ui"):
            assert env_name not in env_map(services[service_name]), (
                f"{label}: {service_name} must not receive the chat attestation key"
            )


def test_remediation_authority_key_is_set_on_the_api_only():
    """ADR 0231 (#4231): binding and arming a remediation policy need a key the
    platform API key cannot derive. It is independent only if no platform-key
    holder receives it, so on both compose forms ``curie-api`` alone carries
    ``CURIE_REMEDIATION_AUTHORITY_KEY``, its no-override value is nonblank and
    differs from ``API_KEY``, and no other service names the variable or holds
    that value under another name.
    """
    env_name = "CURIE_REMEDIATION_AUTHORITY_KEY"
    for label, doc in compose_docs():
        services = doc["services"]
        api = env_map(services["curie-api"])

        assert env_name in api, f"{label}: curie-api has no {env_name}"
        authority = resolve_shell_default(api[env_name])
        assert authority and authority.strip(), f"{label}: curie-api {env_name} is blank"
        assert authority != resolve_shell_default(api["API_KEY"]), (
            f"{label}: the remediation authority reuses the platform API key"
        )
        for service_name, spec in services.items():
            if service_name == "curie-api":
                continue
            env = env_map(spec)
            assert env_name not in env, f"{label}: {service_name} must not receive {env_name}"
            assert env_name not in yaml.safe_dump(spec), f"{label}: {service_name} names {env_name}"
            leaked = [
                key for key, value in env.items() if resolve_shell_default(value) == authority
            ]
            assert not leaked, (
                f"{label}: {service_name} holds the remediation authority as {leaked}"
            )


def test_dispatcher_depends_on_api_healthy():
    """The dispatcher waits for the API to be healthy before it starts.

    The API block already publishes a healthcheck (the UI depends on it the same
    way), so this is the ordering guarantee that keeps the dispatcher's boot
    preflight a backstop rather than a race.
    """
    for label, doc in compose_docs():
        depends = doc["services"]["curie-dispatcher"].get("depends_on", {})
        assert isinstance(depends, dict), (
            f"{label}: curie-dispatcher depends_on is list form, which carries "
            f"no condition; the API dependency needs service_healthy"
        )
        entry = depends.get("curie-api")
        assert isinstance(entry, dict) and entry.get("condition") == "service_healthy", (
            f"{label}: curie-dispatcher does not depend on curie-api with "
            f"condition service_healthy (got {entry!r})"
        )


def test_worker_api_base_url_stays_host_local():
    """Regression guard: the worker's localhost:28000 is CORRECT. Do not "fix" it.

    #442 names the worker's `CURIE_API_URL=http://localhost:28000` as the
    defect. It is not. The worker runs `network_mode: host`, so the published
    host port is exactly right for it, and rewriting this line to the in-network
    form breaks the worker. This test passes today and must keep passing.
    """
    for label, doc in compose_docs():
        worker = doc["services"]["curie-worker"]
        assert worker.get("network_mode") == "host", (
            f"{label}: curie-worker is no longer host-networked; the premise of "
            f"its localhost:28000 API URL has changed"
        )
        env = env_map(worker)
        assert env.get("CURIE_API_URL") == "http://localhost:28000", (
            f"{label}: curie-worker CURIE_API_URL is "
            f"{env.get('CURIE_API_URL')!r}, expected http://localhost:28000 "
            f"(host-networked: the published port is the correct form here)"
        )


def collector_http_port():
    """The port the shipped collector actually listens on for OTLP/HTTP.

    Read from the collector's own config rather than hardcoded, so moving the
    receiver port without repointing the worker fails here instead of shipping a
    worker aimed at a closed port. The collector serves OTLP over both gRPC
    (4317) and HTTP (4318); the worker's endpoint is an `http://` URL, so the
    http receiver is the one it must match.
    """
    protocols = yaml.safe_load(OTEL_TEXT)["receivers"]["otlp"]["protocols"]
    return protocols["http"]["endpoint"].rsplit(":", 1)[1]


def test_worker_traces_to_shipped_collector_by_default():
    """The worker exports traces to the collector this file ships, by default.

    #545: `curie local up` boots otel-collector + Langfuse, but the deployed
    local tier exported ZERO traces because curie-worker was never given
    OTEL_EXPORTER_OTLP_ENDPOINT, and CURIE_DOCKER_NETWORK defaulted to empty
    so spawned sandbox containers could not resolve otel-collector by name.
    Both must default to values that work with no manual flags, matching the
    documented manual recipe (README.md).

    This pins the DEFAULT (full-profile) `curie local up`. `--minimal` selects
    the `core` profile, which starts no collector, and suppresses the endpoint by
    exporting it empty -- see `up_minimal_suppresses_otel_endpoint` in
    cli/src/local.rs, which is where the profile choice lives.
    """
    expected_runner = f"http://otel-collector:{collector_http_port()}"
    expected_worker = "http://127.0.0.1:24318"
    for label, doc in compose_docs():
        assert "otel-collector" in doc["services"], (
            f"{label}: otel-collector service not found in the compose document"
        )
        env = env_map(doc["services"]["curie-worker"])
        otel_endpoint = resolve_shell_default(env.get("OTEL_EXPORTER_OTLP_ENDPOINT"))
        assert otel_endpoint == expected_worker, (
            f"{label}: curie-worker OTEL_EXPORTER_OTLP_ENDPOINT resolves to "
            f"{otel_endpoint!r}, expected {expected_worker!r}; the host-network "
            "worker cannot resolve a Compose service name"
        )
        runner_endpoint = resolve_shell_default(env.get("CURIE_RUNNER_OTEL_EXPORTER_OTLP_ENDPOINT"))
        assert runner_endpoint == expected_runner, (
            f"{label}: runner OTLP endpoint resolves to {runner_endpoint!r}, "
            f"expected {expected_runner!r} on the isolated runner network"
        )
        docker_network = resolve_shell_default(env.get("CURIE_DOCKER_NETWORK"))
        assert docker_network == "curie_runner", (
            f"{label}: curie-worker CURIE_DOCKER_NETWORK resolves to "
            f"{docker_network!r}, expected curie_runner (#631): the dedicated, "
            "data-tier-free runner network onto which otel-collector, ollama, and "
            "curie-api are multi-homed so a hardened runner resolves its "
            "documented dependencies by name without reaching the stores"
        )


@pytest.mark.parametrize("service_name", ["curie-api", "curie-dispatcher"])
def test_platform_services_export_to_shipped_collector_by_default(service_name):
    """Every long-lived Python service gets the standard OTLP endpoint.

    A worker-only default leaves API request/commit-poll spans and dispatcher
    ingress spans as disconnected stderr diagnostics.  Assert the raw Compose
    interpolation as well as its unset-shell result: the single-dash form is
    load-bearing because an explicitly empty value is the supported no-endpoint
    control for the core/minimal profile.

    The same assertions run against the generated release document so the
    shipped compose cannot silently lose telemetry wiring during generation.
    """
    expected = f"http://otel-collector:{collector_http_port()}"
    for label, doc in compose_docs():
        env = env_map(doc["services"][service_name])
        raw = env.get("OTEL_EXPORTER_OTLP_ENDPOINT")
        assert raw is not None, f"{label}: {service_name} endpoint is absent"
        assert resolve_shell_interpolation(raw, {}) == expected, (
            f"{label}: {service_name} OTEL_EXPORTER_OTLP_ENDPOINT resolves to "
            f"{resolve_shell_interpolation(raw, {})!r} with the variable unset, "
            f"expected {expected!r}"
        )


@pytest.mark.parametrize(
    ("overrides", "worker_endpoint", "runner_endpoint"),
    [
        ({}, "http://127.0.0.1:24318", "http://otel-collector:4318"),
        ({"OTEL_EXPORTER_OTLP_ENDPOINT": ""}, "", ""),
        (
            {"OTEL_EXPORTER_OTLP_ENDPOINT": "http://collector.example.com:4318"},
            "http://collector.example.com:4318",
            "http://collector.example.com:4318",
        ),
        (
            {
                "OTEL_EXPORTER_OTLP_ENDPOINT": "http://collector.example.com:4318",
                "CURIE_WORKER_OTEL_EXPORTER_OTLP_ENDPOINT": "",
            },
            "",
            "http://collector.example.com:4318",
        ),
        (
            {
                "OTEL_EXPORTER_OTLP_ENDPOINT": "http://otel-collector:4318",
                "CURIE_WORKER_OTEL_EXPORTER_OTLP_ENDPOINT": "http://127.0.0.1:24318",
            },
            "http://127.0.0.1:24318",
            "http://otel-collector:4318",
        ),
    ],
)
def test_worker_endpoint_split_executes_compose_interpolation(
    tmp_path, overrides, worker_endpoint, runner_endpoint
):
    """Use actual Compose interpolation, including explicit-empty negative paths."""
    for label, doc in compose_docs():
        worker_env = env_map(doc["services"]["curie-worker"])
        selected = {
            key: worker_env[key]
            for key in ("OTEL_EXPORTER_OTLP_ENDPOINT", "CURIE_RUNNER_OTEL_EXPORTER_OTLP_ENDPOINT")
        }
        config = tmp_path / label
        config.write_text(
            yaml.safe_dump(
                {"services": {"worker": {"image": "example-worker", "environment": selected}}}
            )
        )
        clean_env = {
            key: value
            for key, value in os.environ.items()
            if key
            not in ("OTEL_EXPORTER_OTLP_ENDPOINT", "CURIE_WORKER_OTEL_EXPORTER_OTLP_ENDPOINT")
        }
        result = subprocess.run(
            [
                "docker",
                "compose",
                "--env-file",
                "/dev/null",
                "-f",
                str(config),
                "config",
                "--format",
                "json",
            ],
            env={**clean_env, **overrides},
            capture_output=True,
            text=True,
            check=True,
        )
        rendered = json.loads(result.stdout)["services"]["worker"]["environment"]
        assert rendered["OTEL_EXPORTER_OTLP_ENDPOINT"] == worker_endpoint
        assert rendered["CURIE_RUNNER_OTEL_EXPORTER_OTLP_ENDPOINT"] == runner_endpoint


@pytest.mark.parametrize("service_name", ["curie-api", "curie-dispatcher"])
def test_platform_service_endpoint_explicit_empty_disables_export(service_name):
    """The minimal/core path can explicitly suppress the full-stack default.

    Compose `${VAR-default}` keeps an exported empty string, whereas
    `${VAR:-default}` replaces it with the collector endpoint.  Exercise that
    semantic independently of Docker availability so this remains a fast,
    durable regression for both development and generated release compose.
    """

    for label, doc in compose_docs():
        raw = env_map(doc["services"][service_name]).get("OTEL_EXPORTER_OTLP_ENDPOINT")
        assert raw is not None, f"{label}: {service_name} endpoint is absent"
        resolved = resolve_shell_interpolation(raw, {"OTEL_EXPORTER_OTLP_ENDPOINT": ""})
        assert resolved == "", (
            f"{label}: {service_name} resolves an explicitly empty endpoint to "
            f"{resolved!r}; `${{VAR:-default}}` would silently re-enable export "
            "during core/minimal no-endpoint mode"
        )


# --- Durable Collector reception (#1818, #1819) ---------------------------

COLLECTOR_SELF_METRICS_0_119 = {
    "otelcol_receiver_accepted_spans",
    "otelcol_receiver_accepted_log_records",
    "otelcol_receiver_accepted_metric_points",
    "otelcol_exporter_sent_spans",
    "otelcol_exporter_sent_log_records",
    "otelcol_exporter_sent_metric_points",
    "otelcol_exporter_send_failed_spans",
    "otelcol_exporter_send_failed_log_records",
    "otelcol_exporter_send_failed_metric_points",
    "otelcol_exporter_enqueue_failed_spans",
    "otelcol_exporter_enqueue_failed_log_records",
    "otelcol_exporter_enqueue_failed_metric_points",
    "otelcol_exporter_queue_size",
    "otelcol_exporter_queue_capacity",
}


def _assert_component_references_resolve(config, label):
    """Pin the Collector's runtime graph, not merely YAML key presence."""
    components = {
        "receivers": set(config.get("receivers", {})),
        "processors": set(config.get("processors", {})),
        "exporters": set(config.get("exporters", {})),
    }
    pipelines = config.get("service", {}).get("pipelines", {})
    assert set(pipelines) == {"traces", "logs", "metrics"}, (
        f"{label}: Collector must receive all three OTLP signals; got {sorted(pipelines)}"
    )
    for signal, pipeline in pipelines.items():
        for component_type in ("receivers", "processors", "exporters"):
            for reference in pipeline.get(component_type, []):
                assert reference in components[component_type], (
                    f"{label}: {signal} pipeline references undefined "
                    f"{component_type[:-1]} {reference!r}"
                )

        processors = pipeline.get("processors", [])
        assert "memory_limiter" in processors and "batch" in processors, (
            f"{label}: {signal} pipeline must contain memory_limiter and batch; got {processors!r}"
        )
        assert processors.index("memory_limiter") < processors.index("batch"), (
            f"{label}: {signal} pipeline must limit memory before batching; got {processors!r}"
        )

    extensions = config.get("extensions", {})
    for reference in config.get("service", {}).get("extensions", []):
        assert reference in extensions, (
            f"{label}: service.extensions references undefined extension {reference!r}"
        )
    assert "file_storage" in extensions, f"{label}: file_storage extension is not declared"
    enabled_extensions = config.get("service", {}).get("extensions", [])
    assert "file_storage" in enabled_extensions, (
        f"{label}: file_storage is declared but absent from service.extensions"
    )
    directory = extensions["file_storage"].get("directory")
    assert isinstance(directory, str) and directory.startswith("/"), (
        f"{label}: file_storage.directory must be an absolute durable path, got {directory!r}"
    )
    return directory


def _assert_network_exporters_are_bounded(config, label):
    """Every exporter which crosses a network gets retry plus a disk queue."""
    for name, exporter in config.get("exporters", {}).items():
        exporter_type = name.split("/", 1)[0]
        if exporter_type not in {"otlp", "otlphttp"}:
            continue

        retry = exporter.get("retry_on_failure", {})
        assert retry.get("enabled") is True, f"{label}: {name} retry_on_failure is not enabled"
        assert retry.get("max_interval"), f"{label}: {name} retry max_interval is not bounded"
        assert retry.get("max_elapsed_time") not in (None, "0", "0s"), (
            f"{label}: {name} retry max_elapsed_time must be finite and non-zero"
        )

        queue = exporter.get("sending_queue", {})
        assert queue.get("enabled") is True, f"{label}: {name} sending_queue is not enabled"
        assert queue.get("storage") == "file_storage", (
            f"{label}: {name} queue must persist through file_storage"
        )
        size = queue.get("queue_size")
        assert isinstance(size, int) and 0 < size <= 100_000, (
            f"{label}: {name} queue_size must be a finite positive bound, got {size!r}"
        )


def _collector_storage_mount(service, directory, label):
    mounts = service.get("volumes", [])
    for mount in mounts:
        if isinstance(mount, str):
            parts = mount.split(":")
            if len(parts) >= 2 and directory == parts[1]:
                return parts[0]
        elif mount.get("target") == directory:
            return mount.get("source")
    raise AssertionError(
        f"{label}: Collector file_storage path {directory!r} is not backed by a volume"
    )


def test_dev_collector_receives_every_signal_with_durable_bounded_delivery():
    config = yaml.safe_load(OTEL_TEXT)
    storage_directory = _assert_component_references_resolve(config, "otel/collector-config.yaml")
    _assert_network_exporters_are_bounded(config, "otel/collector-config.yaml")

    # Compose is the explicit development opt-in. Production Helm omits debug;
    # keeping this assertion here makes an accidental production-style no-op in
    # the local feedback loop visible.
    assert "debug" in config["exporters"]
    for signal, pipeline in config["service"]["pipelines"].items():
        assert "debug" in pipeline["exporters"], (
            f"otel/collector-config.yaml: dev {signal} pipeline omitted debug exporter"
        )

    doc = yaml.safe_load(DEV_TEXT)
    collector = doc["services"]["otel-collector"]
    volume_name = _collector_storage_mount(collector, storage_directory, "compose.dev.yaml")
    assert volume_name in (doc.get("volumes") or {}), (
        f"compose.dev.yaml: Collector storage volume {volume_name!r} is not declared"
    )
    assert "127.0.0.1:28888:8888" in collector.get("ports", []), (
        "compose.dev.yaml: Collector self-metrics must be reachable from the "
        "developer host without exposing unauthenticated queue/loss state to the LAN"
    )


def test_release_generator_keeps_collector_config_and_storage_in_lockstep():
    generate = load_generate()
    out = generate(DEV_TEXT, OTEL_TEXT, version="9.9.9")
    release = yaml.safe_load(out)
    inlined = release["configs"]["otel_collector_config"]["content"]
    expected = OTEL_TEXT.replace("${env:", "$${env:")
    assert inlined == expected, "release compose did not inline the complete Collector config"

    config = yaml.safe_load(inlined.replace("$${env:", "${env:"))
    storage_directory = _assert_component_references_resolve(
        config, "generated compose.release.yaml"
    )
    _assert_network_exporters_are_bounded(config, "generated compose.release.yaml")
    collector = release["services"]["otel-collector"]
    volume_name = _collector_storage_mount(
        collector, storage_directory, "generated compose.release.yaml"
    )
    assert volume_name in (release.get("volumes") or {}), (
        f"generated compose.release.yaml: storage volume {volume_name!r} is not declared"
    )
    perms = release["services"]["otel-collector-perms"]
    assert "otel_collector_perms_data:/data" in (perms.get("volumes") or []), (
        "generated compose.release.yaml: otel-collector-perms /data must be "
        "the named volume otel_collector_perms_data"
    )
    assert "otel_collector_perms_data" in (release.get("volumes") or {}), (
        "generated compose.release.yaml: volume otel_collector_perms_data is not declared"
    )


def test_collector_0_119_self_metric_names_remain_pinned():
    """Names consumed by chart-runtime-e2e for the pinned 0.119.0 image."""
    harness = (REPO_ROOT / "scripts" / "chart-runtime-e2e.sh").read_text()
    missing = sorted(name for name in COLLECTOR_SELF_METRICS_0_119 if name not in harness)
    assert not missing, (
        "chart runtime harness no longer checks the Collector 0.119 self-metric "
        f"contract: missing {missing}"
    )


# --- Local-tier connector scope (#1690, ADR 0113 Stream B2) -----------------
#
# `config.py`'s `connector_release` / `connector_namespace` already read
# CURIE_RELEASE / CURIE_NAMESPACE (both default empty), and `binding.py`
# already forwards them into the sandbox boot env unchanged -- that plumbing
# was built for the cluster tier (#1118), where Helm supplies `.Release.Name`
# / `.Release.Namespace`. There is no Helm release at skill/local tier, so
# nothing has ever set these two on curie-worker: a plain `curie local up`
# leaves both empty, `binding.py` emits no connector scope at all, and the
# runner logs "declared but not exercisable in this tier" (#1093) for every
# hosted connector even once a build-form connector container is started
# beside it on `curie_runner`. This is the synthetic scope that makes the
# Docker network alias `connector_render.service_dns(...)` computes for the
# local connector container and the cluster Service DNS the same string.


def test_worker_carries_a_local_tier_connector_scope():
    """`curie-worker` must resolve a non-empty CURIE_RELEASE and CURIE_NAMESPACE
    with no manual export, in both the dev document and the generated release
    document -- the generator copies env through untouched, and a guard on only
    one of the two leaves the other free to drift (the same reasoning as the
    OTEL/CURIE_DOCKER_NETWORK pin above).
    """
    for label, doc in compose_docs():
        env = env_map(doc["services"]["curie-worker"])
        release = resolve_shell_default(env.get("CURIE_RELEASE"))
        namespace = resolve_shell_default(env.get("CURIE_NAMESPACE"))
        assert release, (
            f"{label}: curie-worker CURIE_RELEASE resolves to {release!r}; "
            "config.py's connector_release stays empty and binding.py emits no "
            "connector scope for the sandbox to mount, so every hosted "
            "connector local tier starts is unreachable"
        )
        assert namespace, (
            f"{label}: curie-worker CURIE_NAMESPACE resolves to {namespace!r}; "
            "config.py's connector_namespace stays empty for the same reason"
        )


def assert_init_containers_adopted(compose_text, label):
    """Assert every one-shot init container is adopted via
    `service_completed_successfully` in every profile combo `curie local up`
    can activate.

    `docker compose up --wait` treats a one-shot init container's clean exit(0)
    as a failure unless some service in the up-set depends on it with
    `condition: service_completed_successfully`. `curie local up` activates a
    base profile (core or full), optionally + `local-model`, optionally +
    `slack` -> 8 combos. Every one-shot init started in a combo must be adopted
    by a long-running service that is itself started in that same combo.
    """
    doc = yaml.safe_load(compose_text)
    services = doc["services"]

    combos = []
    for base in (
        {"core"},
        {"core", "ui"},
        {"core", "observability"},
        {"core", "ui", "observability"},
        {"full"},
    ):
        for with_model in (False, True):
            for with_slack in (False, True):
                combo = set(base)
                if with_model:
                    combo.add("local-model")
                if with_slack:
                    combo.add("slack")
                combos.append(frozenset(combo))

    def is_started(spec, combo):
        profiles = spec.get("profiles")
        if not profiles:
            return True
        return bool(set(profiles) & combo)

    def is_oneshot(spec):
        return spec.get("restart") == "no"

    def adopts(spec, init):
        """True if this (long-running) service depends on `init` with
        condition service_completed_successfully."""
        depends = spec.get("depends_on")
        if not isinstance(depends, dict):
            # list form carries no condition, or depends_on absent -> no adoption
            return False
        entry = depends.get(init)
        return (
            isinstance(entry, dict) and entry.get("condition") == "service_completed_successfully"
        )

    violations = []
    for combo in combos:
        started = {name: spec for name, spec in services.items() if is_started(spec, combo)}
        for init, init_spec in started.items():
            if not is_oneshot(init_spec):
                continue
            adopted = any(
                other != init and not is_oneshot(other_spec) and adopts(other_spec, init)
                for other, other_spec in started.items()
            )
            if not adopted:
                violations.append((sorted(combo), init))

    assert not violations, (
        f"{label}: one-shot init container(s) unadopted by any "
        f"service_completed_successfully dependency in an activatable profile "
        f"combo: "
        + "; ".join(
            f"init '{init}' unadopted in profiles {profiles}" for profiles, init in violations
        )
    )


def test_dev_compose_init_containers_adopted():
    assert_init_containers_adopted(DEV_TEXT, "compose.dev.yaml")


def test_release_compose_init_containers_adopted():
    generate = load_generate()
    release_text = generate(DEV_TEXT, OTEL_TEXT, version="1.2.3")
    assert_init_containers_adopted(release_text, "compose.release.yaml")


# One-shot jobs that run to completion and must not be restarted.
ONESHOT_SERVICES = {
    "curie-gateway-replay-perms",
    "rustfs-init",
    "rustfs-perms",
    "ollama-pull",
    "otel-collector-perms",
    "curie-migrate",
}


@pytest.mark.parametrize("label_index", [0, 1], ids=["dev", "release"])
def test_long_running_services_restart_after_a_docker_restart(label_index):
    """Every long-running service comes back when the Docker daemon restarts.

    Without a restart policy, a Docker Desktop restart (host sleep, update)
    leaves the data tier Exited while the API and worker come back and
    crash-loop against it. `unless-stopped` still honours `curie local down`
    and `docker compose stop`. One-shot jobs keep `restart: "no"`.
    """
    label, doc = compose_docs()[label_index]
    services = doc["services"]
    assert ONESHOT_SERVICES <= set(services), f"{label}: one-shot list is stale"
    wrong = {}
    for name, spec in services.items():
        expected = "no" if name in ONESHOT_SERVICES else "unless-stopped"
        if spec.get("restart") != expected:
            wrong[name] = (spec.get("restart"), expected)
    assert not wrong, f"{label}: services with the wrong restart policy (got, want): {wrong}"


@pytest.mark.skipif(shutil.which("docker") is None, reason="docker not available")
def test_generated_compose_validates_with_docker(tmp_path):
    generate = load_generate()
    out = generate(DEV_TEXT, OTEL_TEXT, version="latest")

    compose_file = tmp_path / "compose.release.yaml"
    compose_file.write_text(out)

    result = subprocess.run(
        ["docker", "compose", "-f", str(compose_file), "config", "-q"],
        cwd=str(tmp_path),
        capture_output=True,
        text=True,
    )
    assert result.returncode == 0, result.stderr


@pytest.mark.parametrize(
    ("name", "entries"),
    [
        ("CURIE_SLACK_THREADED_BOT_ALLOWLIST", [{"channel_id": "C123", "bot_id": "B2"}]),
        ("CURIE_SLACK_APP_MENTION_ALLOWLIST", [{
            "provider_installation_id": "22222222-2222-4222-8222-222222222222",
            "app_id": "A0EXAMPLEAPP",
        }]),
    ],
)
@pytest.mark.parametrize("configured", [False, True])
def test_slack_allowlists_reach_dev_and_generated_release_compose(
    name, entries, configured, tmp_path,
):
    """Exercise Compose interpolation on both delivery paths, including opt-out."""
    generate = load_generate()
    env = os.environ.copy()
    env.pop(name, None)
    if configured:
        env[name] = json.dumps(entries)
    for mode, content in [("dev", DEV_TEXT), ("release", generate(DEV_TEXT, OTEL_TEXT, "9.9.9"))]:
        path = tmp_path / f"{mode}.yaml"
        path.write_text(content)
        result = subprocess.run(
            [
                "docker",
                "compose",
                "--env-file",
                "/dev/null",
                "--project-directory",
                str(REPO_ROOT),
                "-f",
                str(path),
                "--profile",
                "slack",
                "--profile",
                "full",
                "config",
                "--format",
                "json",
            ],
            env=env,
            capture_output=True,
            text=True,
            check=True,
            timeout=30,
        )
        dispatcher = json.loads(result.stdout)["services"]["curie-dispatcher"]
        assert json.loads(dispatcher["environment"][name]) == (entries if configured else [])


# --- #3557: loopback-only published ports and per-install local credentials ---

LOOPBACK = "127.0.0.1"
LOCAL_API_KEY_REF = "${CURIE_LOCAL_API_KEY:-curie-dev-key}"
LOCAL_PG_PASSWORD_REF = "${CURIE_LOCAL_POSTGRES_PASSWORD:-postgres}"
# The postgres host mapping with or without a host IP, so the negative fixture
# below can be built from the real dev file both before and after the fix.
POSTGRES_PORT_RE = re.compile(r'"(?:[0-9.]+:)?25432:5432"')


def published_ports(doc):
    """Yield (service, entry) for every published port across all services."""
    for name, svc in (doc.get("services") or {}).items():
        for entry in (svc or {}).get("ports") or []:
            yield name, entry


def port_host_ip(entry):
    """Host IP of a compose port entry, or None when it binds every interface.

    Short syntax is `[ip:]host:container[/proto]`; long syntax is a mapping with
    an optional `host_ip`.
    """
    if isinstance(entry, dict):
        return entry.get("host_ip")
    parts = str(entry).split(":")
    return parts[0] if len(parts) == 3 else None


def service_env(doc, service):
    """A service's environment as a dict, whether written as a mapping or a list."""
    env = doc["services"][service].get("environment") or {}
    if isinstance(env, list):
        # A bare `NAME` entry passes the host value through; it has no literal.
        return dict(item.split("=", 1) for item in env if "=" in item)
    return env


@pytest.mark.parametrize("label_index", [0, 1], ids=["dev", "release"])
def test_every_published_port_binds_loopback(label_index):
    """AC1: no service publishes on all interfaces in the dev or release compose."""
    label, doc = compose_docs()[label_index]
    ports = list(published_ports(doc))
    assert ports, f"{label}: no published ports found; the walk is broken"
    exposed = [f"{svc}: {entry!r}" for svc, entry in ports if port_host_ip(entry) != LOOPBACK]
    assert not exposed, (
        f"{label}: ports published without a {LOOPBACK} host IP (reachable from the "
        f"LAN with fixed credentials): {exposed}"
    )


def test_generator_rejects_a_published_port_without_a_host_ip():
    """AC3: the release generator fails loudly on a port bound to every interface."""
    assert POSTGRES_PORT_RE.search(DEV_TEXT), "postgres port mapping not found in dev text"
    bare = POSTGRES_PORT_RE.sub('"25432:5432"', DEV_TEXT, count=1)
    generate = load_generate()
    with pytest.raises(ValueError):
        generate(bare, OTEL_TEXT, version="9.9.9")


def test_api_key_interpolates_the_local_install_key():
    doc = yaml.safe_load(DEV_TEXT)
    assert service_env(doc, "curie-api")["API_KEY"] == LOCAL_API_KEY_REF
    assert service_env(doc, "curie-dispatcher")["CURIE_API_KEY"] == LOCAL_API_KEY_REF


@pytest.mark.parametrize("label_index", [0, 1], ids=["dev", "release"])
def test_every_api_key_consumer_uses_the_local_install_key(label_index):
    label, doc = compose_docs()[label_index]
    consumers = {
        "curie-api": "API_KEY",
        "curie-dispatcher": "CURIE_API_KEY",
        "curie-worker": "CURIE_API_KEY",
    }
    for service, key in consumers.items():
        env = service_env(doc, service)
        assert key in env, f"{label}: {service} does not carry {key}"
        assert env[key] == LOCAL_API_KEY_REF, (
            f"{label}: {service} {key}={env[key]!r}, want {LOCAL_API_KEY_REF}"
        )


def test_postgres_password_interpolates_the_local_install_password():
    doc = yaml.safe_load(DEV_TEXT)
    assert service_env(doc, "postgres")["POSTGRES_PASSWORD"] == LOCAL_PG_PASSWORD_REF


def test_every_database_url_uses_the_local_install_password():
    doc = yaml.safe_load(DEV_TEXT)
    urls = {}
    for name in doc["services"]:
        url = service_env(doc, name).get("DATABASE_URL")
        if url and "5432" in url:
            urls[name] = url
    assert urls, "no postgres DATABASE_URL found; the walk is broken"
    wrong = {
        name: url for name, url in urls.items() if f"postgres:{LOCAL_PG_PASSWORD_REF}@" not in url
    }
    assert not wrong, f"DATABASE_URLs not using {LOCAL_PG_PASSWORD_REF}: {wrong}"
    assert "postgres:postgres@" not in DEV_TEXT, (
        "a literal postgres:postgres@ credential remains in compose.dev.yaml"
    )


@pytest.mark.parametrize("label_index", [0, 1], ids=["dev", "release"])
def test_ui_profile_is_decoupled_from_observability(label_index):
    label, doc = compose_docs()[label_index]
    services = doc["services"]

    def active_for(selected: set[str]) -> set[str]:
        return {
            name
            for name, spec in services.items()
            if not spec.get("profiles") or (set(spec["profiles"]) & selected)
        }

    core_plus_ui = active_for({"core", "ui"})
    assert "curie-ui" in core_plus_ui, f"{label}: curie-ui missing from core+ui"
    for obs in (
        "clickhouse",
        "langfuse-web",
        "langfuse-worker",
        "otel-collector",
        "otel-collector-perms",
    ):
        assert obs not in core_plus_ui, f"{label}: {obs} leaked into core+ui"
        assert obs in active_for({"observability"}), f"{label}: {obs} missing from observability"
        assert obs in active_for({"full"}), f"{label}: {obs} missing from full"

    assert active_for({"core", "ui", "observability"}) == active_for({"full"})


@pytest.mark.parametrize("label_index", [0, 1], ids=["dev", "release"])
def test_storage_profile_starts_rustfs_alone(label_index):
    """CURIE_OBJECT_STORE=s3 needs RustFS and its buckets, not the observability stack."""
    label, doc = compose_docs()[label_index]
    storage = {name for name, spec in doc["services"].items() if "storage" in spec["profiles"]}
    assert storage == {"rustfs-perms", "rustfs", "rustfs-init"}, label


@pytest.mark.parametrize("label_index", [0, 1], ids=["dev", "release"])
def test_factory_settings_of_the_local_quickstart_reach_the_services(label_index):
    """`curie factory quickstart --local` sets these; a missing name is dropped in silence."""
    label, doc = compose_docs()[label_index]
    api = service_env(doc, "curie-api")
    worker = service_env(doc, "curie-worker")
    assert api["GITHUB_APP_PRIVATE_KEY_FILE"] == "${GITHUB_APP_PRIVATE_KEY_FILE:-}", label
    for name in ("CURIE_DELIVERY_BUDGET_S", "CURIE_RUNNER_TOTAL_TIMEOUT_S"):
        assert worker[name] == f"${{{name}:-600}}", label


def test_api_langfuse_host_uses_unset_only_default():
    doc = yaml.safe_load(DEV_TEXT)
    assert service_env(doc, "curie-api")["LANGFUSE_HOST"] == "${LANGFUSE_HOST-http://langfuse-web:3000}"


@pytest.mark.parametrize("label_index", [0, 1], ids=["dev", "release"])
def test_ui_restarts_when_api_recreates(label_index):
    label, doc = compose_docs()[label_index]
    dep = doc["services"]["curie-ui"]["depends_on"]["curie-api"]
    assert dep.get("restart") is True, (
        f"{label}: curie-ui must restart when curie-api is recreated so nginx re-resolves its IP"
    )
