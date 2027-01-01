"""Reusable helpers for the sandbox-substrate resilience E2E scenario.

Two layers live here:

- **Pure helpers** (``thread_hash``, ``unique_marker``, ``final_frame``,
  ``collected_text``, ``detect_cross_talk``, ``pod_identity_gone``,
  ``pod_ready``, ``runner_token_secret_ref``) have no cluster or subprocess
  dependency and are unit-tested offline in ``test_resilience_harness_unit.py``.
- **Cluster helpers** (``kubectl``, ``pod_of_sandbox``, ``pod_uid``,
  ``read_pod``, ``wait_pod_identity_gone``, ``wait_pod_ready``,
  ``port_forward``, ``get_json``, ``post_event``, ``runner_bearer``,
  ``final_frame`` consumers, ``live_sandboxclaims``) mirror
  ``apps/worker/tests/sandbox/test_e2e_cluster.py`` and only run when a real
  cluster is configured.

The substrate seam is synchronous, so the scenario drives concurrency with a
``ThreadPoolExecutor``; nothing here is async.
"""

from __future__ import annotations

import base64
import contextlib
import hashlib
import json
import os
import socket
import subprocess
import time
import urllib.request
import uuid
from collections.abc import Callable, Iterator, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

import yaml

# Shared installations that are never task-owned and must not be targeted by
# the env-gated sandbox e2e.
RESERVED_E2E_NAMESPACES = frozenset({"curie", "default", "observability", "curie-g1"})
RESERVED_E2E_POOLS = frozenset({"curie-g1-runner-pool"})
SANDBOX_CLAIM_LABEL = "curietech.ai/thread-hash"


def forbidden_context(context: str) -> bool:
    """Whether scripts/kube-context-policy.sh refuses this context, or can't tell."""

    scripts = Path(__file__).resolve().parents[4] / "scripts"
    decision = subprocess.run(
        ["bash", "-c", 'source "$1" && curie_context_decision "$2" "$3"', "bash",
         str(scripts / "kube-context-policy.sh"), str(scripts / "check-kube-contexts.py"), context],
        check=False,
        capture_output=True,
        timeout=30,
    )
    return decision.returncode != 0


@dataclass(frozen=True)
class SandboxE2ETarget:
    """One explicitly selected, task-owned cluster target for the sandbox e2e."""

    context: str
    namespace: str
    pool: str
    kubeconfig: str
    history_base: str
    run_id: str


def require_explicit_target() -> SandboxE2ETarget:
    """Validate explicit context, private kubeconfig, and task-owned resources.

    The test must never fall back to the ambient kube context or a shared soak
    installation. Every call receives the same validated kubeconfig path,
    context, and namespace.
    """

    context = os.environ.get("CURIE_SANDBOX_E2E_CONTEXT", "")
    namespace = os.environ.get("CURIE_SANDBOX_E2E_NAMESPACE", "")
    pool = os.environ.get("CURIE_SANDBOX_E2E_POOL", "")
    kubeconfig_value = os.environ.get("KUBECONFIG", "")
    history_base = os.environ.get("CURIE_SANDBOX_E2E_HISTORY_BASE", "").rstrip("/")
    if not context or any(character.isspace() for character in context) or context.startswith("-"):
        raise AssertionError("CURIE_SANDBOX_E2E_CONTEXT must select one run-owned context")
    if forbidden_context(context):
        raise AssertionError("CURIE_SANDBOX_E2E_CONTEXT names a cluster this test must not touch")
    if (
        not namespace
        or namespace in RESERVED_E2E_NAMESPACES
        or namespace.startswith("curie-email")
    ):
        raise AssertionError(
            "CURIE_SANDBOX_E2E_NAMESPACE must name a task-owned installation namespace"
        )
    if not pool or pool in RESERVED_E2E_POOLS:
        raise AssertionError("CURIE_SANDBOX_E2E_POOL must name a task-owned warm pool")
    if not kubeconfig_value or ":" in kubeconfig_value:
        raise AssertionError("set one private KUBECONFIG file")
    try:
        parsed_history = urlparse(history_base)
        history_port = parsed_history.port
    except ValueError as exc:
        raise AssertionError(
            "CURIE_SANDBOX_E2E_HISTORY_BASE must name an absolute HTTP(S) transcript-key prefix"
        ) from exc
    if (
        parsed_history.scheme not in {"http", "https"}
        or not parsed_history.hostname
        or history_port is not None and not 1 <= history_port <= 65535
        or "?" in history_base
        or "#" in history_base
        or any(character.isspace() for character in history_base)
    ):
        raise AssertionError(
            "CURIE_SANDBOX_E2E_HISTORY_BASE must name an absolute HTTP(S) transcript-key prefix"
        )
    path = Path(kubeconfig_value).resolve()
    if not path.is_file():
        raise AssertionError(f"private KUBECONFIG file is unavailable: {path}")
    if path == (Path.home() / ".kube" / "config").resolve():
        raise AssertionError(
            "private KUBECONFIG must not use the default kubeconfig path"
        )
    if path.stat().st_mode & 0o077:
        raise AssertionError("private KUBECONFIG must deny group/world access")
    try:
        configuration = yaml.safe_load(path.read_text())
    except (OSError, yaml.YAMLError) as exc:
        raise AssertionError(f"private KUBECONFIG is unreadable: {exc}") from exc
    if not isinstance(configuration, dict):
        raise AssertionError("private KUBECONFIG must be a mapping")
    contexts = configuration.get("contexts")
    names = (
        [entry.get("name") for entry in contexts if isinstance(entry, dict)]
        if isinstance(contexts, list)
        else []
    )
    if names != [context]:
        raise AssertionError(
            "private KUBECONFIG must contain exactly one context matching "
            "CURIE_SANDBOX_E2E_CONTEXT"
        )
    if configuration.get("current-context") != context:
        raise AssertionError(
            "private KUBECONFIG current-context must match CURIE_SANDBOX_E2E_CONTEXT"
        )
    return SandboxE2ETarget(
        context=context,
        namespace=namespace,
        pool=pool,
        kubeconfig=str(path),
        history_base=history_base,
        run_id=uuid.uuid4().hex[:12],
    )


def kubectl_command(target: SandboxE2ETarget, *args: str) -> list[str]:
    """The explicit-context kubectl argv for every cluster read or write."""

    return [
        "kubectl",
        "--context",
        target.context,
        "--kubeconfig",
        target.kubeconfig,
        "-n",
        target.namespace,
        *args,
    ]


def port_forward_command(
    target: SandboxE2ETarget, pod: str, remote_port: int, local_port: int
) -> list[str]:
    """The explicit-context kubectl argv for reaching a sandbox pod."""

    return [
        *kubectl_command(target),
        "port-forward",
        f"pod/{pod}",
        f"{local_port}:{remote_port}",
    ]


def explicit_client_configuration(target: SandboxE2ETarget) -> Any:
    """Load the selected context into an explicit kubernetes client config."""

    from kubernetes import client as k8s_client
    from kubernetes import config as k8s_config

    configuration = k8s_client.Configuration()
    k8s_config.load_kube_config(
        config_file=target.kubeconfig,
        context=target.context,
        client_configuration=configuration,
    )
    configuration.retries = 0
    return configuration


def thread_hash_for(thread_key: str) -> str:
    """The claim label value the substrate uses for a thread key."""

    return hashlib.sha256(thread_key.encode("utf-8")).hexdigest()[:10]


def kubectl_resource_present(run_kubectl: Callable[..., str], resource: str, name: str) -> bool:
    """Whether a named resource exists; transport/auth errors propagate."""

    return bool(
        run_kubectl("get", resource, name, "--ignore-not-found", "-o", "name").strip()
    )


def wait_resource_absent(
    run_kubectl: Callable[..., str],
    resource: str,
    name: str,
    *,
    timeout: float = 60.0,
    message: str | None = None,
) -> None:
    """Wait until a named resource is absent, refusing to guess on read errors."""

    if not kubectl_resource_present(run_kubectl, resource, name):
        return
    timeout_seconds = max(1, int(timeout))
    try:
        run_kubectl(
            "wait",
            "--for=delete",
            f"{resource}/{name}",
            f"--timeout={timeout_seconds}s",
        )
    except Exception as exc:
        if message:
            raise AssertionError(message) from exc
        raise
    if kubectl_resource_present(run_kubectl, resource, name):
        raise AssertionError(message or f"{resource} {name} was not deleted")


def cleanup_sandbox_resources(
    thread_key: str,
    handles: Sequence[Any],
    release_claim: Callable[[Any], object],
    run_kubectl: Callable[..., str],
    *,
    timeout: float = 60.0,
) -> None:
    """Delete every claim, sandbox, and pod owned by one run and verify absence.

    Tracked handles are released independently of the live affinity route, and
    the thread-hash label finds any claim created before a handle was returned.
    Discovery failures do not stop known-resource cleanup; any absence that
    cannot be proven raises.
    """

    selector = f"{SANDBOX_CLAIM_LABEL}={thread_hash_for(thread_key)}"
    claim_names: set[str] = set()
    sandbox_names: set[str] = set()
    pod_names: set[str] = set()
    for handle in handles:
        claim = getattr(handle, "claim_name", "")
        sandbox = getattr(handle, "sandbox_name", "")
        if claim:
            claim_names.add(claim)
            pod_names.add(claim)
        if sandbox:
            sandbox_names.add(sandbox)
            pod_names.add(sandbox)
    for handle in handles:
        try:
            release_claim(handle)
        except Exception:  # noqa: BLE001 - absence verification below decides
            pass

    def collect(claims: list[dict[str, Any]]) -> None:
        for item in claims:
            metadata = item.get("metadata") or {}
            name = metadata.get("name")
            if isinstance(name, str) and name:
                claim_names.add(name)
                pod_names.add(name)
            status = item.get("status") or {}
            sandbox = (status.get("sandbox") or {}).get("name")
            if isinstance(sandbox, str) and sandbox:
                sandbox_names.add(sandbox)
                pod_names.add(sandbox)

    def delete_owned(errors: list[str]) -> None:
        for resource, names in (
            ("sandboxclaims", claim_names),
            ("sandboxes", sandbox_names),
            ("pods", pod_names),
        ):
            if not names:
                continue
            try:
                run_kubectl(
                    "delete",
                    resource,
                    *sorted(names),
                    "--ignore-not-found",
                    "--wait=false",
                )
            except Exception as exc:  # noqa: BLE001 - keep cleaning other kinds
                errors.append(f"delete {resource} failed: {exc}")

    def wait_known(errors: list[str]) -> None:
        for resource, names in (
            ("sandboxclaim", claim_names),
            ("sandbox", sandbox_names),
            ("pod", pod_names),
        ):
            for name in sorted(names):
                try:
                    wait_resource_absent(
                        run_kubectl, resource, name, timeout=timeout
                    )
                except Exception as exc:  # noqa: BLE001 - record every failure
                    errors.append(f"{resource}/{name}: {exc}")

    errors: list[str] = []
    try:
        raw = run_kubectl("get", "sandboxclaims", "-l", selector, "-o", "json")
        collect(list(json.loads(raw).get("items", [])))
    except Exception as exc:  # noqa: BLE001 - keep cleaning known resources
        errors.append(f"initial claim discovery failed: {exc}")
    delete_owned(errors)
    wait_known(errors)

    # Reconcile anything that appeared or was not visible during the first pass.
    discovered = set(claim_names), set(sandbox_names)
    try:
        raw = run_kubectl("get", "sandboxclaims", "-l", selector, "-o", "json")
        items = list(json.loads(raw).get("items", []))
        collect(items)
        delete_owned(errors)
        wait_known(errors)
    except Exception as exc:  # noqa: BLE001 - absence below decides
        errors.append(f"claim reconciliation failed: {exc}")
    if (claim_names, sandbox_names) != discovered:
        delete_owned(errors)
        wait_known(errors)

    # Final pass: delete and wait errors are diagnostic, but resources still
    # present or whose absence cannot be verified fail cleanup.
    remaining: list[str] = []
    try:
        raw = run_kubectl("get", "sandboxclaims", "-l", selector, "-o", "json")
        items = list(json.loads(raw).get("items", []))
        collect(items)
        delete_owned(errors)
        wait_known(errors)
        raw = run_kubectl("get", "sandboxclaims", "-l", selector, "-o", "json")
        for item in json.loads(raw).get("items", []):
            name = (item.get("metadata") or {}).get("name")
            remaining.append(f"sandboxclaim/{name}")
    except Exception as exc:  # noqa: BLE001 - unverified absence must fail
        remaining.append(f"final claim list failed: {exc}")
    for resource, names in (
        ("sandboxclaim", claim_names),
        ("sandbox", sandbox_names),
        ("pod", pod_names),
    ):
        for name in sorted(names):
            try:
                if kubectl_resource_present(run_kubectl, resource, name):
                    remaining.append(f"{resource}/{name}")
            except Exception as exc:  # noqa: BLE001 - unverified absence must fail
                remaining.append(f"{resource}/{name} unverified: {exc}")
    if remaining:
        raise AssertionError(f"owned sandbox cleanup unverified: {remaining + errors}")


@dataclass(frozen=True)
class ResilienceConfig:
    """Frozen knobs for one resilience E2E invocation, built from the environment.

    The namespace, pool, and Valkey defaults match the sandbox e2e template so
    the two suites can share a standing cluster and dev stack.

    ``history_base`` (``CURIE_SANDBOX_E2E_HISTORY_BASE``) is the cluster-reachable
    state-API transcript-key prefix the resume phase injects. The runner rejects
    any ``CURIE_HISTORY_REF`` that is not an ``http(s)://`` state-API URL
    (``runner/src/curie_runner/history.py``, ``resolve_history``), so a resumed
    pod cannot boot without one; the resume phase says so rather than guessing.
    """

    namespace: str
    pool: str
    valkey_host: str
    valkey_port: int
    valkey_password: str | None
    concurrency: int
    batch: int
    runs: int
    live_creds: bool
    history_base: str

    @classmethod
    def from_env(cls) -> ResilienceConfig:
        password = os.environ.get("TEST_VALKEY_PW", "valkeypass") or None
        live = bool(
            os.environ.get("CLAUDE_CODE_OAUTH_TOKEN") or os.environ.get("ANTHROPIC_API_KEY")
        )
        return cls(
            namespace=os.environ.get("CURIE_SANDBOX_E2E_NAMESPACE", "curie-g1"),
            pool=os.environ.get("CURIE_SANDBOX_E2E_POOL", "curie-g1-runner-pool"),
            valkey_host=os.environ.get("TEST_VALKEY_HOST", "localhost"),
            valkey_port=int(os.environ.get("TEST_VALKEY_PORT", "26379")),
            valkey_password=password,
            concurrency=int(os.environ.get("CURIE_SANDBOX_E2E_CONCURRENCY", "5")),
            batch=int(os.environ.get("CURIE_SANDBOX_E2E_BATCH", "3")),
            runs=int(os.environ.get("CURIE_SANDBOX_E2E_RUNS", "1")),
            live_creds=live,
            history_base=os.environ.get("CURIE_SANDBOX_E2E_HISTORY_BASE", ""),
        )


# -- pure helpers (offline-unit-testable) -----------------------------------


def thread_hash(thread_key: str) -> str:
    """The sha256[:10] thread hash the worker stamps on claim names and labels.

    Mirrors ``SubstrateConfig.claim_name_for`` and the ``curietech.ai/thread-hash``
    label so the scenario can select a thread's cluster-side resources by label.
    """

    return hashlib.sha256(thread_key.encode("utf-8")).hexdigest()[:10]


def unique_marker(prefix: str, seed: int) -> str:
    """A deterministic-per-(prefix, seed), collision-resistant content token.

    Deterministic so the offline unit tests can assert stability; unique across
    seeds so distinct threads carry distinct markers. No wall-clock input.
    """

    digest = hashlib.sha256(f"{prefix}:{seed}".encode()).hexdigest()[:8]
    return f"soakmark-{prefix}-{seed}-{digest}"


def final_frame(frames: Sequence[dict[str, object]]) -> dict[str, object] | None:
    """The last frame whose ``type`` is ``final``, or None if there is none."""

    for frame in reversed(frames):
        if frame.get("type") == "final":
            return frame
    return None


def collected_text(frames: Sequence[dict[str, object]]) -> str:
    """Concatenate the ``text`` field across every text-bearing frame.

    ACI outbound frames (``text_delta``, ``tool_note``, ``final``) all carry a
    ``text`` field; joining them yields the full assistant utterance for a turn.
    """

    parts: list[str] = []
    for frame in frames:
        value = frame.get("text")
        if isinstance(value, str) and value:
            parts.append(value)
    return " ".join(parts)


def pod_ready(pod: dict[str, object] | None) -> bool:
    """True when the pod reports ``Ready=True``.

    ``None`` (no such pod) and a pod with no Ready condition are both not-ready.
    """

    if pod is None:
        return False
    status = pod.get("status")
    if not isinstance(status, dict):
        return False
    conditions = status.get("conditions")
    if not isinstance(conditions, list):
        return False
    for condition in conditions:
        if isinstance(condition, dict) and condition.get("type") == "Ready":
            return condition.get("status") == "True"
    return False


def pod_identity_gone(pod: dict[str, object] | None, original_uid: str) -> bool:
    """True when the pod identity named by ``original_uid`` is no longer present.

    Two distinct cluster states both mean the original identity is gone:

    - the pod name resolves to nothing (``pod is None``), the ordinary case; and
    - the name resolves to a *different* ``metadata.uid``, which is what the
      sandbox controller produces when it recreates a deleted pod under the same
      name. A name-only check mistakes that replacement for a failed deletion.

    An unchanged UID means the original pod is still there and the caller must
    keep waiting.
    """

    if pod is None:
        return True
    return pod_uid(pod) != original_uid


def runner_token_secret_ref(pod: dict[str, object]) -> tuple[str, str] | None:
    """The ``(secret name, key)`` the pod's runner reads ``CURIE_RUNNER_TOKEN`` from.

    A warm pod carries the chart-owned token through a ``secretKeyRef`` (#3821);
    a bound claim's per-claim injection replaces it with a plain value. Only the
    container named ``runner`` counts: an init container or a sidecar carrying a
    same-named entry is not the bearer the runner enforces. ``None`` when the
    runner's entry is a plain value or there is no entry at all.
    """

    spec = pod.get("spec")
    if not isinstance(spec, dict):
        return None
    containers = spec.get("containers")
    if not isinstance(containers, list):
        return None
    for container in containers:
        if not isinstance(container, dict) or container.get("name") != "runner":
            continue
        for entry in container.get("env") or []:
            if not isinstance(entry, dict) or entry.get("name") != "CURIE_RUNNER_TOKEN":
                continue
            value_from = entry.get("valueFrom")
            ref = value_from.get("secretKeyRef") if isinstance(value_from, dict) else None
            if not isinstance(ref, dict):
                return None
            name, key = ref.get("name"), ref.get("key")
            if isinstance(name, str) and name and isinstance(key, str) and key:
                return name, key
            return None
    return None


def detect_cross_talk(marker: str, other_markers: Sequence[str], text: str) -> bool:
    """True if any foreign marker (a marker other than this thread's) is in ``text``.

    A thread's own ``marker`` is expected in its reply; a foreign marker leaking
    into this thread's reply is cross-talk between threads.
    """

    return any(other != marker and other in text for other in other_markers)


# -- cluster helpers (require a configured cluster) --------------------------


def kubectl(cfg: ResilienceConfig, *args: str) -> str:
    """Run a namespaced ``kubectl`` command and return stdout."""

    result = subprocess.run(
        ["kubectl", "-n", cfg.namespace, *args],
        check=True,
        capture_output=True,
        text=True,
        timeout=60,
    )
    return result.stdout


def pod_of_sandbox(cfg: ResilienceConfig, name: str) -> dict[str, object]:
    """The pod object for a sandbox (pod name == sandbox name)."""

    raw = kubectl(cfg, "get", "pod", name, "-o", "json")
    return dict(json.loads(raw))


def pod_uid(pod: dict[str, object]) -> str:
    """The pod's ``metadata.uid`` (identity that changes on a rebuild)."""

    metadata = pod["metadata"]
    assert isinstance(metadata, dict)
    uid = metadata["uid"]
    assert isinstance(uid, str)
    return uid


@contextlib.contextmanager
def port_forward(cfg: ResilienceConfig, pod: str, remote_port: int) -> Iterator[str]:
    """Port-forward to a sandbox pod and yield the local base URL."""

    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        local_port = probe.getsockname()[1]
    proc = subprocess.Popen(
        [
            "kubectl",
            "-n",
            cfg.namespace,
            "port-forward",
            f"pod/{pod}",
            f"{local_port}:{remote_port}",
        ],
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
    )
    try:
        assert proc.stdout is not None
        line = proc.stdout.readline()
        if "Forwarding from" not in line:
            raise RuntimeError(f"port-forward failed: {line}")
        yield f"http://127.0.0.1:{local_port}"
    finally:
        proc.terminate()
        proc.wait(timeout=10)


def get_json(base: str, path: str) -> dict[str, object]:
    """GET ``{base}{path}`` and parse the JSON body."""

    with urllib.request.urlopen(f"{base}{path}", timeout=10) as resp:
        return dict(json.loads(resp.read()))


def post_event(
    base: str, text: str, *, token: str, user: str = "U-soak", ts: str = "1.0"
) -> list[dict[str, object]]:
    """POST an ACI ``message`` event and return the parsed NDJSON frames.

    ``token`` is the bearer the claimed runner enforces. A cluster runner always
    enforces one (#3821): the per-claim minted token on a bound claim, the
    chart's warm-pod token otherwise, so callers resolve it with
    ``runner_bearer`` rather than passing the claim's token straight through.
    """

    body = json.dumps(
        {"kind": "event", "type": "message", "text": text, "user": user, "ts": ts}
    ).encode()
    headers = {"Content-Type": "application/json"}
    if token:
        headers["Authorization"] = f"Bearer {token}"
    request = urllib.request.Request(f"{base}/v1/event", data=body, headers=headers)
    with urllib.request.urlopen(request, timeout=90) as resp:
        return [json.loads(line) for line in resp.read().splitlines() if line.strip()]


def runner_bearer(cfg: ResilienceConfig, token: str, pod: dict[str, object]) -> str:
    """The bearer to present to a claimed runner.

    ``token`` (the claim's per-claim token) wins when set. A warm claim carries
    none, so the runner enforces the chart-owned warm-pod token its pod reads
    from a Secret; read that Secret the same way the pod does.
    """

    if token.strip():
        return token
    ref = runner_token_secret_ref(pod)
    if ref is None:
        raise AssertionError(
            "the claimed runner carries no CURIE_RUNNER_TOKEN at all; a cluster "
            "runner must always enforce a bearer (#3821)"
        )
    name, key = ref
    encoded = kubectl(cfg, "get", "secret", name, "-o", f"jsonpath={{.data.{key}}}")
    return base64.b64decode(encoded).decode("utf-8")


def live_sandboxclaims(
    cfg: ResilienceConfig, thread_hash_value: str
) -> list[dict[str, object]]:
    """SandboxClaim objects tagged with the given thread hash label.

    Used to assert exactly one live claim survives a chaos kill and re-claim
    (no orphaned or duplicated claim for the thread).
    """

    raw = kubectl(
        cfg,
        "get",
        "sandboxclaims",
        "-l",
        f"curietech.ai/thread-hash={thread_hash_value}",
        "-o",
        "json",
    )
    items = json.loads(raw).get("items", [])
    return [dict(item) for item in items]


class PodReadError(RuntimeError):
    """A pod read failed for a reason that is not "the pod does not exist".

    Authorization failures, transport failures, and malformed API responses all
    raise this rather than being read as a deletion.
    """


def read_pod(cfg: ResilienceConfig, name: str) -> dict[str, object] | None:
    """The pod object for ``name``, or ``None`` when the API says it does not exist.

    ``--ignore-not-found`` makes the API itself answer the question: a missing
    pod is an empty body with exit 0, and every other failure (RBAC, an
    unreachable API server, a credential-helper that will not run, a timeout)
    is a non-zero exit that raises :class:`PodReadError`. Matching ``kubectl``
    stderr text would be wrong here -- an auth message such as ``exec:
    executable kubelogin not found`` contains "not found" and would certify a
    deletion nobody observed.

    A body that parses but carries no usable ``metadata.uid`` is also a failed
    read, not a pod: identity is the whole question this answers.
    """

    try:
        raw = kubectl(cfg, "get", "pod", name, "--ignore-not-found", "-o", "json")
    except subprocess.CalledProcessError as exc:
        stderr = (exc.stderr or "").strip()
        raise PodReadError(f"pod read for {name} failed: {stderr}") from exc
    except subprocess.SubprocessError as exc:
        raise PodReadError(f"pod read for {name} failed: {exc}") from exc
    if not raw.strip():
        return None
    try:
        parsed = json.loads(raw)
    except ValueError as exc:
        raise PodReadError(f"pod read for {name} returned malformed JSON") from exc
    if not isinstance(parsed, dict):
        raise PodReadError(f"pod read for {name} returned an unexpected body")
    metadata = parsed.get("metadata")
    uid = metadata.get("uid") if isinstance(metadata, dict) else None
    if not isinstance(uid, str) or not uid:
        raise PodReadError(f"pod read for {name} returned no metadata.uid")
    return dict(parsed)


def wait_pod_identity_gone(
    cfg: ResilienceConfig,
    sandbox_name: str,
    original_uid: str,
    *,
    timeout: float = 90.0,
    poll_interval: float = 1.0,
    sleep: Callable[[float], None] = time.sleep,
    clock: Callable[[], float] = time.monotonic,
) -> dict[str, object] | None:
    """Block until the pod identity ``original_uid`` disappears; return what replaced it.

    Returns ``None`` if the name went away entirely, or the replacement pod
    object if the controller recreated it under the same name. Raises
    ``AssertionError`` if ``original_uid`` is still present at ``timeout``, and
    propagates :class:`PodReadError` for any read that did not answer the
    question.

    ``sleep`` and ``clock`` are injected so the offline unit tests can exercise
    every branch, including the timeout, without a cluster or real waiting.
    """

    deadline = clock() + timeout
    while True:
        pod = read_pod(cfg, sandbox_name)
        if pod_identity_gone(pod, original_uid):
            return pod
        if clock() >= deadline:
            raise AssertionError(
                f"pod {sandbox_name} still carries uid {original_uid} after {timeout}s"
            )
        sleep(poll_interval)


def wait_pod_ready(
    cfg: ResilienceConfig,
    sandbox_name: str,
    *,
    timeout: float = 120.0,
    poll_interval: float = 1.0,
    sleep: Callable[[float], None] = time.sleep,
    clock: Callable[[], float] = time.monotonic,
) -> dict[str, object]:
    """Block until ``sandbox_name`` reports ``Ready=True`` and return that pod.

    A claim satisfied by a pod the controller has just rebuilt can be handed back
    before that pod serves, so the recovery assertions state readiness rather
    than racing a port-forward against container start. Failing to become ready
    inside ``timeout`` is a failure, never a pass: this waits for the assertion,
    it does not relax it. A read that cannot answer still raises
    :class:`PodReadError`.
    """

    deadline = clock() + timeout
    while True:
        pod = read_pod(cfg, sandbox_name)
        if pod_ready(pod):
            assert pod is not None
            return pod
        if clock() >= deadline:
            raise AssertionError(
                f"pod {sandbox_name} was not Ready within {timeout}s"
            )
        sleep(poll_interval)
