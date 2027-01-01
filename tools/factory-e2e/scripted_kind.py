"""Run the real factory on an owned kind cluster with recorded external seams."""

from __future__ import annotations

import argparse
import base64
import fcntl
import hashlib
import importlib.util
import ipaddress
import json
import math
import os
import random
import re
import shutil
import signal
import socket
import sqlite3
import ssl
import subprocess
import sys
import tempfile
import textwrap
import threading
import time
import uuid
from pathlib import Path
from typing import Any, cast
from urllib.parse import urlsplit
from urllib.request import Request, urlopen

import factory_e2e as fe
import jira_one_ticket_run
import kind_images
import one_ticket_jira
import one_ticket_run
import one_ticket_scenario
import scripted_lanes
import scripted_scenario as scenario
from kind_install import DOCKER_HUB_MIRROR_PATCH

REPO_ROOT = Path(__file__).resolve().parents[2]
FIXTURE = REPO_ROOT / "tools/factory-e2e/fixtures/unitconv"
ISSUE = REPO_ROOT / "tools/factory-e2e/fixtures/unitconv-issue.md"
TRANSCRIPT = REPO_ROOT / "tools/model-script/transcripts/unitconv-issue.json"
# The scripted parser's --transcript default, relative to the command's directory.
DEFAULT_TRANSCRIPT_ARG = Path("tools/model-script/transcripts/unitconv-issue.json")
IMAGES = ("curie-api:local", "curie-worker:local", "curie-ui:local", "curie-runner:latest")
# The chart runs its channel gateway on the dispatcher image, which
# install_values names curie-dispatcher:local. A run that enables the gateway
# builds and imports it beside the other candidates.
GATEWAY_COMPONENT = "dispatcher"
GATEWAY_IMAGE = f"curie-{GATEWAY_COMPONENT}:local"
# The tracker intake poll interval of this install.
TRACKER_POLL_SECONDS = 5
BOUND_SECONDS = 2400
# The factory progress card must settle this long after the final issue comment.
SLACK_PROGRESS_SECONDS = 180
RECORD_BUDGET_USD = 20
RECORD_REQUEST_RESERVE_USD = 2.0
RECORD_ATTEMPTS = 3
# The gateway sends this to the in-process Slack recorder only; it is no credential.
SCRIPTED_SLACK_BOT_TOKEN = "xoxb-0000000000-scripted-example"
# The learned rules chain (#5799) runs in its own driver, learned_rules_run.
LEARNED_RULES = "learned-rules"
RECORDING_SCENARIOS = frozenset({"publication", LEARNED_RULES})
# The jira-one-ticket install's tracker, binding and the Secret of its token.
JIRA_SCENARIO = "jira-one-ticket"
JIRA_TRACKER = "jira-stub"
JIRA_BINDING = "jira-stub-binding"
JIRA_SECRET_NAME = "jira-stub-token"
FIXTURE_REPOSITORY = "acme-corp/acme-bot"
# The GitHub stub's id for the fixture repository.
FIXTURE_REPOSITORY_ID = "4401"


class ScriptedScenarioError(RuntimeError):
    """The disposable scenario failed to prove its protected facts."""


# kind writes one status line as each create phase starts (bullet) and ends
# (check or cross). Without a terminal they arrive as plain lines, and they
# hold only kind's fixed phase text and the node image name.
_KIND_STATUS_LINE = re.compile(r"^ [\u2022\u2713\u2717] \S.*$")


def kind_progress_lines(stderr: str | bytes | None) -> list[str]:
    """kind's status lines from create output, without any other output."""

    if isinstance(stderr, bytes):
        stderr = stderr.decode("utf-8", errors="replace")
    return [line for line in (stderr or "").splitlines() if _KIND_STATUS_LINE.match(line)]


def _module(name: str, path: Path) -> Any:
    spec = importlib.util.spec_from_file_location(name, path)
    if spec is None or spec.loader is None:
        raise fe.ConfigError(f"missing scripted dependency: {path.name}")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def validate_configuration(args: argparse.Namespace) -> None:
    """Refuse malformed inputs before any external resource is created."""

    if args.scenario == "facts":
        if args.record:
            raise fe.ConfigError("the facts scenario never records or calls a model")
        return
    if args.record:
        if args.scenario not in RECORDING_SCENARIOS:
            raise fe.ConfigError(
                "only the publication scenario supports recording, besides learned-rules"
            )
        if not os.environ.get("CURIE_FACTORY_RECORD_KEY"):
            raise fe.ConfigError("recording requires CURIE_FACTORY_RECORD_KEY")
        if args.scenario == LEARNED_RULES and Path(args.transcript) != DEFAULT_TRANSCRIPT_ARG:
            # The recording writes the A file and its -b and -c siblings.
            import learned_rules_lanes

            try:
                learned_rules_lanes.transcript_paths(Path(args.transcript))
            except scripted_lanes.LaneError as exc:
                raise fe.ConfigError(f"transcript {args.transcript}: {exc}") from None
        return
    if args.scenario == JIRA_SCENARIO:
        # The scenario replays the one-ticket transcript on the Jira channel.
        loader = Path(__file__).resolve().parents[2] / "tools/model-script/model_script.py"
        try:
            jira_one_ticket_run.transcript_for_jira(
                _module("factory_model_script_check", loader).load_transcript(
                    one_ticket_run.TRANSCRIPT
                )
            )
        except (OSError, ValueError, RuntimeError) as exc:
            raise fe.ConfigError(f"the one-ticket transcript is unusable on Jira: {exc}") from None
        return
    transcripts = [Path(args.transcript)]
    if args.scenario == LEARNED_RULES:
        # The learned rules chain replays one transcript per ticket: the A file
        # the command names and its -b and -c siblings.
        import learned_rules_lanes

        try:
            transcripts = list(learned_rules_lanes.transcript_paths(Path(args.transcript)).values())
        except scripted_lanes.LaneError as exc:
            raise fe.ConfigError(f"transcript {args.transcript}: {exc}") from None
    loader = Path(__file__).resolve().parents[2] / "tools/model-script/model_script.py"
    for transcript in transcripts:
        if not transcript.is_file():
            raise fe.ConfigError(
                f"transcript {transcript} is missing; use scripted --scenario "
                f"{args.scenario if args.scenario == LEARNED_RULES else 'publication'} --record"
            )
        try:
            _module("factory_model_script_check", loader).load_transcript(transcript)
        except (OSError, ValueError) as exc:
            raise fe.ConfigError(f"transcript {transcript} is malformed: {exc}") from None


def scripted_values(
    *,
    model_base_url: str,
    github_api: str,
    clone_base: str,
    ca_configmap: str,
    runner_image: str,
    slack_api_base_url: str | None = None,
    image_tag: str | None = None,
) -> dict[str, Any]:
    """Candidate chart values using only the disposable external endpoints.

    With ``slack_api_base_url`` the chart deploys its channel gateway against
    that Slack Web API endpoint, so factory Slack posts reach the recorder.
    """

    config = fe.FactoryConfig(
        kube_context="kind-local",
        app_id="51",
        installation_id=5501,
        private_key_file=Path("app.pem"),
        repo="acme-corp/acme-bot",
        label="factory",
        mention="curie-factory-bot",
        cloudflared="unused",
        priority_classes=None,
        restore_webhook_url=None,
        webhook_secret="example-scripted-webhook-secret",
        actor_token="example-scripted",
        model=fe.DEFAULT_MODEL,
        model_context_tokens=None,
        model_base_url=model_base_url,
    )
    values = fe.install_values(
        config,
        candidate="local",
        app_key_secret="factory-app",
        consumer_controller=False,
        local_images=True,
    )
    if image_tag is not None:
        for component in ("api", "worker", "ui", "dispatcher"):
            values[component]["image"]["tag"] = image_tag
    values["api"].update(githubApiUrl=github_api, githubCloneBase=clone_base)
    # The factory reads the stub through its own code host and tracker entries.
    for entry in (*values["factory"]["codeHosts"], *values["factory"]["trackers"]):
        entry["apiUrl"] = github_api
        entry["host"] = urlsplit(github_api).netloc
    values["factory"]["trackers"][0]["pollIntervalSeconds"] = TRACKER_POLL_SECONDS
    values["codeHostTrust"] = {
        "caBundle": {"configMapRef": {"name": ca_configmap, "key": "ca.pem"}}
    }
    values["dispatcher"]["deploy"] = False
    values["mailAdapter"]["deploy"] = False
    # Match the documented minimal backing posture in upgrade-drill: factory
    # observations use Postgres and the stub, while optional trace stores add
    # several gigabytes of image data without participating in these facts.
    # API, worker, UI, Postgres, Valkey and S3 remain the real chart workloads.
    values["langfuse"] = {"deploy": False, "host": "langfuse.example.com"}
    values["clickhouse"] = {"deploy": False}
    values["otelCollector"] = {"deploy": False, "telemetryDisabled": True}
    values["agentSandbox"]["deploy"] = True
    # The platform runner and the bundle layer both live in the owned registry
    # and are pulled through the node's configured mirror. Naming the runner by
    # its registry lets `curie cluster deploy` prove the layer's base.
    values["agentSandbox"]["runner"]["image"] = runner_image
    values["agentSandbox"]["runner"]["prewarm"] = {"imagePullPolicy": "IfNotPresent"}
    values["agentSandbox"]["runner"]["imagePullPolicy"] = "IfNotPresent"
    allowed = values["security"]["networkPolicy"]["allowedEgress"]
    allowed.append(fe.model_proxy_egress(clone_base))
    if slack_api_base_url is not None:
        values.setdefault("dispatcher", {}).setdefault("slack", {})["botToken"] = (
            SCRIPTED_SLACK_BOT_TOKEN
        )
        values.setdefault("worker", {})["slackApiBaseUrl"] = slack_api_base_url
    return values


def add_jira_tracker(values: dict[str, Any], *, api_url: str, host: str) -> None:
    """One Jira Cloud tracker and its binding to the fixture repository.

    The entries have the shape ``curie factory quickstart --tracker jira-cloud
    --code-host github`` writes (its Jira Cloud module):
    a ``static_token`` credential with the bot's email as username, the bot's
    accountId as the mention, the binding scoped to the site's cloudId, and an
    allowlist start authority. The GitHub tracker stays beside it, since the
    chart pairs a GitHub code host with a GitHub tracker; no GitHub issue is
    labelled on this install.
    """

    factory = values["factory"]
    code_host = factory["codeHosts"][0]["name"]
    factory["trackers"].append(
        {
            "name": JIRA_TRACKER,
            "kind": "jira_cloud",
            "host": host,
            "apiUrl": api_url,
            "label": one_ticket_scenario.LABEL,
            "mention": one_ticket_jira.BOT_ACCOUNT_ID,
            "pollIntervalSeconds": TRACKER_POLL_SECONDS,
            "credential": {
                "type": "static_token",
                "username": one_ticket_jira.BOT_EMAIL,
                "existingSecret": JIRA_SECRET_NAME,
                "existingSecretKey": "token",
            },
        }
    )
    alias = FIXTURE_REPOSITORY.rsplit("/", 1)[1]
    factory["bindings"] = [
        {
            "name": JIRA_BINDING,
            "tracker": JIRA_TRACKER,
            "trackerScopeId": one_ticket_jira.CLOUD_ID,
            "repos": [
                {
                    "alias": alias,
                    "codeHost": code_host,
                    "projectId": FIXTURE_REPOSITORY_ID,
                    "path": FIXTURE_REPOSITORY,
                }
            ],
            "defaultRepo": alias,
            "startAuthority": {
                "type": "allowlist",
                "accounts": [one_ticket_jira.LABELLER["account_id"]],
            },
        }
    ]


def publication_stub_egress_policy(policies: dict[str, Any], clone_base: str) -> dict[str, Any]:
    """A test-owned egress allow from publication Jobs to the GitHub stub.

    ``policies`` is the kubectl List of the chart's publication NetworkPolicies.
    The new policy selects the same pods in the same namespace. NetworkPolicies
    are additive, so the chart's policy is left exactly as shipped.
    """

    items = policies.get("items") or []
    if len(items) != 1:
        raise ScriptedScenarioError(
            f"expected exactly one chart publication NetworkPolicy, found {len(items)}"
        )
    chart_policy = items[0]
    rule = fe.model_proxy_egress(clone_base)
    return {
        "apiVersion": "networking.k8s.io/v1",
        "kind": "NetworkPolicy",
        "metadata": {
            "name": "scripted-github-stub-publication-egress",
            "namespace": chart_policy["metadata"]["namespace"],
        },
        "spec": {
            "podSelector": chart_policy["spec"]["podSelector"],
            "policyTypes": ["Egress"],
            "egress": [{"to": [{"ipBlock": {"cidr": rule["cidr"]}}], "ports": rule["ports"]}],
        },
    }


def assert_observed(preflight_outcome: str, publication_paths: list[str]) -> None:
    scenario.assert_preflight_outcome(preflight_outcome)
    scenario.assert_publication_paths(publication_paths)


def assert_pull_request_decisions(bundle: Path, pull: dict[str, Any]) -> int:
    rules = _module("factory_decisions_section", bundle / "hooks/decisions_section.py")
    try:
        return len(rules.parse_decisions_section(pull.get("body")))
    except ValueError as exc:
        raise ScriptedScenarioError(
            f"stub pull request has an invalid Decisions section: {exc}"
        ) from None


def assert_facts_scenario(answer: dict[str, Any], request_id: str) -> None:
    """Independent outcome assertions; a violating answer makes the driver fail."""
    if (
        answer.get("schema_version") != 1
        or answer.get("kind") != "factory_facts"
        or answer.get("request", {}).get("comment_id") != request_id
        or answer.get("admission") != "not_requested"
        or answer.get("deployment_readiness") != "unvalidated"
        or answer.get("label_route", {}).get("route") != "github_user_via_app"
        or answer.get("binding", {}).get("state") != "bound"
    ):
        raise ScriptedScenarioError("facts answer violated the exchange contract")
    groups = [*answer["executables"], *answer["services"], answer["model_credit"]]
    if not groups or any(
        f.get("state") != "unknown" or f.get("reason") != "observation_missing" for f in groups
    ):
        raise ScriptedScenarioError("unobserved facts were not unknown")


def verdict(preflight_outcome: str, publication_paths: list[str]) -> int:
    try:
        assert_observed(preflight_outcome, publication_paths)
    except scenario.ScenarioAssertionError:
        return fe.EXIT_FAILED
    return 0


_REDACT_TEXT: Any = None
_INSTALL_EVIDENCE_TEXT_LIMIT = 4000
_INSTALL_DIAGNOSTIC_BUDGET_SECONDS = 45.0


def _redact_text(value: str) -> str:
    """``redact_text`` from the telemetry package, without requiring an install."""

    global _REDACT_TEXT
    if _REDACT_TEXT is None:
        try:
            from curie_telemetry.redact import redact_text
        except ImportError:
            path = REPO_ROOT / "packages/telemetry/src/curie_telemetry/redact.py"
            spec = importlib.util.spec_from_file_location("_curie_install_redact", path)
            if spec is None or spec.loader is None:
                raise ImportError(str(path)) from None
            module = importlib.util.module_from_spec(spec)
            # dataclasses resolves a class's module through sys.modules.
            sys.modules[spec.name] = module
            try:
                spec.loader.exec_module(module)
            except BaseException:
                sys.modules.pop(spec.name, None)
                raise
            redact_text = module.redact_text
        _REDACT_TEXT = redact_text
    return _REDACT_TEXT(value)


class _RedactionUnavailable(RuntimeError):
    """The telemetry redactor could not be loaded, so evidence is not written."""


# A private key whose END line never arrives because the text was cut short.
# A complete key is left for the telemetry redactor's own pem_private_key rule.
_TRUNCATED_PRIVATE_KEY = re.compile(
    r"-----BEGIN ([A-Z0-9 ]*PRIVATE KEY)-----(?:(?!-----END \1-----).)*\Z", re.DOTALL
)
# A private key whose BEGIN line was dropped because a bounded read kept only
# the tail (kubectl logs --tail). Applied after the redactor has removed every
# complete key, so any END line left has no BEGIN: all text before it goes.
_HEADLESS_PRIVATE_KEY = re.compile(r"\A.*-----END [A-Z0-9 ]*PRIVATE KEY-----", re.DOTALL)
# Free-text fields can name hosts, registries and paths that no redaction rule
# recognises. They stay in the private diagnostics database; the published
# digest carries only statuses, reasons, counts and the release's own names.
_PRIVATE_ONLY_EVIDENCE_KEYS = frozenset({"install_output", "description", "logs", "message"})


def _public_install_digest(value: Any) -> Any:
    if isinstance(value, dict):
        return {
            key: _public_install_digest(item)
            for key, item in value.items()
            if key not in _PRIVATE_ONLY_EVIDENCE_KEYS
        }
    if isinstance(value, list):
        return [_public_install_digest(item) for item in value]
    return value


def _bounded_text(value: str) -> str:
    if len(value) <= _INSTALL_EVIDENCE_TEXT_LIMIT:
        return value
    return value[-_INSTALL_EVIDENCE_TEXT_LIMIT:]


def _json_object(raw: str) -> Any:
    try:
        return json.loads(raw)
    except ValueError:
        return None


def _object_list(document: Any) -> list[dict[str, Any]]:
    items = document.get("items") if isinstance(document, dict) else document
    if not isinstance(items, list):
        return []
    return [item for item in items if isinstance(item, dict)]


def _event_rows(events: list[dict[str, Any]], kind: str, name: str) -> list[dict[str, Any]]:
    rows = []
    for event in events:
        involved = event.get("involvedObject")
        involved = involved if isinstance(involved, dict) else {}
        if involved.get("kind") != kind or involved.get("name") != name:
            continue
        rows.append(
            {
                "type": event.get("type"),
                "reason": event.get("reason"),
                "message": event.get("message"),
                "count": event.get("count"),
                "kind": kind,
                "name": name,
            }
        )
    return rows


def _condition_rows(conditions: Any) -> list[dict[str, Any]]:
    rows = []
    for condition in conditions or []:
        if not isinstance(condition, dict):
            continue
        rows.append(
            {
                "type": condition.get("type"),
                "status": condition.get("status"),
                "reason": condition.get("reason"),
                "message": condition.get("message"),
            }
        )
    return rows


def _waiting_rows(status: dict[str, Any]) -> list[dict[str, Any]]:
    rows = []
    for key in ("initContainerStatuses", "containerStatuses", "ephemeralContainerStatuses"):
        for container in status.get(key) or []:
            if not isinstance(container, dict):
                continue
            state = container.get("state") if isinstance(container.get("state"), dict) else {}
            waiting = state.get("waiting") if isinstance(state.get("waiting"), dict) else None
            if not waiting:
                continue
            rows.append(
                {
                    "container": container.get("name"),
                    "reason": waiting.get("reason"),
                    "message": waiting.get("message"),
                }
            )
    return rows


def _hook_needs_evidence(job: dict[str, Any]) -> bool:
    metadata = job.get("metadata") if isinstance(job.get("metadata"), dict) else {}
    raw_annotations = metadata.get("annotations")
    annotations = raw_annotations if isinstance(raw_annotations, dict) else {}
    if "helm.sh/hook" not in annotations:
        return False
    status = job.get("status") if isinstance(job.get("status"), dict) else {}
    if status.get("succeeded") and not status.get("failed") and not status.get("active"):
        failed = any(
            item.get("type") == "Failed" and item.get("status") == "True"
            for item in _condition_rows(status.get("conditions"))
        )
        if not failed:
            return False
    return True


def _pod_owned_by(pod: dict[str, Any], job_name: str) -> bool:
    metadata = pod.get("metadata") if isinstance(pod.get("metadata"), dict) else {}
    labels = metadata.get("labels") if isinstance(metadata.get("labels"), dict) else {}
    if labels.get("job-name") == job_name:
        return True
    for owner in metadata.get("ownerReferences") or []:
        if isinstance(owner, dict) and owner.get("kind") == "Job" and owner.get("name") == job_name:
            return True
    return False


def docker_command_environment(environment: dict[str, str]) -> dict[str, str]:
    """Use one caller-selected endpoint for Docker, kind and buildx."""

    env = dict(environment)
    context = env.get("DOCKER_CONTEXT") or "default"
    if not env.get("DOCKER_HOST") and context != "default":
        try:
            result = subprocess.run(
                (
                    "docker", "context", "inspect", context,
                    "--format", "{{json .Endpoints.docker.Host}}",
                ),
                env=env,
                capture_output=True,
                text=True,
                check=False,
                timeout=30,
            )
            if result.returncode:
                raise ValueError("context inspect failed")
            endpoint = json.loads(result.stdout)
            if not isinstance(endpoint, str) or any(char.isspace() for char in endpoint):
                raise ValueError("invalid Docker endpoint")
            address = urlsplit(endpoint)
            if address.scheme in {"unix", "npipe"}:
                valid = address.path.startswith("/")
            else:
                valid = (
                    address.scheme in {"ssh", "tcp"}
                    and bool(address.hostname)
                    and (address.port is None or address.port > 0)
                )
            if not valid:
                raise ValueError("invalid Docker endpoint")
        except (OSError, ValueError, subprocess.SubprocessError):
            raise fe.ConfigError(
                f"Docker context {context!r} endpoint could not be resolved"
            ) from None
        env["DOCKER_HOST"] = endpoint
    env["DOCKER_CONTEXT"] = "default"
    return env


def docker_engine_is_local(docker_host: str | None) -> bool:
    """A unix socket or an unset host is this machine. ssh and tcp are not."""

    if not docker_host:
        return True
    return docker_host.startswith("unix://")


def in_process_callback_host(
    *, docker_host: str | None, stub_host: str | None, gateway: str
) -> str:
    """Address kind pods use to reach servers running in this process.

    On a local engine that address is the kind-network gateway. On a remote
    engine the gateway is an address on the engine host, so the servers bind
    CURIE_LOCAL_STUB_HOST instead and the chart egress rules name that IP.
    """

    if docker_engine_is_local(docker_host):
        return gateway
    if not stub_host:
        raise ScriptedScenarioError(
            "a remote Docker engine requires CURIE_LOCAL_STUB_HOST so kind pods "
            "can reach the in-process fixture servers"
        )
    try:
        address = ipaddress.ip_address(stub_host)
    except ValueError:
        raise ScriptedScenarioError(
            "CURIE_LOCAL_STUB_HOST must be an IP address"
        ) from None
    if address.version != 4:
        raise ScriptedScenarioError("CURIE_LOCAL_STUB_HOST must be an IPv4 address")
    return str(address)


def registry_port_candidates() -> list[int]:
    """Ports below the kernel ephemeral range, in a random order."""

    return random.sample(range(20000, 32000), 50)


def client_loopback_port_is_free(port: int) -> bool:
    """The CLI and the port forwarder reach the registry through this machine."""

    with socket.socket() as sock:
        try:
            sock.bind(("127.0.0.1", port))
        except OSError:
            return False
    return True


def registry_bind_rejected(detail: str) -> bool:
    text = detail.casefold()
    return "address already in use" in text or "port is already allocated" in text


class ScriptedRun:
    """One private cluster, registry, fixture server and model endpoint."""

    tracker_poll_seconds = TRACKER_POLL_SECONDS
    # The one-ticket scenario needs the install ``execute`` provisions: one
    # factory agent on the fixture repository. A subclass that provisions its own
    # agents and drives its own scenario on the shared install turns it off.
    runs_one_ticket = True
    # The channel gateway and the Slack recorder run on the publication install,
    # so its factory progress card is observed end to end. A subclass that drives
    # its own scenario on the shared install turns it off and runs no gateway.
    SLACK_PROGRESS = True

    def __init__(self, args: argparse.Namespace) -> None:
        self.args = args
        self.run_id = uuid.uuid4().hex[:8]
        self.image_refs = (
            IMAGES + ((GATEWAY_IMAGE,) if self.gateway_enabled() else ())
            if args.scenario != "facts"
            else tuple(
                f"curie-{component}:facts-{self.run_id}" for component in ("api", "worker", "ui")
            )
        )
        self.owned_build_tag: str | None = None
        self.runner_source = "curie-runner:latest"
        if args.build_images and args.scenario != "facts":
            prefix = "publication" if args.scenario == "publication" else "scripted"
            self.owned_build_tag = f"{prefix}-{self.run_id}"
            self.runner_source = f"curie-runner:{self.owned_build_tag}"
            self.image_refs = tuple(
                f"{image.rsplit(':', 1)[0]}:{self.owned_build_tag}" for image in self.image_refs
            )
        self.created_images: list[str] = []
        self.facts_runner_images: dict[str, str] = {}
        self.cluster = f"curie-factory-scripted-{self.run_id}"
        self.context = f"kind-{self.cluster}"
        self.registry = f"{self.cluster}-registry"
        self.namespace = "curie"
        self.release = "curie"
        self.evidence_path = REPO_ROOT / f"target/factory-e2e/scripted-{self.run_id}.json"
        self.evidence: dict[str, Any] = {
            "result": "failed",
            "run_id": self.run_id,
            "cluster": self.cluster,
            "registry": self.registry,
            "preflight_outcome": None,
            "changed_paths": [],
            "pull_request": None,
            "final_comment": None,
            "unexpected_model_requests": [],
            "unsupported_stub_requests": [],
        }
        self.workdir: Path | None = None
        # When the final issue comment was seen: the Slack progress bound starts here.
        self.final_comment_at: float | None = None
        self.stub: Any = None
        self.model: Any = None
        # Per-agent model lanes and the Slack recorder, which the channel
        # gateway posts the factory progress card to.
        self.router: scripted_lanes.LaneRouter | None = None
        self.slack: scripted_lanes.SlackRecorder | None = None
        # The one-ticket scenario runs on every replayed install.
        self.one_ticket: one_ticket_run.OneTicket | None = None
        # The jira-one-ticket scenario: its stub process and the scenario.
        # A signal stopped the run: end-of-run diagnostics re-raise, never absorb.
        self.interrupted = False
        self.jira_stub: jira_one_ticket_run.JiraStubProcess | None = None
        self.jira: jira_one_ticket_run.JiraOneTicket | None = None
        self.forward: subprocess.Popen[str] | None = None
        self.cluster_attempted = False
        self.registry_attempted = False
        self.registry_ref: str | None = None
        self.install_started: float | None = None
        self.deadline: float | None = None
        self.secrets = [os.environ.get("CURIE_FACTORY_RECORD_KEY"), SCRIPTED_SLACK_BOT_TOKEN]
        self.env = dict(os.environ)
        # Only the in-process recording proxy receives the upstream credential.
        self.env.pop("CURIE_FACTORY_RECORD_KEY", None)
        self.env["BUILDX_BUILDER"] = "default"
        self.env = docker_command_environment(self.env)
        self.curie = os.environ.get("CURIE_BIN", "curie")
        self.record_start_remaining: float | None = None
        self.record_budget_start: float | None = None
        self.record_ledger: Path | None = None
        self.record_namespace = os.environ.get("FACTORY_RUN_ID", self.run_id)
        self.record_error: str | None = None
        self.admission_lock = threading.Lock()
        # Serializes this run's admission plus upstream forward; the ledger
        # file lock extends that to every run sharing the ledger.
        self.forward_lock = threading.Lock()
        # Set when teardown begins; a request still waiting on either lock is
        # then refused, since cleanup would never measure the credit it spends.
        self.recording_closed = False

    def gateway_enabled(self) -> bool:
        """The channel gateway and the Slack recorder run on the publication install only."""

        return (
            self.SLACK_PROGRESS
            and self.args.scenario == "publication"
            and not self.args.record
        )

    def jira_enabled(self) -> bool:
        return bool(self.args.scenario == JIRA_SCENARIO)

    def check_disk(self, stage: str, *, required_bytes: int = 30 * 1024**3) -> None:
        free = shutil.disk_usage("/").free
        print(
            f"factory-e2e [{self.run_id}]: {stage} disk_free_bytes={free} "
            f"disk_required_bytes={required_bytes}", file=sys.stderr, flush=True,
        )
        if free < required_bytes:
            raise fe.ConfigError(
                f"{stage} requires at least {required_bytes} bytes free disk; found {free}"
            )

    def command(self, *argv: str, timeout: float = 900) -> str:
        # Print only the executable and operation. Remaining arguments can
        # contain private paths or credential inputs, so never render them.
        operation = " ".join((Path(argv[0]).name, argv[1]))
        started = time.monotonic()
        print(f"factory-e2e [{self.run_id}]: starting {operation}", file=sys.stderr, flush=True)
        if self.deadline is not None:
            timeout = min(timeout, max(0.1, self.deadline - time.monotonic()))
        try:
            result = subprocess.run(
                argv,
                cwd=REPO_ROOT,
                env=self.env,
                capture_output=True,
                text=True,
                check=False,
                timeout=timeout,
            )
        except subprocess.TimeoutExpired as exc:
            print(
                f"factory-e2e [{self.run_id}]: timed out {operation} "
                f"after {time.monotonic() - started:.1f}s",
                file=sys.stderr,
                flush=True,
            )
            self._print_kind_progress(operation, exc.stderr)
            if self._is_helm_install(argv):
                raw = exc.stderr or exc.stdout or ""
                if isinstance(raw, bytes):
                    raw = raw.decode("utf-8", errors="replace")
                self.capture_install_failure_evidence(argv, raw, "timeout")
            else:
                self._print_timeout_output(operation, exc)
            raise
        print(
            f"factory-e2e [{self.run_id}]: finished {operation} "
            f"in {time.monotonic() - started:.1f}s (exit {result.returncode})",
            file=sys.stderr,
            flush=True,
        )
        if result.returncode:
            self._print_kind_progress(operation, result.stderr)
            raw = result.stderr or result.stdout or ""
            if self._is_helm_install(argv):
                self.capture_install_failure_evidence(argv, raw, result.returncode)
                # Redact the whole output before bounding it, so a secret whose
                # prefix falls just outside the kept tail is still recognised.
                # Without the redactor the output is withheld: the agent-text
                # rules alone miss credentials in URLs and key bodies.
                try:
                    tail: str | None = self._scrub_evidence_text(raw)[-2000:]
                except _RedactionUnavailable:
                    tail = f"exit {result.returncode} (output withheld: redactor unavailable)"
            else:
                tail, _ = fe.redact_agent_text(raw[-2000:], self.secrets)
            raise ScriptedScenarioError(f"{argv[0]} {argv[1]} failed: {tail}")
        return result.stdout

    def _print_kind_progress(self, operation: str, stderr: str | bytes | None) -> None:
        """Print the kind create phases reached before a failure or timeout.

        Callers may keep command output private, and a timeout otherwise
        discards it, so the job log could not say which phase stalled.
        """

        if operation != "kind create":
            return
        for line in kind_progress_lines(stderr):
            shown, _ = fe.redact_agent_text(line, self.secrets)
            print(
                f"factory-e2e [{self.run_id}]: kind create progress: {shown}",
                file=sys.stderr,
                flush=True,
            )

    def _print_timeout_output(
        self, operation: str, exc: subprocess.TimeoutExpired
    ) -> None:
        """Print the captured tail of a timed-out command before it is lost.

        A build that runs past its bound otherwise leaves only the bound in
        the log, never the step it was still on. kind create keeps its own
        progress lines above, so it is not printed twice.
        """

        if operation == "kind create":
            return
        raw = exc.stderr or exc.stdout or ""
        if isinstance(raw, bytes):
            raw = raw.decode("utf-8", errors="replace")
        if not raw.strip():
            return
        redacted, _ = fe.redact_agent_text(raw, self.secrets)
        if not redacted or not redacted.strip():
            return
        print(
            f"factory-e2e [{self.run_id}]: {operation} output before timeout:\n"
            f"{redacted[-2000:]}",
            file=sys.stderr,
            flush=True,
        )

    def _is_helm_install(self, argv: tuple[str, ...]) -> bool:
        return Path(argv[0]).name == "helm" and "install" in argv[1:]

    def _install_identity(self, argv: tuple[str, ...]) -> tuple[str, str, str]:
        context = self.context
        namespace = self.namespace
        release = "curie"
        positionals: list[str] = []
        saw_install = False
        index = 0
        while index < len(argv):
            token = argv[index]
            if token in {"--kube-context", "--namespace", "-n", "--kubeconfig"}:
                value = argv[index + 1] if index + 1 < len(argv) else ""
                if token == "--kube-context" and value:
                    context = value
                elif token in {"--namespace", "-n"} and value:
                    namespace = value
                index += 2
                continue
            if token.startswith("--kube-context="):
                context = token.split("=", 1)[1]
            elif token.startswith("--namespace="):
                namespace = token.split("=", 1)[1]
            elif token == "install":
                saw_install = True
            elif saw_install and not token.startswith("-"):
                positionals.append(token)
            index += 1
        if positionals:
            release = positionals[0]
        return context, namespace, release

    def _scrub_evidence_text(self, value: str) -> str:
        """Redact one evidence string in full, then bound it.

        A private key cut off by a bounded read (kubectl logs --limit-bytes)
        has no END line, so it is removed to the end of the text first. One
        whose start was dropped (kubectl logs --tail) has no BEGIN line, so the
        text before its END line is removed after the redactor runs.
        Without the telemetry redactor no evidence is written at all: the
        digest is a public artifact, and the agent-text rules alone do not
        cover tokens, URLs with credentials or key bodies.
        """

        value = _TRUNCATED_PRIVATE_KEY.sub("[REDACTED:pem_private_key]", value)
        try:
            redacted = _redact_text(value)
        except (ImportError, OSError, AttributeError, SyntaxError) as exc:
            raise _RedactionUnavailable from exc
        redacted = _HEADLESS_PRIVATE_KEY.sub("[REDACTED:pem_private_key]", redacted)
        return _bounded_text(fe.redact_agent_text(redacted, self.secrets)[0] or "")

    def _scrub_evidence(self, value: Any) -> Any:
        if isinstance(value, str):
            return self._scrub_evidence_text(value)
        if isinstance(value, list):
            return [self._scrub_evidence(item) for item in value]
        if isinstance(value, dict):
            return {str(key): self._scrub_evidence(item) for key, item in value.items()}
        if isinstance(value, (int, float, bool)) or value is None:
            return value
        return self._scrub_evidence(str(value))

    def _diagnostic_text(self, argv: tuple[str, ...], deadline: float) -> tuple[int | str, str]:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            return "budget", ""
        try:
            result = subprocess.run(
                argv,
                cwd=REPO_ROOT,
                env=self.env,
                capture_output=True,
                text=True,
                # A bounded read (kubectl logs --limit-bytes) can stop inside a
                # multi-byte character; one bad byte must not drop the digest.
                errors="replace",
                check=False,
                timeout=min(10, remaining),
            )
        except subprocess.TimeoutExpired:
            return "timeout", ""
        except OSError as exc:
            return type(exc).__name__, ""
        output = result.stdout if result.returncode == 0 else (result.stderr or result.stdout or "")
        return result.returncode, output

    def _unavailable(self, code: int | str) -> dict[str, str]:
        if isinstance(code, int):
            return {"unavailable": f"exit {code}"}
        return {"unavailable": str(code)}

    def capture_install_failure_evidence(
        self, argv: tuple[str, ...], output: str, exit_code: int | str
    ) -> None:
        """Write what a failed ``helm install`` was waiting on, with secrets removed."""

        try:
            self._write_install_failure_evidence(argv, output, exit_code)
        except Exception:  # noqa: BLE001 - evidence must not replace the install error
            print(
                f"factory-e2e [{self.run_id}]: install failure evidence was not written",
                file=sys.stderr,
                flush=True,
            )

    def _write_install_failure_evidence(
        self, argv: tuple[str, ...], output: str, exit_code: int | str
    ) -> None:
        context, namespace, release = self._install_identity(argv)
        deadline = time.monotonic() + _INSTALL_DIAGNOSTIC_BUDGET_SECONDS
        status_code, status_raw = self._diagnostic_text(
            ("helm", "--kube-context", context, "status", release, "-n", namespace, "-o", "json"),
            deadline,
        )
        history_code, history_raw = self._diagnostic_text(
            ("helm", "--kube-context", context, "history", release, "-n", namespace, "-o", "json"),
            deadline,
        )
        jobs_code, jobs_raw = self._diagnostic_text(
            ("kubectl", "--context", context, "-n", namespace, "get", "jobs", "-o", "json"),
            deadline,
        )
        pods_code, pods_raw = self._diagnostic_text(
            ("kubectl", "--context", context, "-n", namespace, "get", "pods", "-o", "json"),
            deadline,
        )
        events_code, events_raw = self._diagnostic_text(
            ("kubectl", "--context", context, "-n", namespace, "get", "events", "-o", "json"),
            deadline,
        )
        nodes_code, nodes_raw = self._diagnostic_text(
            ("kubectl", "--context", context, "get", "nodes", "-o", "json"),
            deadline,
        )
        jobs = _object_list(_json_object(jobs_raw)) if jobs_code == 0 else []
        pods = _object_list(_json_object(pods_raw)) if pods_code == 0 else []
        events = _object_list(_json_object(events_raw)) if events_code == 0 else []
        hook_jobs = []
        for job in jobs:
            if not _hook_needs_evidence(job):
                continue
            metadata = job.get("metadata") if isinstance(job.get("metadata"), dict) else {}
            annotations = (
                metadata.get("annotations") if isinstance(metadata.get("annotations"), dict) else {}
            )
            status = job.get("status") if isinstance(job.get("status"), dict) else {}
            name = str(metadata.get("name") or "")
            owned = [pod for pod in pods if name and _pod_owned_by(pod, name)][:4]
            hook_pods = []
            for pod in owned:
                pod_meta = pod.get("metadata") if isinstance(pod.get("metadata"), dict) else {}
                pod_name = str(pod_meta.get("name") or "")
                pod_status = pod.get("status") if isinstance(pod.get("status"), dict) else {}
                logs = ""
                if pod_name:
                    log_code, log_raw = self._diagnostic_text(
                        (
                            "kubectl",
                            "--context",
                            context,
                            "-n",
                            namespace,
                            "logs",
                            pod_name,
                            "--all-containers=true",
                            "--tail=80",
                            "--limit-bytes=4096",
                        ),
                        deadline,
                    )
                    logs = log_raw if log_code == 0 else ""
                pod_events = _event_rows(events, "Pod", pod_name) if pod_name else []
                hook_pods.append(
                    {
                        "name": pod_name,
                        "phase": pod_status.get("phase"),
                        "waiting": _waiting_rows(pod_status),
                        "logs": logs,
                        "events": pod_events[:20],
                    }
                )
            hook_jobs.append(
                {
                    "name": name,
                    "hook": annotations.get("helm.sh/hook"),
                    "delete_policy": annotations.get("helm.sh/hook-delete-policy"),
                    "succeeded": status.get("succeeded"),
                    "failed": status.get("failed"),
                    "active": status.get("active"),
                    "conditions": _condition_rows(status.get("conditions")),
                    # A Job that cannot create its pod (FailedCreate) reports
                    # that only on events about the Job itself.
                    "events": _event_rows(events, "Job", name)[:20] if name else [],
                    "pods": hook_pods,
                }
            )
        pod_rows = []
        for pod in pods[:40]:
            metadata = pod.get("metadata") if isinstance(pod.get("metadata"), dict) else {}
            status = pod.get("status") if isinstance(pod.get("status"), dict) else {}
            pod_rows.append(
                {
                    "name": metadata.get("name"),
                    "phase": status.get("phase"),
                    "waiting": _waiting_rows(status),
                }
            )
        node_rows = []
        if nodes_code == 0:
            for node in _object_list(_json_object(nodes_raw))[:8]:
                metadata = node.get("metadata") if isinstance(node.get("metadata"), dict) else {}
                status = node.get("status") if isinstance(node.get("status"), dict) else {}
                node_rows.append(
                    {
                        "name": metadata.get("name"),
                        "conditions": _condition_rows(status.get("conditions")),
                    }
                )
        document: dict[str, Any] = {
            "operation": "helm install",
            "release": release,
            "namespace": namespace,
            "context": context,
            "install_exit": exit_code,
            "install_output": output,
            "helm_status": (
                self._helm_status_evidence(status_raw)
                if status_code == 0
                else self._unavailable(status_code)
            ),
            "helm_history": (
                self._helm_history_evidence(history_raw)
                if history_code == 0
                else [self._unavailable(history_code)]
            ),
            "hook_jobs": hook_jobs,
            "pods": pod_rows,
            "nodes": node_rows,
        }
        if jobs_code != 0:
            document["jobs_unavailable"] = self._unavailable(jobs_code)["unavailable"]
        if pods_code != 0:
            document["pods_unavailable"] = self._unavailable(pods_code)["unavailable"]
        if events_code != 0:
            document["events_unavailable"] = self._unavailable(events_code)["unavailable"]
        if nodes_code != 0:
            document["nodes_unavailable"] = self._unavailable(nodes_code)["unavailable"]
        document = self._scrub_evidence(document)
        self._store_install_failure(document)
        document = _public_install_digest(document)
        self.evidence["install_failure"] = document
        relative = f"target/factory-e2e/admitted-install-failure-{self.run_id}.json"
        path = REPO_ROOT / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        payload = json.dumps(document, sort_keys=True) + "\n"
        descriptor = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
        with os.fdopen(descriptor, "w") as stream:
            stream.write(payload)
        path.chmod(0o600)
        print(
            f"factory-e2e [{self.run_id}]: install failure evidence {relative}",
            file=sys.stderr,
            flush=True,
        )

    def _helm_status_evidence(self, raw: str) -> dict[str, Any]:
        document = _json_object(raw)
        if not isinstance(document, dict):
            return {"unavailable": "unparsed"}
        info = document.get("info") if isinstance(document.get("info"), dict) else {}
        # ``config`` and ``manifest`` are the rendered values and templates.
        # Both can carry the release's credentials, so they stay out of the digest.
        return {
            "name": document.get("name"),
            "namespace": document.get("namespace"),
            "version": document.get("version"),
            "status": info.get("status"),
            "description": info.get("description"),
        }

    def _helm_history_evidence(self, raw: str) -> list[dict[str, Any]]:
        document = _json_object(raw)
        if not isinstance(document, list):
            return [{"unavailable": "unparsed"}]
        rows = []
        for item in document:
            if not isinstance(item, dict):
                continue
            rows.append(
                {
                    "revision": item.get("revision"),
                    "status": item.get("status"),
                    "description": item.get("description"),
                    "chart": item.get("chart"),
                }
            )
        return rows

    def _store_install_failure(self, document: dict[str, Any]) -> None:
        path = getattr(self, "diagnostic_path", None)
        if not isinstance(path, Path):
            return
        try:
            descriptor = os.open(path, os.O_WRONLY | os.O_CREAT, 0o600)
            os.close(descriptor)
            path.chmod(0o600)
            with sqlite3.connect(path) as database:
                database.execute(
                    "CREATE TABLE IF NOT EXISTS install_failures ("
                    "id INTEGER PRIMARY KEY, operation TEXT NOT NULL, "
                    "evidence TEXT NOT NULL, recorded_at REAL NOT NULL)"
                )
                database.execute(
                    "INSERT INTO install_failures (operation, evidence, recorded_at) "
                    "VALUES (?, ?, ?)",
                    ("helm install", json.dumps(document), time.time()),
                )
        except (OSError, sqlite3.Error):
            return

    def kubectl(self, *argv: str, timeout: float = 300) -> str:
        return self.command("kubectl", "--context", self.context, *argv, timeout=timeout)

    def provider_remaining(self) -> float:
        """Read the provider's remaining limit without retaining key material."""

        key = os.environ["CURIE_FACTORY_RECORD_KEY"]
        request = Request(fe.OPENROUTER_KEY_URL, headers={"Authorization": f"Bearer {key}"})
        try:
            with urlopen(request, timeout=30) as response:
                data = json.load(response)["data"]
            remaining = float(data["limit_remaining"])
            if not math.isfinite(remaining) or remaining < 0:
                raise ValueError("invalid remaining limit")
            return remaining
        except (OSError, ValueError, KeyError, TypeError):
            raise fe.ConfigError("provider credit could not be verified") from None

    def prepare_recording(self) -> None:
        """Share the credit budget across worktrees and scope attempts to a run."""

        remaining = self.provider_remaining()
        self.record_start_remaining = remaining
        self.evidence.update(
            recording_run_id=self.record_namespace,
            recording_start_remaining_usd=remaining,
            recording_model_calls=0,
        )
        common_dir = self.command(
            "git", "rev-parse", "--path-format=absolute", "--git-common-dir", timeout=30
        ).strip()
        repository = hashlib.sha256(str(Path(common_dir).resolve()).encode()).hexdigest()
        state = Path(os.environ.get("XDG_STATE_HOME", str(Path.home() / ".local/state")))
        ledger = state / "curie-factory-scripted" / repository / "recording.sqlite3"
        ledger.parent.mkdir(parents=True, exist_ok=True)
        try:
            baseline = float(os.environ.get("CURIE_FACTORY_RECORD_BASELINE_REMAINING", remaining))
        except ValueError:
            raise fe.ConfigError("recording baseline must be a USD amount") from None
        if not math.isfinite(baseline) or baseline < RECORD_BUDGET_USD:
            raise fe.ConfigError("provider credit requires at least 20 USD at budget start")
        with sqlite3.connect(ledger) as database:
            database.execute(
                "CREATE TABLE IF NOT EXISTS budget ("
                "id INTEGER PRIMARY KEY CHECK (id=1), start_remaining REAL NOT NULL)"
            )
            database.execute(
                "CREATE TABLE IF NOT EXISTS attempts ("
                "id TEXT PRIMARY KEY, run_id TEXT NOT NULL, start_remaining REAL NOT NULL, "
                "end_remaining REAL, model_calls INTEGER NOT NULL DEFAULT 0)"
            )
            database.execute("BEGIN IMMEDIATE")
            database.execute("INSERT OR IGNORE INTO budget VALUES (1, ?)", (baseline,))
            self.record_budget_start = database.execute(
                "SELECT start_remaining FROM budget WHERE id=1"
            ).fetchone()[0]
            self.evidence["recording_budget_start_remaining_usd"] = self.record_budget_start
            self.assert_record_budget(remaining)
            count = database.execute(
                "SELECT count(*) FROM attempts WHERE run_id=? AND model_calls > 0",
                (self.record_namespace,),
            ).fetchone()[0]
            if count >= RECORD_ATTEMPTS:
                raise fe.ConfigError("recording is limited to 3 model-reaching attempts per run")
            database.execute(
                "INSERT INTO attempts (id, run_id, start_remaining) VALUES (?, ?, ?)",
                (self.run_id, self.record_namespace, remaining),
            )
        self.record_ledger = ledger

    def assert_record_budget(self, remaining: float, reserve: float = 0.0) -> None:
        assert self.record_budget_start is not None
        spent = self.record_budget_start - remaining
        if spent >= RECORD_BUDGET_USD or (reserve and spent + reserve > RECORD_BUDGET_USD):
            raise fe.ConfigError("recording reached its total 20 USD provider budget")

    def record_model_call(self) -> None:
        """Charge one attempt at its first forwarded model request."""

        assert self.record_ledger is not None
        with self.admission_lock:
            self.admit_model_call()

    def admit_model_call(self) -> None:
        self.assert_record_budget(self.provider_remaining(), RECORD_REQUEST_RESERVE_USD)
        with sqlite3.connect(cast(Path, self.record_ledger)) as database:
            database.execute("BEGIN IMMEDIATE")
            calls = database.execute(
                "SELECT model_calls FROM attempts WHERE id=?", (self.run_id,)
            ).fetchone()[0]
            count = database.execute(
                "SELECT count(*) FROM attempts WHERE run_id=? AND model_calls > 0",
                (self.record_namespace,),
            ).fetchone()[0]
            if calls == 0 and count >= RECORD_ATTEMPTS:
                raise fe.ConfigError("recording is limited to 3 model-reaching attempts per run")
            database.execute(
                "UPDATE attempts SET model_calls=model_calls + 1 WHERE id=?", (self.run_id,)
            )
        self.evidence["recording_model_calls"] = calls + 1
        if calls == 0:
            self.evidence["recording_attempt"] = count + 1

    def count_recording_requests(self, model_module: Any) -> None:
        """Check limits before the proxy forwards a valid Messages request."""

        forward = self.model._record

        def record_request(handler: Any, path: str, body: bytes) -> None:
            assert self.record_ledger is not None
            # Each admission must see the credit left after the previous call
            # completed in any run sharing the ledger, so hold an exclusive
            # file lock across admission and the upstream forward. Opening it
            # per request makes two runs in one process conflict as well.
            lock_path = self.record_ledger.with_name("recording.lock")
            with open(lock_path, "a") as lock_file:
                # Poll both locks so a request queued behind another run is
                # refused once teardown begins instead of stalling it.
                while True:
                    if self.recording_closed:
                        self.model._reject(handler, "POST", path, body)
                        return
                    if self.forward_lock.acquire(blocking=False):
                        try:
                            fcntl.flock(lock_file, fcntl.LOCK_EX | fcntl.LOCK_NB)
                        except BlockingIOError:
                            self.forward_lock.release()
                        else:
                            if not self.recording_closed:
                                break
                            fcntl.flock(lock_file, fcntl.LOCK_UN)
                            self.forward_lock.release()
                            continue
                    time.sleep(0.1)
                try:
                    if model_module.request_key(model_module._safe_json(body)) is not None:
                        try:
                            self.record_model_call()
                        except fe.ConfigError as exc:
                            self.record_error = str(exc)
                            self.model._reject(handler, "POST", path, body)
                            return
                    forward(handler, path, body)
                finally:
                    fcntl.flock(lock_file, fcntl.LOCK_UN)
                    self.forward_lock.release()

        self.model._record = record_request

    def begin_model_teardown(self) -> None:
        """Refuse every recording request not yet forwarded upstream."""

        self.recording_closed = True

    def prerequisites(self) -> None:
        for binary in ("docker", "kind", "helm", "kubectl", "openssl", "git"):
            if shutil.which(binary) is None:
                raise fe.ConfigError(f"missing required executable: {Path(binary).name}")
        if self.args.build_images:
            self.check_disk("building scripted factory")
        if "v0.24.0" not in self.command("kind", "version", timeout=30):
            raise fe.ConfigError("scripted factory requires kind v0.24.0")
        self.command("docker", "info", timeout=30)
        self.command("helm", "version", timeout=30)
        if self.args.record:
            self.prepare_recording()
        if self.args.build_images:
            components = ["api", "worker", "ui"]
            if self.gateway_enabled():
                components.append(GATEWAY_COMPONENT)
            for component in components:
                self.check_disk(f"building {component}")
                tag = self.owned_build_tag or "local"
                if self.args.scenario == "facts":
                    tag = f"facts-{self.run_id}"
                image = f"curie-{component}:{tag}"
                self.command(
                    "docker",
                    "build",
                    "-f",
                    f"apps/{component}/Dockerfile",
                    "-t",
                    image,
                    ".",
                    timeout=1800,
                )
                if self.args.scenario == "facts":
                    self.created_images.append(image)
                self.check_disk(f"built {component}")
            if self.args.scenario != "facts":
                self.check_disk("building runner")
                self.command(self.curie, "build", "--tag", self.runner_source, timeout=1800)
                self.check_disk("built runner")
        for image in self.image_refs:
            try:
                self.command("docker", "image", "inspect", image, timeout=30)
            except ScriptedScenarioError:
                raise fe.ConfigError(
                    f"local image {image} is missing; pass --build-images to build it"
                ) from None
        self.check_disk(
            "scripted factory",
            required_bytes=kind_images.import_budget(self.command, self.image_refs),
        )

    def execute(self) -> None:
        self.prerequisites()
        self.workdir = Path(tempfile.mkdtemp(prefix=f"curie-factory-scripted-{self.run_id}-"))
        self.env["KUBECONFIG"] = str(self.workdir / "kubeconfig")
        self.env["CURIE_CONFIG_DIR"] = str(self.workdir / "curie-config")
        # Docker can reassign an ephemeral published port when the registry
        # later joins the kind network, which strands the mirror key and the
        # push address. An explicit port below the ephemeral range stays put.
        # The publish address stays the engine loopback: the daemon pushes to
        # it, and containerd pulls through the mirror of that same name. The
        # port also has to be free here so imagetools and the port forwarder
        # can open localhost:<port> when the engine is another machine.
        registry_port, registry_ref = self.start_registry()
        config = self.workdir / "kind.yaml"
        # The node's containerd does not read the host daemon's mirrors, so the
        # chart's Docker Hub images (busybox for the AVX preflight hook, among
        # others) need the same pull-through cache every CI kind cluster uses,
        # or they hit Docker Hub's shared-IP rate limit.
        config.write_text(
            "kind: Cluster\napiVersion: kind.x-k8s.io/v1alpha4\n"
            "containerdConfigPatches:\n  - |\n"
            f'    [plugins."io.containerd.grpc.v1.cri".registry.mirrors."{registry_ref}"]\n'
            f'      endpoint = ["http://{self.registry}:5000"]\n'
            + textwrap.indent(DOCKER_HUB_MIRROR_PATCH, "    ")
        )
        self.cluster_attempted = True
        self.command(
            "kind",
            "create",
            "cluster",
            "--name",
            self.cluster,
            "--image",
            "kindest/node:v1.31.0",
            "--config",
            str(config),
            "--kubeconfig",
            self.env["KUBECONFIG"],
            "--wait",
            "120s",
            timeout=300,
        )
        network_name = self.env.get("KIND_EXPERIMENTAL_DOCKER_NETWORK", "kind")
        self.command("docker", "network", "connect", network_name, self.registry)
        node = json.loads(self.command("docker", "inspect", f"{self.cluster}-control-plane"))[0]
        gateway = node["NetworkSettings"]["Networks"][network_name].get("Gateway", "")
        if not gateway or ipaddress.ip_address(gateway).version != 4:
            network = json.loads(self.command("docker", "network", "inspect", network_name))[0]
            gateway = next(
                item["Gateway"]
                for item in network["IPAM"]["Config"]
                if item.get("Gateway") and ipaddress.ip_address(item["Gateway"]).version == 4
            )
        callback = in_process_callback_host(
            docker_host=self.env.get("DOCKER_HOST"),
            stub_host=self.env.get("CURIE_LOCAL_STUB_HOST"),
            gateway=gateway,
        )
        required = kind_images.import_budget(self.command, self.image_refs)
        self.check_disk("loading candidate images", required_bytes=required)
        kind_images.load_images(self.command, self.cluster, self.image_refs)
        self.check_disk("loaded candidate images", required_bytes=kind_images.RUNTIME_RESERVE_BYTES)
        # curie build resolves the runner base with buildx imagetools, which
        # reads a registry and never the local daemon, so the base goes to the
        # run's own registry before the chart names it.
        runner_image = f"{registry_ref}/curie-runner"
        if self.args.scenario != "facts":
            self.command("docker", "tag", self.runner_source, f"{runner_image}:latest")
            self.command("docker", "push", f"{runner_image}:latest", timeout=900)
        else:
            self.build_facts_runner_images(registry_ref)
        github = _module("factory_github_stub", REPO_ROOT / "tools/github-stub/github_stub.py")
        model = _module("factory_model_script", REPO_ROOT / "tools/model-script/model_script.py")
        recording = json.loads(
            (REPO_ROOT / "tools/github-stub/recordings/curie-pr-3400.json").read_text()
        )
        self.stub = github.GithubStub(
            self.workdir / "github",
            recording,
            host=callback,
            seed_tree=self.fixture_tree(),
            issue_file=ISSUE,
        )
        self.stub.start()
        if self.jira_enabled():
            # The Jira stub's certificate is signed by the GitHub stub's run CA,
            # which the install already trusts through its CA config map.
            self.jira_stub = jira_one_ticket_run.JiraStubProcess(
                self.workdir / "jira",
                callback,
                self.stub.ca_file,
                self.stub.root / "ca.key",
            )
            self.jira_stub.start(self.env)
            self.evidence["jira_stub_port"] = self.jira_stub.port
        # Intake starts polling at install. Keep the human issue unlabelled
        # until the bound agent, bundle and automatic publication policy exist.
        issue = self.stub._get("issue", 3815)
        issue["labels"] = []
        self.stub._put("issue", 3815, issue)
        if self.jira_enabled():
            # One factory agent on one Jira ticket: the one-ticket transcript,
            # keyed on the Jira channel, is the whole script.
            transcript = self.workdir / "one-ticket-jira.json"
            model.dump_transcript(
                transcript,
                jira_one_ticket_run.transcript_for_jira(
                    model.load_transcript(one_ticket_run.TRANSCRIPT)
                ),
            )
            self.model = model.ModelScript(transcript, host=callback)
            self.model.start()
        elif self.args.scenario != "facts":
            self.model = model.ModelScript(
                self.model_transcript(),
                record=self.args.record,
                host=callback,
                **self.model_options(model),
            )
            if self.args.record:
                self.count_recording_requests(model)
            else:
                self.router = self.make_router(model)
                if self.router is not None:
                    self.router.install(self.model, model, fallback=self.router_fallback())
                if self.gateway_enabled():
                    self.slack = scripted_lanes.SlackRecorder(host=callback)
                    self.slack.start()
            self.model.start()
        self.evidence.update(
            stub_port=self.stub.port, model_port=None if self.model is None else self.model.port
        )
        self.kubectl("apply", "-f", str(REPO_ROOT / "charts/curie/crds"))
        self.kubectl("create", "namespace", self.namespace)
        self.kubectl(
            "-n",
            self.namespace,
            "create",
            "configmap",
            "github-stub-ca",
            f"--from-file=ca.pem={self.stub.ca_file}",
        )
        app_key = self.workdir / "app.pem"
        self.command("openssl", "genrsa", "-out", str(app_key), "2048")
        app_key.chmod(0o600)
        self.kubectl(
            "-n",
            self.namespace,
            "create",
            "secret",
            "generic",
            "factory-app",
            f"--from-file=privateKey={app_key}",
        )
        self.before_install(registry_ref)
        values = scripted_values(
            model_base_url=self.stub.base_url if self.model is None else self.model.base_url,
            github_api=self.stub.base_url + "/api/v3",
            clone_base=self.stub.base_url,
            ca_configmap="github-stub-ca",
            runner_image=runner_image,
            slack_api_base_url=None if self.slack is None else self.slack.base_url,
            image_tag=self.owned_build_tag,
        )
        if self.jira_stub is not None:
            token_file = self.workdir / "jira-token"
            token_file.write_text(one_ticket_jira.BOT_TOKEN)
            token_file.chmod(0o600)
            self.kubectl(
                "-n",
                self.namespace,
                "create",
                "secret",
                "generic",
                JIRA_SECRET_NAME,
                f"--from-file=token={token_file}",
            )
            add_jira_tracker(values, api_url=self.jira_stub.api_url, host=self.jira_stub.netloc)
        if self.args.scenario == "facts":
            for component in ("api", "worker", "ui"):
                values[component]["image"]["tag"] = f"facts-{self.run_id}"
            values["agentSandbox"]["runner"]["prewarm"]["enabled"] = False
            values["agentSandbox"]["runner"].update(
                image=f"{registry_ref}/curie-facts-runner", tag="present", digest="",
                imagePullPolicy="IfNotPresent",
            )
            values["agentSandbox"]["runnerImages"] = self.facts_runner_images
            values["worker"]["replicas"] = 0
        self.extend_install_values(values)
        # Direct Helm installation follows the existing factory preflight.
        # Generate the same sealed credential/caller inputs as cluster up,
        # without exposing their values in argv or build logs.
        key_container = f"{self.cluster}-keys"
        key_code = (
            "import base64,json; from nacl.signing import SigningKey; "
            "from nacl.public import PrivateKey; k=SigningKey.generate(); "
            "print(json.dumps({'signing':base64.b64encode(bytes(k)).decode(),"
            "'verify':base64.b64encode(bytes(k.verify_key)).decode(),"
            "'sealing':base64.b64encode(bytes(PrivateKey.generate())).decode()}))"
        )
        keys = json.loads(
            self.command(
                "docker",
                "run",
                "--rm",
                "--name",
                key_container,
                "--label",
                f"curie.factory-scripted={self.run_id}",
                self.image_refs[1],
                "python",
                "-c",
                key_code,
                timeout=60,
            )
        )
        self.secrets.extend(keys.values())
        values["connectorCaller"] = {"signingKey": keys["signing"], "verifyKey": keys["verify"]}
        values["sealing"] = {"privateKey": keys["sealing"]}
        values_file = self.workdir / "values.json"
        values_file.write_text(json.dumps(values))
        values_file.chmod(0o600)
        self.install_started = time.monotonic()
        self.deadline = self.install_started + BOUND_SECONDS
        self.command(
            "helm",
            "--kube-context",
            self.context,
            "install",
            self.release,
            "charts/curie",
            "-n",
            self.namespace,
            "-f",
            "charts/curie/values-dev.yaml",
            "-f",
            str(values_file),
            "--timeout",
            "15m",
            timeout=1000,
        )
        for component in ("api", "worker", "ui"):
            self.kubectl(
                "-n",
                self.namespace,
                "rollout",
                "status",
                f"deployment/{self.release}-{component}",
                "--timeout=300s",
            )
        if self.args.scenario == "facts":
            self.run_facts(github)
            return
        self.provision_publication_trust()
        # kind enforces NetworkPolicy, and the chart lets publication Jobs
        # reach only TCP 443 on GitHub's ranges. The stub listens on an
        # ephemeral port on the kind gateway, so a Job that pushes after
        # kindnet syncs its pod would hang until the git timeout. Add an
        # allow for the stub beside the chart's policy, never in place of it.
        # The policy lives in the owned cluster and is deleted with it.
        chart_policies = json.loads(
            self.kubectl(
                "get",
                "networkpolicy",
                "-A",
                "-l",
                "app.kubernetes.io/component=publication",
                "-o",
                "json",
            )
        )
        stub_policy = self.workdir / "publication-stub-egress.json"
        stub_policy.write_text(
            json.dumps(publication_stub_egress_policy(chart_policies, self.stub.base_url))
        )
        self.kubectl("apply", "-f", str(stub_policy))
        self.deploy(registry_ref)
        self.before_label(github)
        if self.jira_stub is not None:
            self.run_jira_one_ticket()
            return
        self.run_publication(github)

    def run_publication(self, github: Any) -> None:
        """Bind Slack, label the issue, wait for the pull request, then the rest."""

        self.bind_slack()
        self.label_issue(github)
        self.wait_for_final()
        self.run_scenarios(github)

    def label_issue(self, github: Any) -> None:
        issue = self.stub._get("issue", 3815)
        issue["labels"] = [{"name": "factory"}]
        issue["updated_at"] = github._utc()
        self.stub._put("issue", 3815, issue)
        self.stub._label_event(3815, "factory", "labeled", github.HUMAN)

    def bind_slack(self, *, public: bool = False) -> None:
        """Bind the factory agent to the Slack channel the recorder stands in for."""

        if not self.gateway_enabled():
            return
        if self.slack is None:
            raise ScriptedScenarioError("the Slack recorder did not start")
        self.kubectl(
            "-n", self.namespace, "rollout", "status",
            f"deployment/{self.release}-channel-gateway", "--timeout=300s",
        )
        agent = self.evidence["agent_id"]
        headers = {"X-API-Key": self.env["CURIE_API_KEY"]}
        field = "factory_public_slack_channel" if public else "factory_slack_channel"
        for method, path, body in (
            ("POST", f"/agents/{agent}/channels",
             {"kind": "slack", "address": scenario.SLACK_CHANNEL}),
            ("PATCH", f"/agents/{agent}", {field: scenario.SLACK_CHANNEL}),
        ):
            status, _ = fe.http_json(
                method, self.env["CURIE_API_URL"] + path, headers=headers, body=body
            )
            if status not in {200, 201}:
                raise ScriptedScenarioError(
                    f"{method} {path.split('/')[1]} for the Slack binding returned HTTP {status}"
                )

    def wait_for_slack_progress(self) -> None:
        """After the final issue comment: the progress card holds within 180 seconds."""

        if not self.gateway_enabled():
            return
        if self.slack is None:
            raise ScriptedScenarioError("the Slack recorder did not start")
        pull_request = self.evidence.get("pull_request")
        url = pull_request.get("html_url") if isinstance(pull_request, dict) else None
        if not url:
            raise ScriptedScenarioError("no pull request to find in the Slack ready reply")
        started = self.final_comment_at if self.final_comment_at is not None else time.monotonic()
        deadline = started + SLACK_PROGRESS_SECONDS
        while True:
            try:
                counts = scenario.assert_slack_progress(
                    self.slack.posts(), scenario.SLACK_CHANNEL, url
                )
            except scenario.ScenarioAssertionError as exc:
                if time.monotonic() >= deadline:
                    raise ScriptedScenarioError(f"Slack progress: {exc}") from None
                time.sleep(2)
                continue
            # Judged by when the recorder received the last call, never by when
            # this loop happened to look: a slow observation must not fail a
            # run whose posts were on time, nor pass one whose posts were late.
            last = max(
                (p.received_at for p in self.slack.posts() if p.channel == scenario.SLACK_CHANNEL),
                default=0.0,
            )
            if last > deadline:
                raise ScriptedScenarioError(
                    f"Slack progress settled after {SLACK_PROGRESS_SECONDS} seconds"
                )
            break
        self.evidence["slack_posts"] = counts

    def verify_slack_progress(self) -> None:
        """The progress card still holds at the end of the run: nothing arrived late."""

        if not self.gateway_enabled():
            return
        if self.slack is None:
            raise ScriptedScenarioError("the Slack recorder did not start")
        url = self.evidence["pull_request"]["html_url"]
        try:
            self.evidence["slack_posts"] = scenario.assert_slack_progress(
                self.slack.posts(), scenario.SLACK_CHANNEL, url
            )
        except scenario.ScenarioAssertionError as exc:
            raise ScriptedScenarioError(f"Slack progress at the end of the run: {exc}") from None

    # Hooks a scenario subclass overrides to reuse ``execute``. The defaults keep
    # the publication and facts scenarios exactly as they were.

    def model_options(self, model_module: Any) -> dict[str, Any]:
        """Extra ModelScript keywords; called once the GitHub stub is running."""

        return {}

    def model_transcript(self) -> Path:
        """The file ModelScript serves, or dumps every exchange to when recording."""

        return Path(self.args.transcript)

    def make_router(self, model_module: Any) -> scripted_lanes.LaneRouter | None:
        """The replay's lane router, or None to serve the transcript alone.

        A recording captures the issue-to-pull-request transcript only; the
        one-ticket lane is scripted and needs no provider.
        """

        router = scripted_lanes.LaneRouter({})
        router.add(one_ticket_run.build_lane(model_module))
        return router

    def router_fallback(self) -> bool:
        """Whether a request no lane claims is answered from the run's transcript."""

        return True

    def fixture_tree(self) -> Path:
        return FIXTURE

    def before_install(self, registry_ref: str) -> None:
        """After the namespace and the app Secret exist, before ``helm install``."""

    def extend_install_values(self, values: dict[str, Any]) -> None:
        """Change the chart values in place, after the scenario's own changes."""

        if self.args.scenario == "publication" and self.owned_build_tag:
            components = ["api", "worker", "ui"]
            if self.gateway_enabled():
                components.append(GATEWAY_COMPONENT)
            for component in components:
                values[component]["image"]["tag"] = self.owned_build_tag

    def before_label(self, github: Any) -> None:
        """After ``deploy``, before issue 3815 gets its label."""

    def run_scenarios(self, github: Any) -> None:
        """What runs on the install once the publication scenario has finished."""

        self.observe()
        self.wait_for_slack_progress()
        if self.router is not None and self.runs_one_ticket:
            self.run_one_ticket(github)
        self.verify_slack_progress()

    def one_ticket_required(self) -> bool:
        """Whether this command owes a one-ticket verdict: every replay of an install.

        The facts scenario installs no model and a recording captures one
        transcript, so neither scripts a lane for it.
        """

        return (
            self.runs_one_ticket
            and self.args.scenario not in {"facts", JIRA_SCENARIO}
            and not self.args.record
        )

    def one_ticket_verdict_error(self) -> str | None:
        """Why the command cannot pass: the scenario was skipped, not reached, or did not pass."""

        if self.jira_enabled():
            if self.jira is None:
                return "the jira-one-ticket scenario did not run"
            if self.jira.evidence.get("result") != "passed":
                return "the jira-one-ticket scenario did not pass"
            return None
        if not self.one_ticket_required():
            return None
        if self.one_ticket is None:
            return "the one-ticket scenario did not run"
        if self.one_ticket.evidence.get("result") != "passed":
            return "the one-ticket scenario did not pass"
        return None

    def run_one_ticket(self, github: Any) -> None:
        """The one-ticket scenario, on this install, after the first one passed."""

        assert self.router is not None
        self.one_ticket = one_ticket_run.OneTicket(self, self.router)
        try:
            self.one_ticket.execute(github)
        except (RuntimeError, AssertionError, OSError, ValueError, KeyError) as exc:
            detail, _ = fe.redact_agent_text(str(exc), self.secrets)
            self.one_ticket.evidence["error"] = detail or type(exc).__name__
            raise ScriptedScenarioError(f"one-ticket: {detail or type(exc).__name__}") from None

    def run_jira_one_ticket(self) -> None:
        """The Jira one-ticket scenario, the only scenario on its install."""

        assert self.jira_stub is not None
        self.jira = jira_one_ticket_run.JiraOneTicket(self, self.jira_stub)
        try:
            self.jira.execute()
        except (RuntimeError, AssertionError, OSError, ValueError, KeyError) as exc:
            detail, _ = fe.redact_agent_text(str(exc), self.secrets)
            self.jira.evidence["error"] = detail or type(exc).__name__
            raise ScriptedScenarioError(
                f"jira-one-ticket: {detail or type(exc).__name__}"
            ) from None

    def agent_channel(self) -> dict[str, str]:
        """The factory agent's channel: its Jira binding, or the fixture repository."""

        if self.jira_enabled():
            return {"kind": jira_one_ticket_run.CHANNEL_KIND, "address": JIRA_BINDING}
        return {"kind": "github", "address": FIXTURE_REPOSITORY}

    def publication_namespace(self) -> str:
        namespace = self.kubectl(
            "-n",
            self.namespace,
            "get",
            f"deployment/{self.release}-worker",
            "-o",
            'jsonpath={.spec.template.spec.containers[?(@.name=="worker")].env[?(@.name=="CURIE_PUBLICATION_NAMESPACE")].value}',
            timeout=10,
        ).strip()
        if not namespace:
            raise ScriptedScenarioError("worker publication namespace is absent")
        return namespace

    def facts_api(self, method: str, path: str, body: dict[str, Any] | None = None) -> Any:
        """Drive the installed API with its operator key without printing that key."""
        code = (
            "import json,os,urllib.request; "
            f"body={json.dumps(body)!r}; "
            f"request=urllib.request.Request('http://127.0.0.1:8000'+{path!r}, "
            f"method={method!r}, data=None if body=='null' else body.encode(), "
            "headers={'X-API-Key':os.environ['API_KEY'],'Content-Type':'application/json'}); "
            "print(json.dumps(json.load(urllib.request.urlopen(request,timeout=30))))"
        )
        return json.loads(
            self.kubectl(
                "-n", self.namespace, "exec", f"deployment/{self.release}-api",
                "--", "python", "-c", code
            )
        )

    def run_facts(self, github: Any) -> None:
        """Prove the exchange before starting worker-owned image observations."""
        self.facts_api(
            "POST",
            "/agents",
            {
                "name": "acme-facts",
                "repo_full_name": "acme-corp/acme-bot",
                "channel": {"kind": "github", "address": "acme-corp/acme-bot"},
            },
        )
        body = (
            "<!-- curie-factory-facts-request:v1 -->\n```json\n"
            '{"schema_version":1,"trigger_label":"factory","executables":["uv"],"services":["postgres"]}'
            "\n```"
        )
        writer = self.stub.add_issue_comment(3815, body, author=github.HUMAN)
        self.stub.add_issue_comment(3815, body, author=github.BOT)
        self.stub.add_issue_comment(
            3815, body, author={"id": 6602, "login": "reader", "type": "User"}
        )
        self.wait_facts(str(writer["id"]))
        api = f"deployment/{self.release}-api"
        self.kubectl("-n", self.namespace, "rollout", "restart", api)
        self.kubectl("-n", self.namespace, "rollout", "status", api, "--timeout=300s")
        # A fresh request forces a completed post-restart poll, so this is not
        # an instantaneous count of a pre-restart comment.
        changed = body.replace('["uv"]', '["jq"]')
        newer = self.stub.add_issue_comment(3815, changed, author=github.HUMAN, app={"id": 8001})
        answer = self.wait_facts(str(newer["id"]))
        assert_facts_scenario(answer, str(newer["id"]))
        items = self.facts_api("GET", "/work-items")
        counts = self.sql(
            "SELECT json_build_object('work_items',(SELECT count(*) FROM curie.work_items),"
            "'execution_requests',(SELECT count(*) FROM curie.execution_requests),"
            "'deliveries',(SELECT count(*) FROM curie.factory_facts_requests))"
        )
        claims = json.loads(self.kubectl("get", "sandboxclaims", "-A", "-o", "json"))
        if items["items"] or counts["work_items"] or counts["execution_requests"]:
            raise ScriptedScenarioError("facts scenario created work")
        if counts["deliveries"] != 2 or claims["items"] or self.model is not None:
            raise ScriptedScenarioError("facts scenario crossed its no-execution boundary")
        self.evidence.update(
            scenario="facts",
            answer_count=1,
            api_work_items=0,
            api_execution_requests=0,
            sandbox_claims=0,
            model_requests=[],
            facts=answer,
            github_requests=self.stub.request_log,
        )
        self.run_tool_facts()

    def build_facts_runner_images(self, registry_ref: str) -> None:
        assert self.workdir is not None
        context = self.workdir / "probe-images"
        context.mkdir()
        base = f"{registry_ref}/curie-facts-runner:present"
        removed = f"{registry_ref}/curie-facts-runner:absent"
        dockerfile = context / "Dockerfile"
        dockerfile.write_text(
            "FROM python:3.13.18-slim-bookworm@sha256:"
            "f0fa218d5b06f9b9235024fa061cde2cb141f726de52134471053d2d9b5324a3\n"
            "RUN apt-get update && apt-get install -y --no-install-recommends jq "
            "&& rm -rf /var/lib/apt/lists/* && mkdir -p /etc/curie "
            '&& printf \'%s\\n\' \'{"schema_version":1,"tools":{"jq":true}}\' '
            "> /etc/curie/tool-manifest.json\nUSER 1000:1000\n"
        )
        self.command("docker", "build", "-t", base, str(context), timeout=600)
        self.command("docker", "push", base, timeout=600)
        dockerfile.write_text(f"FROM {base}\nUSER 0\nRUN rm /usr/bin/jq\nUSER 1000:1000\n")
        self.command("docker", "build", "-t", removed, str(context), timeout=600)
        self.command("docker", "push", removed, timeout=600)
        for name, image in (("acme-facts-present", base), ("acme-facts-absent", removed)):
            identities = json.loads(
                self.command(
                    "docker", "image", "inspect", image, "--format", "{{json .RepoDigests}}"
                )
            )
            matches = [
                identity
                for identity in identities
                if identity.startswith(f"{registry_ref}/curie-facts-runner@sha256:")
            ]
            if len(matches) != 1:
                raise ScriptedScenarioError("runner image did not report one immutable identity")
            self.facts_runner_images[name] = matches[0]

    def run_tool_facts(self) -> None:
        from tool_facts_scenario import run_observations

        run_observations(self)

    def wait_facts(self, request_id: str) -> dict[str, Any]:
        assert self.deadline is not None
        while time.monotonic() < self.deadline:
            comments = [
                c
                for c in self.stub._rows("comment")
                if c.get("performed_via_github_app") == {"id": 51}
                and "<!-- curie-factory-facts:v1 " in c["body"]
            ]
            if len(comments) > 1:
                raise ScriptedScenarioError("facts scenario produced duplicate answers")
            if comments and f" request={request_id} " in comments[0]["body"]:
                match = re.search(r"(`{3,})json\n(.*?)\n\1", comments[0]["body"], re.DOTALL)
                if match is None:
                    raise ScriptedScenarioError("facts answer omitted JSON fold")
                return dict(json.loads(match[2]))
            if self.stub.unknown_requests:
                raise ScriptedScenarioError("facts scenario made an unsupported GitHub request")
            time.sleep(1)
        raise ScriptedScenarioError("facts answer timed out")

    def provision_publication_trust(self) -> None:
        # ConfigMap volume references resolve in the Pod's namespace. Helm
        # creates the publication namespace separately from the platform.
        self.kubectl(
            "-n",
            self.publication_namespace(),
            "create",
            "configmap",
            "github-stub-ca",
            f"--from-file=ca.pem={self.stub.ca_file}",
        )

    def start_registry(self) -> tuple[int, str]:
        """Publish the run registry on the engine loopback and name it localhost."""

        self.registry_attempted = True
        for port in registry_port_candidates():
            if not client_loopback_port_is_free(port):
                continue
            try:
                self.command(
                    "docker",
                    "run",
                    "-d",
                    "--name",
                    self.registry,
                    "--label",
                    f"curie.factory-scripted={self.run_id}",
                    "-p",
                    f"127.0.0.1:{port}:5000",
                    "mirror.gcr.io/library/registry:2",
                    timeout=300,
                )
            except ScriptedScenarioError as exc:
                if registry_bind_rejected(str(exc)):
                    continue
                raise
            registry_ref = f"localhost:{port}"
            self.registry_ref = registry_ref
            return port, registry_ref
        raise ScriptedScenarioError("no free loopback port for the run registry")

    def deploy(self, registry_ref: str) -> None:
        assert self.workdir is not None
        secret = json.loads(
            self.kubectl(
                "-n", self.namespace, "get", "secret", f"{self.release}-secrets", "-o", "json"
            )
        )
        api_key = base64.b64decode(secret["data"]["apiKey"]).decode()
        self.secrets.append(api_key)
        self.env["CURIE_API_KEY"] = api_key
        context = ssl.create_default_context(cafile=str(self.stub.ca_file))
        request = Request(
            self.stub.base_url + "/api/v3/app/installations/5501/access_tokens",
            data=json.dumps(
                {"repositories": ["acme-bot"], "permissions": {"issues": "read"}}
            ).encode(),
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        with urlopen(request, context=context, timeout=30) as response:
            token = json.load(response)["token"]
        self.env["GITHUB_PERSONAL_ACCESS_TOKEN"] = token
        self.secrets.append(token)
        # Asking kubectl for a dynamically allocated port avoids reserving then
        # releasing a socket before the forward claims it.
        self.forward = subprocess.Popen(
            [
                "kubectl",
                "--context",
                self.context,
                "-n",
                self.namespace,
                "port-forward",
                f"svc/{self.release}-api",
                ":8000",
                "--address",
                "127.0.0.1",
            ],
            env=self.env,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
        )
        import selectors

        selector = selectors.DefaultSelector()
        assert self.forward.stdout is not None
        selector.register(self.forward.stdout, selectors.EVENT_READ)
        try:
            events = selector.select(timeout=30)
            if not events:
                raise ScriptedScenarioError("API port-forward did not become ready")
            line = self.forward.stdout.readline()
            port = line.split("127.0.0.1:", 1)[1].split(" ", 1)[0]
        finally:
            selector.close()
        api_url = f"http://127.0.0.1:{port}"
        self.env["CURIE_API_URL"] = api_url
        status, agent = fe.http_json(
            "POST",
            api_url + "/agents",
            headers={"X-API-Key": api_key},
            body={
                "name": "factory-e2e",
                "repo_full_name": FIXTURE_REPOSITORY,
                "channel": self.agent_channel(),
            },
        )
        if status != 201:
            raise ScriptedScenarioError(f"factory agent creation returned HTTP {status}")
        self.evidence["agent_id"] = agent["id"]
        bundle = self.workdir / "bundle"
        shutil.copytree(REPO_ROOT / "examples/dark-factory", bundle)
        layer_bytes = kind_images.runner_layer_budget(self.command, self.runner_source)
        self.check_disk("building the runner layer", required_bytes=layer_bytes)
        runner_base = f"{registry_ref}/curie-runner:latest"
        # A build, like the image builds in prerequisites, so it carries
        # their 1800s bound rather than the 900s command default. Healthy
        # legs finish in about 130 to 190s; the scenario deadline in
        # command() still caps the total.
        self.command(
            self.curie,
            "build",
            "--plugin-dir",
            str(bundle),
            "--registry",
            registry_ref,
            "--runner-image",
            runner_base,
            "--platform",
            "linux/amd64",
            timeout=1800,
        )
        self.check_disk("built runner layer", required_bytes=layer_bytes)
        common = ["--namespace", self.namespace, "--release", self.release, "--api-url", api_url]
        self.command(
            self.curie,
            "cluster",
            "--context",
            self.context,
            "deploy",
            "--plugin-dir",
            str(bundle),
            "--agent",
            "factory-e2e",
            "--env",
            "prod",
            "--chart",
            str(REPO_ROOT / "charts/curie"),
            "--secret",
            "GITHUB_PERSONAL_ACCESS_TOKEN",
            *common,
            timeout=300,
        )
        self.command(
            self.curie,
            "cluster",
            "--context",
            self.context,
            "publication-policy",
            "factory-e2e",
            "--policy",
            "auto",
            *common,
            timeout=300,
        )

    def wait_for_final(self) -> None:
        assert self.deadline is not None
        assert self.install_started is not None
        advanced = False
        next_publication_probe = 0.0
        observed_nonfinal = 0
        while time.monotonic() < self.deadline:
            if self.record_error is not None:
                raise ScriptedScenarioError(self.record_error)
            if self.model.unexpected:
                raise ScriptedScenarioError("unexpected model request")
            if self.stub.unknown_requests:
                raise ScriptedScenarioError("unsupported stub request")
            # The status comment binds both the SQL observations and the
            # fixture clock to this issue's actual execution request.
            comments = [row for row in self.stub._rows("comment") if row["issue_number"] == 3815]
            for row in comments:
                if fe._NOTICE_MARKER.search(row["body"]) and fe._NOTICE_FINAL not in row["body"]:
                    if not row["body"].startswith("Curie · "):
                        raise ScriptedScenarioError("non-final status does not start with Curie · ")
                    observed_nonfinal += 1
            request_ids = {
                str(uuid.UUID(match.group(1)))
                for row in comments
                if (match := fe._NOTICE_MARKER.search(row["body"]))
            }
            if len(request_ids) > 1:
                raise ScriptedScenarioError("expected one execution request for the fixture issue")
            if request_ids:
                request_id = next(iter(request_ids))
                self.evidence["execution_request_id"] = request_id
                if time.monotonic() >= next_publication_probe:
                    exists = self.sql(
                        "SELECT to_json(EXISTS(SELECT 1 FROM curie.publications "
                        f"WHERE execution_request_id='{request_id}'::uuid))"
                    )
                    next_publication_probe = time.monotonic() + 10
                    if exists:
                        self.capture_publication_runtime()
                    if exists and not advanced:
                        self.stub.advance(1800)
                        advanced = True
            final = [row for row in comments if fe._NOTICE_FINAL in row["body"]]
            if final:
                if not observed_nonfinal:
                    raise ScriptedScenarioError("no non-final status comment was observed")
                self.evidence["observed_nonfinal_statuses"] = observed_nonfinal
                self.evidence["elapsed_seconds"] = time.monotonic() - self.install_started
                self.evidence["final_comment"] = final[0]
                self.evidence["final_comment_count"] = len(final)
                self.final_comment_at = time.monotonic()
                return
            if self.args.record and self.record_start_remaining is not None:
                self.assert_record_budget(self.provider_remaining())
            time.sleep(2)
        raise ScriptedScenarioError("final issue comment timed out after 2400 seconds")

    def capture_publication_runtime(self) -> None:
        """Preserve bounded status/log evidence while publication pods still exist."""

        def safe(value: str) -> str:
            redacted = fe.record_agent_text(value, self.secrets)[0] or ""
            return re.sub(r"https?://[^\s\"<>]+", "https://example.com", redacted)

        try:
            publication_namespace = self.publication_namespace()
            resources = json.loads(
                self.kubectl(
                    "-n",
                    publication_namespace,
                    "get",
                    "jobs,pods",
                    "-l",
                    "curietech.ai/component=publication",
                    "-o",
                    "json",
                    timeout=10,
                )
            )
            self.evidence["publication_runtime_resource_count"] = len(resources.get("items", []))
            snapshots = []
            for item in resources.get("items", [])[:8]:
                status = item.get("status", {})
                snapshot: dict[str, Any] = {
                    "kind": item["kind"],
                    "phase": status.get("phase"),
                    "active": status.get("active"),
                    "failed": status.get("failed"),
                    "succeeded": status.get("succeeded"),
                    "conditions": [
                        {
                            key: safe(str(condition[key]))
                            for key in ("type", "status", "reason", "message")
                            if key in condition
                        }
                        for condition in status.get("conditions", [])[:8]
                    ],
                }
                if item["kind"] == "Pod":
                    snapshot["containers"] = [
                        {
                            "restart_count": container.get("restartCount"),
                            "state": {
                                state: {
                                    key: safe(str(value))
                                    for key, value in detail.items()
                                    if key in ("reason", "message", "exitCode", "signal")
                                }
                                for state, detail in container.get("state", {}).items()
                            },
                        }
                        for container in (
                            status.get("initContainerStatuses", [])
                            + status.get("containerStatuses", [])
                        )[:8]
                    ]
                    try:
                        snapshot["logs"] = safe(
                            self.kubectl(
                                "-n",
                                publication_namespace,
                                "logs",
                                item["metadata"]["name"],
                                "--all-containers=true",
                                "--tail=40",
                                "--limit-bytes=4096",
                                "--pod-running-timeout=2s",
                                timeout=5,
                            )
                        )
                    except (RuntimeError, OSError, subprocess.SubprocessError) as exc:
                        snapshot["logs_error"] = type(exc).__name__
                snapshots.append(snapshot)
            # An empty list after worker cleanup must not erase the last observation.
            if snapshots:
                if not any(item["kind"] == "Pod" for item in snapshots):
                    snapshots.extend(
                        item
                        for item in self.evidence.get("publication_runtime", [])
                        if item["kind"] == "Pod"
                    )
                self.evidence["publication_runtime"] = snapshots
        except (RuntimeError, OSError, ValueError, KeyError, subprocess.SubprocessError) as exc:
            self.evidence["publication_runtime_error"] = type(exc).__name__

    def sql(self, query: str) -> Any:
        output = self.kubectl(
            "-n",
            self.namespace,
            "exec",
            f"statefulset/{self.release}-postgres",
            "--",
            "psql",
            "-U",
            "postgres",
            "-d",
            "postgres",
            "-At",
            "-v",
            "ON_ERROR_STOP=1",
            # An error report then names its SQLSTATE; the output is unchanged.
            "-v",
            "VERBOSITY=verbose",
            "-c",
            "BEGIN READ ONLY; " + query + "; COMMIT;",
        )
        lines = [line for line in output.splitlines() if line not in {"BEGIN", "COMMIT"}]
        if len(lines) != 1:
            raise ScriptedScenarioError("read-only SQL did not return one observation")
        return json.loads(lines[0])

    def observe(self) -> None:
        marker = fe._NOTICE_MARKER.search(self.evidence["final_comment"]["body"])
        if marker is None:
            raise ScriptedScenarioError("final issue comment has no execution request identity")
        # UUID parsing prevents fixture text from becoming executable SQL.
        request_id = str(uuid.UUID(marker.group(1)))
        if self.evidence.get("execution_request_id") != request_id:
            raise ScriptedScenarioError("final issue comment names another execution request")
        observed = self.sql(
            "SELECT json_build_object('preflights', "
            "(SELECT json_agg(r.note::json) FROM curie.execution_request_phase_reports r "
            f"WHERE r.execution_request_id='{request_id}'::uuid "
            "AND r.phase='verification_preflight'), 'publications', "
            "(SELECT json_agg(json_build_object('changed_paths', changed_paths, "
            "'execution_request_id', execution_request_id, 'status', status, "
            "'error', error, 'result_delivery_error', result_delivery_error, "
            "'resource_cleanup_error', resource_cleanup_error)) FROM curie.publications "
            f"WHERE execution_request_id='{request_id}'::uuid))"
        )
        # Keep only durable outcome metadata, never patch bytes, credentials,
        # repository transport URLs or raw runner logs. Capture before verdicts
        # so a failed publication survives the owned cluster teardown.
        self.evidence["publication_outcomes"] = [
            {
                key: re.sub(r"https?://[^\s\"<>]+", "https://example.com", value)
                if isinstance(value, str)
                else value
                for key, value in {
                    "status": row["status"],
                    **{
                        key: fe.record_agent_text(row.get(key), self.secrets)[0]
                        for key in ("error", "result_delivery_error", "resource_cleanup_error")
                    },
                }.items()
            }
            for row in observed["publications"] or []
        ]
        preflights = observed["preflights"] or []
        publications = observed["publications"] or []
        if len(preflights) != 1 or len(publications) != 1:
            raise ScriptedScenarioError("expected one preflight observation and one publication")
        outcome = preflights[0]["outcome"]
        paths = publications[0]["changed_paths"]
        self.evidence.update(preflight_outcome=outcome, changed_paths=paths)
        assert_observed(outcome, paths)
        pulls = self.stub._rows("pull")
        self.evidence["pull_request_count"] = len(pulls)
        if len(pulls) != 1:
            raise ScriptedScenarioError("expected exactly one stub pull request")
        pull = self.stub._fresh_pull(pulls[0])
        if self.workdir is None:
            raise ScriptedScenarioError("scripted bundle is unavailable")
        self.evidence["decision_count"] = assert_pull_request_decisions(
            self.workdir / "bundle", pull
        )
        if self.evidence["decision_count"] <= 0 or self.evidence["decision_count"] != 2:
            raise ScriptedScenarioError("expected two parsed decisions")
        if "<summary>2 calls I made on my own</summary>" not in pull.get("body", ""):
            raise ScriptedScenarioError("pull request is missing the two-call summary")
        status, files = self.stub._rest(
            "GET", f"/repos/acme-corp/acme-bot/pulls/{pull['number']}/files", {}, {}
        )
        if status != 200:
            raise ScriptedScenarioError("stub pull request files were unavailable")
        scenario.assert_publication_paths([item["filename"] for item in files])
        self.evidence["pull_request"] = pull
        final = self.evidence["final_comment"]
        if self.evidence["final_comment_count"] != 1 or pull["html_url"] not in final["body"]:
            raise ScriptedScenarioError(
                "expected one final issue comment naming the pull request URL"
            )
        if final["body"].splitlines()[0] != f"Curie · ready for review: {pull['html_url']}":
            raise ScriptedScenarioError(
                "final status does not start with the ready-for-review line"
            )
        if self.evidence["elapsed_seconds"] > BOUND_SECONDS:
            raise ScriptedScenarioError("factory scenario exceeded 2400 seconds")

    def capture_failure_diagnostics(self) -> None:
        """Write bounded pod diagnostics only to stderr, before owned teardown."""

        previous_deadline = self.deadline
        diagnostic_deadline = time.monotonic() + 30
        self.deadline = diagnostic_deadline

        def emit(operation: str, value: str) -> None:
            sanitized = re.sub(
                r"-----BEGIN ([A-Z0-9 ]*PRIVATE KEY)-----.*?(?:-----END \1-----|\Z)",
                "[REDACTED PRIVATE KEY]",
                f"factory-e2e pod diagnostics: {operation}\n{value}",
                flags=re.DOTALL,
            )
            sanitized = re.sub(
                r"[A-Za-z][A-Za-z0-9+.-]*://[^\s\"<>]+", "https://example.com", sanitized
            )
            recorded, _ = fe.record_agent_text(sanitized, self.secrets)
            print(
                (recorded or "").encode("utf-8")[:4096].decode("utf-8", errors="ignore"),
                file=sys.stderr,
                flush=True,
            )

        def capture(namespace: str, operation: str, *argv: str) -> str:
            remaining = diagnostic_deadline - time.monotonic()
            if remaining <= 0:
                return ""
            try:
                output = self.kubectl("-n", namespace, *argv, timeout=min(5, remaining))
                value = output
                if argv[0] == "describe":
                    # Keep state and events only. Environment, command arguments,
                    # annotations and other arbitrary pod inputs can hold secrets.
                    lines = []
                    state = False
                    events = False
                    for line in value.splitlines():
                        if not line.startswith("      "):
                            state = line.startswith(("    State:", "    Last State:"))
                        events = events or line.startswith("Events:")
                        if (
                            state
                            or events
                            or line.startswith(("Status:", "    Ready:", "    Restart Count:"))
                        ):
                            lines.append(line)
                    value = "\n".join(lines)
                emit(f"{namespace} {operation}", value)
                return output
            except Exception as exc:  # noqa: BLE001 - diagnostics must never block teardown
                emit(f"{namespace} {operation}", f"unavailable ({type(exc).__name__})")
                return ""

        try:
            namespaces = [self.namespace]
            try:
                publication_namespace = self.publication_namespace()
                if publication_namespace != self.namespace:
                    namespaces.insert(0, publication_namespace)
            except Exception as exc:  # noqa: BLE001 - the release can have failed before install
                emit("publication namespace", f"unavailable ({type(exc).__name__})")
            # List both namespaces before collecting details, with publication
            # pods first because the worker can remove them after a failed clone.
            snapshots = [
                (
                    namespace,
                    capture(
                        namespace,
                        "get pods",
                        "get",
                        "pods",
                        "-o",
                        "jsonpath={range .items[:4]}{.metadata.name}"
                        '{"\\t"}{.status.phase}{"\\n"}{end}',
                    ),
                )
                for namespace in namespaces
            ]
            for namespace, pods in snapshots:
                for row in pods.splitlines()[:4]:
                    pod = row.split("\t", 1)[0]
                    capture(namespace, f"describe pod/{pod}", "describe", "pod", pod)
                    for previous in (True, False):
                        capture(
                            namespace,
                            f"logs pod/{pod}" + (" --previous" if previous else ""),
                            "logs",
                            pod,
                            "--all-containers=true",
                            "--tail=40",
                            "--limit-bytes=4096",
                            "--pod-running-timeout=2s",
                            *(("--previous",) if previous else ()),
                        )
        finally:
            self.deadline = previous_deadline

    def cleanup(self) -> list[str]:
        """Attempt every owned teardown and verify deletion even after failures."""

        errors: list[str] = []
        # Cleanup must retain its own timeout after the scenario deadline.
        self.deadline = None
        self.begin_model_teardown()
        if self.forward is not None:
            try:
                self.forward.terminate()
                try:
                    self.forward.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    self.forward.kill()
                    self.forward.wait(timeout=10)
                if self.forward.stdout is not None:
                    self.forward.stdout.close()
            except (
                OSError,
                RuntimeError,
                ValueError,
                KeyError,
                TypeError,
                subprocess.SubprocessError,
                sqlite3.Error,
            ) as exc:
                errors.append(str(exc))
        if self.jira_stub is not None:
            try:
                teardown = self.jira_stub.close()
                self.evidence["jira_stub_teardown"] = teardown
                if not teardown["exited"]:
                    errors.append("the Jira stub process is still running")
                if teardown["listening"]:
                    errors.append(f"owned endpoint still listens on port {teardown['port']}")
            except (OSError, RuntimeError, ValueError, subprocess.SubprocessError) as exc:
                errors.append(str(exc))
        if self.slack is not None:
            try:
                self.slack.close()
                self.evidence["slack_recorder_unauthenticated_calls"] = self.slack.unauthenticated
                with socket.socket() as sock:
                    sock.settimeout(1)
                    if (
                        sock.connect_ex((self.slack.host, self.slack.port)) == 0
                        and sock.getsockname() != sock.getpeername()
                    ):
                        errors.append(f"owned endpoint still listens on port {self.slack.port}")
            except OSError as exc:
                errors.append(str(exc))
        for service, field in (
            (self.model, "unexpected_model_requests"),
            (self.stub, "unsupported_stub_requests"),
        ):
            if service is None:
                continue
            try:
                service.close()
            except (
                OSError,
                RuntimeError,
                ValueError,
                KeyError,
                TypeError,
                subprocess.SubprocessError,
                sqlite3.Error,
            ) as exc:
                # close() re-raises the request audit after shutting down. Those
                # requests are already the recorded scenario failure; the probe
                # below still proves the endpoint stopped.
                audited = service.unexpected if service is self.model else service.unknown_requests
                if not audited:
                    errors.append(str(exc))
            try:
                audit = service.unexpected if service is self.model else service.unknown_requests
                # A model audit entry carries the turn's input text. The Jira
                # leg uploads its evidence publicly, so it records the count.
                public = service is self.model and (
                    self.jira_enabled() or self.args.scenario in {"slack-steering", "slack-voice"}
                )
                self.evidence[field] = len(audit) if public else audit
                port = service.port
                host = service.host
                with socket.socket() as sock:
                    sock.settimeout(1)
                    # Linux can connect a socket to itself when its ephemeral
                    # source port reuses the closed listener's port.
                    if (
                        sock.connect_ex((host, port)) == 0
                        and sock.getsockname() != sock.getpeername()
                    ):
                        errors.append(f"owned endpoint still listens on port {port}")
            except (
                OSError,
                RuntimeError,
                ValueError,
                KeyError,
                TypeError,
                subprocess.SubprocessError,
                sqlite3.Error,
            ) as exc:
                errors.append(str(exc))
        if self.cluster_attempted:
            try:
                self.command("kind", "delete", "cluster", "--name", self.cluster, timeout=120)
                if self.cluster in self.command("kind", "get", "clusters", timeout=30).splitlines():
                    errors.append("owned kind cluster remains after teardown")
                nodes = self.command(
                    "docker", "ps", "-aq", "--filter", f"label=io.x-k8s.kind.cluster={self.cluster}"
                )
                if nodes.strip():
                    errors.append("owned kind node container remains after teardown")
            except (
                OSError,
                RuntimeError,
                ValueError,
                KeyError,
                TypeError,
                subprocess.SubprocessError,
                sqlite3.Error,
            ) as exc:
                errors.append(str(exc))
        if self.registry_attempted:
            try:
                self.command("docker", "rm", "-f", "-v", self.registry, timeout=60)
            except (
                OSError,
                RuntimeError,
                ValueError,
                KeyError,
                TypeError,
                subprocess.SubprocessError,
                sqlite3.Error,
            ) as exc:
                # A failed docker run can have created no registry at all.
                try:
                    remaining = self.command(
                        "docker", "ps", "-aq", "--filter", f"name=^/{self.registry}$"
                    )
                    if remaining.strip():
                        errors.append(str(exc))
                except (
                    OSError,
                    RuntimeError,
                    ValueError,
                    KeyError,
                    TypeError,
                    subprocess.SubprocessError,
                    sqlite3.Error,
                ) as probe_exc:
                    errors.extend((str(exc), str(probe_exc)))
            try:
                if self.command(
                    "docker", "ps", "-aq", "--filter", f"name=^/{self.registry}$"
                ).strip():
                    errors.append("owned registry remains after teardown")
            except (
                OSError,
                RuntimeError,
                ValueError,
                KeyError,
                TypeError,
                subprocess.SubprocessError,
                sqlite3.Error,
            ) as exc:
                errors.append(str(exc))
        if self.registry_ref is not None:
            # The pushed runner base and curie build's layer leave local tags
            # naming this run's deleted registry; the images keep other names.
            try:
                tags = self.command(
                    "docker",
                    "images",
                    "--format",
                    "{{.Repository}}:{{.Tag}}",
                    "--filter",
                    f"reference={self.registry_ref}/*",
                ).split()
                if tags:
                    self.command("docker", "image", "rm", *tags)
            except (
                OSError,
                RuntimeError,
                ValueError,
                KeyError,
                TypeError,
                subprocess.SubprocessError,
                sqlite3.Error,
            ) as exc:
                errors.append(str(exc))
        if self.owned_build_tag:
            try:
                args = (
                    "docker", "image", "ls", "--format", "{{.Repository}}:{{.Tag}}",
                    "--filter", f"reference=curie-*:{self.owned_build_tag}",
                )
                tags = set(self.command(*args).split()).intersection(self.image_refs)
                if tags:
                    self.command("docker", "image", "rm", *sorted(tags))
                if set(self.command(*args).split()).intersection(self.image_refs):
                    errors.append("owned candidate image tags remain after teardown")
            except (OSError, RuntimeError, subprocess.SubprocessError) as exc:
                errors.append(str(exc))
        if self.created_images:
            try:
                self.command("docker", "image", "rm", *self.created_images)
            except (OSError, RuntimeError, subprocess.SubprocessError) as exc:
                errors.append(str(exc))
        # A killed key-generation docker client can leave its --rm container
        # running. Select only this execution's remaining labelled resources.
        if self.registry_attempted:
            try:
                remaining = self.command(
                    "docker", "ps", "-aq", "--filter", f"label=curie.factory-scripted={self.run_id}"
                )
                if remaining.strip():
                    self.command("docker", "rm", "-f", "-v", *remaining.split())
                if self.command(
                    "docker", "ps", "-aq", "--filter", f"label=curie.factory-scripted={self.run_id}"
                ).strip():
                    errors.append("owned labelled containers remain after teardown")
            except (
                OSError,
                RuntimeError,
                ValueError,
                KeyError,
                TypeError,
                subprocess.SubprocessError,
                sqlite3.Error,
            ) as exc:
                errors.append(str(exc))
        if self.record_ledger is not None:
            try:
                remaining_credit = self.provider_remaining()
                with sqlite3.connect(self.record_ledger) as database:
                    database.execute(
                        "UPDATE attempts SET end_remaining=? WHERE id=?",
                        (remaining_credit, self.run_id),
                    )
                assert self.record_budget_start is not None
                cost = max(0.0, self.record_budget_start - remaining_credit)
                self.evidence["recording_end_remaining_usd"] = remaining_credit
                self.evidence["recording_total_usd"] = cost
                if cost > RECORD_BUDGET_USD:
                    errors.append("recording exceeded its total 20 USD provider budget")
            except (
                OSError,
                RuntimeError,
                ValueError,
                KeyError,
                TypeError,
                subprocess.SubprocessError,
                sqlite3.Error,
            ) as exc:
                errors.append(str(exc))
        if self.workdir is not None:
            try:
                shutil.rmtree(self.workdir)
            except OSError as exc:
                errors.append(str(exc))
        self.evidence["cleanup_errors"] = errors
        self.evidence["cleanup_verified"] = not errors
        return errors


def main(args: argparse.Namespace) -> int:
    try:
        validate_configuration(args)
        curie_bin, curie_version = fe.resolve_curie_binary(os.environ.get("CURIE_BIN") or "curie")
        if args.scenario == LEARNED_RULES:
            # Imported here: learned_rules_run subclasses ScriptedRun.
            from learned_rules_run import LearnedRulesRun

            run: ScriptedRun = LearnedRulesRun(args)
        elif args.scenario == "slack-voice":
            from slack_voice_run import SlackVoiceRun

            run = SlackVoiceRun(args)
        elif args.scenario == "slack-steering":
            from slack_steering_run import SlackSteeringRun

            run = SlackSteeringRun(args)
        else:
            run = ScriptedRun(args)
    except fe.ConfigError as exc:
        print(f"factory-e2e: {exc}", file=sys.stderr)
        return fe.EXIT_CONFIG
    run.curie = curie_bin
    run.evidence.update(curie_bin=curie_bin, curie_version=curie_version)
    result = fe.EXIT_FAILED
    previous_handlers: dict[int, Any] = {}
    was_interrupted = False

    def interrupted(signum: int, _frame: Any) -> None:
        nonlocal was_interrupted
        was_interrupted = True
        run.interrupted = True
        raise ScriptedScenarioError(f"scripted scenario interrupted by signal {signum}")

    try:
        for signum in (signal.SIGINT, signal.SIGTERM):
            previous_handlers[signum] = signal.signal(signum, interrupted)
        run.execute()
        missing = run.one_ticket_verdict_error()
        if missing is not None:
            raise ScriptedScenarioError(missing)
        result = 0
    except fe.ConfigError as exc:
        result = fe.EXIT_CONFIG
        run.evidence["error"] = str(exc)
    except (
        OSError,
        RuntimeError,
        ValueError,
        KeyError,
        TypeError,
        subprocess.SubprocessError,
        sqlite3.Error,
    ) as exc:
        detail, _ = fe.redact_agent_text(str(exc), run.secrets)
        run.evidence["error"] = detail
    finally:
        for restored_signum, handler in previous_handlers.items():
            signal.signal(restored_signum, handler)
        if result != 0 and run.cluster_attempted and not was_interrupted:
            try:
                run.capture_failure_diagnostics()
            except BaseException:  # noqa: BLE001 - diagnostics cannot prevent cleanup
                pass
        try:
            if run.cleanup():
                result = fe.EXIT_FAILED
        except (
            OSError,
            RuntimeError,
            ValueError,
            KeyError,
            TypeError,
            subprocess.SubprocessError,
            sqlite3.Error,
        ) as exc:
            run.evidence["cleanup_errors"] = [str(exc)]
            run.evidence["cleanup_verified"] = False
            result = fe.EXIT_FAILED
        if run.one_ticket is not None:
            run.evidence[one_ticket_scenario.EVIDENCE_KEY] = run.one_ticket.evidence
        if run.jira is not None:
            run.evidence[one_ticket_jira.EVIDENCE_KEY] = run.jira.evidence
        run.evidence["result"] = "passed" if result == 0 else "failed"
        if run.install_started is not None and "elapsed_seconds" not in run.evidence:
            run.evidence["elapsed_seconds"] = time.monotonic() - run.install_started
        run.evidence_path.parent.mkdir(parents=True, exist_ok=True)
        run.evidence_path.write_text(json.dumps(run.evidence, indent=2) + "\n")
    print(f"factory-e2e: {run.evidence['result']}; evidence {run.evidence_path}", file=sys.stderr)
    return result


if __name__ == "__main__":
    raise SystemExit(main(fe.parse_args(sys.argv[1:])))
