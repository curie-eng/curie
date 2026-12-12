"""Kubernetes access for the sandbox substrate.

``SandboxClient`` is the seam the substrate is written against; the
``KubernetesSandboxClient`` implementation drives the agent-sandbox v0.5.0 CRDs
(core group ``agents.x-k8s.io`` for ``Sandbox``, extensions group
``extensions.agents.x-k8s.io`` for ``SandboxClaim``) via the official client's
CustomObjectsApi. Unit tests use an in-memory fake of the protocol (the K8s
control plane is an external service); the real implementation is exercised by
the env-gated cluster e2e tests.
"""

from __future__ import annotations

import contextvars
import copy
import json
import logging
import re
import socket
import threading
import time
import weakref
from collections.abc import Callable, Iterator, Mapping
from concurrent.futures import FIRST_COMPLETED, Future, ThreadPoolExecutor, wait
from contextlib import contextmanager
from dataclasses import replace
from datetime import UTC, datetime
from decimal import Decimal
from typing import Any, cast

from aci_protocol import BootEnv
from kubernetes import client as k8s_client
from kubernetes import config as k8s_config
from kubernetes.stream import portforward
from urllib3.exceptions import HTTPError as Urllib3HTTPError
from urllib3.exceptions import MaxRetryError
from urllib3.exceptions import TimeoutError as Urllib3TimeoutError

from ..attachments import ATTACHMENTS_REF_ENV
from ..workspace import (
    REPO_ORIGIN_ENV,
    REPO_PATH_ENV,
    WORKSPACE_REF_ENV,
    WORKSPACE_SHA256_ENV,
)
from .claim_tokens import (
    CLAIM_LABEL,
    MODEL_AUTH_MODE_ENV,
    ClaimObjectNames,
    claim_object_names,
    claim_template_spec,
    executor_withheld_names,
    personal_withheld_names,
    split_claim_tokens,
)
from .quota import (
    ADMISSION_DIMENSIONS,
    quantity_bytes,
    quota_has_live_headroom,
    quota_rejection_is_valid,
)
from .resources import (
    RUNNER_CONTAINER,
    claim_resources_spec,
    emptydir_size_limits,
    pod_ephemeral_storage_limit,
    pod_resources,
    prepare_resources_claim,
    runner_ephemeral_storage_limit,
    runner_memory_limit,
    spec_limits,
)
from .tool_probe import (
    PROBE_PREFIX,
    DeclaredProbe,
    ProbeResult,
    ProbeSelection,
    parse_probe_commands,
    probe_outcome,
    probe_template,
    reported_digest,
)
from .tool_probe import (
    digest as probe_digest,
)
from .types import (
    MANAGED_BY_LABEL,
    MANAGED_BY_VALUE,
    MODEL_AUTH_MODE_LABEL,
    CapacityInventory,
    CapacityPod,
    ClaimNameConflict,
    ClaimTimeoutError,
    ClaimView,
    DaemonObjectKind,
    DaemonObjectView,
    DeliveredLimits,
    KubeTransientError,
    ListableDaemonKind,
    OperatingMode,
    QuotaRejection,
    QuotaStatus,
    RecordedPod,
    ResourceExhaustion,
    SandboxError,
    SandboxTermination,
    SandboxView,
    ToolDaemonMount,
    filter_agent_child_env,
)

ADMISSION_CLAIM_LABEL = "sandbox.users.io/curie-admission-claim"

logger = logging.getLogger(__name__)

CORE_GROUP = "agents.x-k8s.io"
CORE_VERSION = "v1beta1"
EXT_GROUP = "extensions.agents.x-k8s.io"
EXT_VERSION = "v1beta1"

# Apiserver statuses a read may recover from on the next poll.
_TRANSIENT_STATUSES = frozenset({500, 502, 503, 504})

# Per-claim env with no containerName reaches only the FIRST main container (the
# agent-sandbox Overrides policy). The bundle ref must additionally reach the
# init containers that fetch and extract the bundle, or a Kubernetes runner boots
# an empty plugin dir. These names MUST match the init containers the chart's
# SandboxTemplate declares (charts/curie/templates/agent-sandbox.yaml).
#
# Named from the ONE declaration in ``aci_protocol.BootEnv`` (#488, ADR-0049),
# never retyped: this substrate is the same consumer as the boot contract, so a
# local literal would drift silently on a rename -- the sandbox would still boot
# and answer, with the bundle simply absent.
BUNDLE_REF_ENV = BootEnv.env_key("bundle_ref")
BUNDLE_INIT_CONTAINERS = ("bundle-fetch", "bundle-extract")
WORKSPACE_INIT_CONTAINERS = ("workspace-init",)
# The claim env each workspace init container receives by name. The origin and
# path are the trusted checkout origin (ADR 0197); the worker sets them from
# the API's credential, never from turn text.
WORKSPACE_INIT_ENV = (WORKSPACE_REF_ENV, WORKSPACE_SHA256_ENV, REPO_ORIGIN_ENV, REPO_PATH_ENV)
# The attachment lane's own init container (#2567): it redeems the minted
# one-object capabilities and materializes the files into the emptyDir the
# runner mounts. Named here for the same reason the two above are -- the
# Overrides policy leaves an init container alone unless the claim entry names
# it, so without this the container has no capability and the runner boots an
# empty attachment dir: the file silently never arrives.
ATTACHMENT_INIT_CONTAINERS = ("attachments-init",)

# The SandboxClaim env schema is value-only (no secretKeyRef), so anything put
# here is stored in plain text on the claim object. The model credential must NOT
# be persisted that way: the chart's SandboxTemplate injects CURIE_CREDENTIALS
# from the chart Secret (a secretKeyRef the Overrides policy leaves in place when
# the claim does not set it), so the Kubernetes runner still receives it without
# a plaintext copy on every claim. The Docker substrate has no Secret object and
# forwards it directly; this stripping is Kubernetes-only. Named from the BootEnv
# declaration for the same reason as BUNDLE_REF_ENV above, and with a sharper
# consequence: a local literal that drifted on a rename would stop matching the
# key it strips, persisting the model credential as plaintext in etcd.
CREDENTIALS_ENV = BootEnv.env_key("credentials_ref")

# Per-agent connector secrets (ADR-0009, #429) travel through the substrate-
# agnostic boot env by value. On this value-only claim CR they would be stored as
# plaintext in etcd -- the same leak the model-credential stripping above avoids.
# The binding marks which keys are connector secrets in this env var
# (comma-separated names); strip both the marker and every key it names off the
# claim. Their secretKeyRef delivery is the per-agent SandboxTemplate (#1488).
# Named from the BootEnv declaration like the two above:
# a local literal that drifted on a rename would stop matching the marker the
# binding writes, and every connector secret would be persisted as plaintext.
CONNECTOR_SECRET_KEYS_ENV = BootEnv.env_key("connector_secret_keys")

# Transport bound on every call a token-bearing create_claim makes. The per-claim
# template is a reaper candidate once it outlives the grace and has no claim, so
# the four calls from template create to claim create must sum (20 s) to well
# under REAP_GRACE_MARGIN_SECONDS (30 s); a stalled call fails the claim instead.
_CLAIM_PREPARATION_TIMEOUT_S = 5.0

# Short TTL for read-only RuntimeClass podFixed overhead lookups. RuntimeClass
# objects are cluster-level config that rarely changes, while admission checks
# run on every claim; errors are never cached so recovery is immediate.
_RUNTIME_CLASS_OVERHEAD_TTL_S = 60.0

# Short TTLs for read-only SandboxWarmPool existence probes. Pools are chart-
# managed cluster config that rarely change, while every claim probes agent and
# repository pools. Positive results cache longer; 404 misses use a shorter TTL
# so newly rolled-out pools become visible promptly. Non-404 API errors are
# never cached so recovery is immediate.
_WARM_POOL_EXISTS_TTL_S = 30.0
_WARM_POOL_MISSING_TTL_S = 5.0


def _conditions_ready(status: dict[str, Any]) -> bool:
    for cond in status.get("conditions") or []:
        if cond.get("type") == "Ready":
            return bool(cond.get("status") == "True")
    return False


def _ready_condition(status: dict[str, Any]) -> tuple[str | None, str | None]:
    conditions = status.get("conditions")
    if not isinstance(conditions, list):
        return None, None
    for condition in conditions:
        if not isinstance(condition, dict) or condition.get("type") != "Ready":
            continue
        reason = condition.get("reason")
        message = condition.get("message")
        return (
            reason if isinstance(reason, str) else None,
            message if isinstance(message, str) else None,
        )
    return None, None


def _resource_map(raw: str) -> dict[str, str] | None:
    values: dict[str, str] = {}
    for entry in raw.split(","):
        key, separator, value = entry.strip().partition("=")
        if (
            not separator
            or not key
            or not value
            or "=" in value
            or any(character.isspace() for character in key + value)
            or key in values
        ):
            return None
        values[key] = value
    return values or None


def _transient_read[T](plural: str, name: str, read: Callable[[], T]) -> T:
    """A typed single-object read with ``_get``'s transient classification.

    The runtime-class and quota reads sit on the same footprint observation
    path as ``_get`` but call the typed APIs directly (#5406), so they share
    its classification instead of letting a 5xx or transport fault escape as
    ``ApiException``/``MaxRetryError`` past the admission-wait handler. A
    ``MaxRetryError`` is a urllib3 ``HTTPError``, so the transport branch also
    covers it when its reason is not a timeout. 403/404 stay ``ApiException``.
    """
    try:
        return read()
    except k8s_client.ApiException as exc:
        if exc.status in _TRANSIENT_STATUSES:
            raise KubeTransientError(f"kube API {exc.status} reading {plural}/{name}") from exc
        raise
    except Urllib3HTTPError as exc:
        raise KubeTransientError(
            f"kube API transport error reading {plural}/{name}: {type(exc).__name__}"
        ) from exc


def _quota_rejection(status: dict[str, Any]) -> QuotaRejection | None:
    conditions = status.get("conditions")
    if not isinstance(conditions, list):
        return None
    for condition in conditions:
        if not isinstance(condition, dict):
            continue
        if (
            condition.get("type") != "Ready"
            or condition.get("status") != "False"
            or condition.get("reason") != "ReconcilerError"
        ):
            continue
        message = condition.get("message")
        if not isinstance(message, str):
            continue

        _prefix, marker, details = message.partition("exceeded quota: ")
        if not marker or "exceeded quota: " in details:
            continue
        quota_name, marker, details = details.partition(", requested: ")
        if not marker or not quota_name or any(character.isspace() for character in quota_name):
            continue
        requested_raw, marker, details = details.partition(", used: ")
        if not marker:
            continue
        used_raw, marker, hard_raw = details.partition(", limited: ")
        if not marker:
            continue

        requested = _resource_map(requested_raw)
        used = _resource_map(used_raw)
        hard = _resource_map(hard_raw)
        if requested is None or used is None or hard is None:
            continue
        return QuotaRejection(
            quota_name=quota_name,
            requested=requested,
            used=used,
            hard=hard,
        )
    return None


def _parse_timestamp(raw: object) -> datetime | None:
    """A cluster creation instant as tz-aware UTC, or None when unreadable.

    ``CustomObjectsApi`` hands back the raw deserialized JSON for a CRD rather
    than a typed model, so ``metadata.creationTimestamp`` is always the RFC3339
    string the API server emitted. Normalizing to aware UTC is not cosmetic:
    the reaper compares this against ``datetime.now(UTC)``, and a naive value
    on either side raises TypeError inside a maintenance tick whose caller
    swallows exceptions, which would silently stop reaping for good.

    An unreadable value returns None (unknown age, never reaped) rather than
    raising, so one malformed object cannot take down the whole tick.
    """

    if not isinstance(raw, str) or not raw:
        return None
    try:
        parsed = datetime.fromisoformat(raw)
    except ValueError:
        return None
    # Naive is read as UTC, never as host-local: the API server always sends
    # an aware RFC3339 string, but if a naive value ever reached here,
    # interpreting it as local time would shift it by the host's UTC offset,
    # and the reaper compares this against datetime.now(UTC) to decide
    # whether a claim is past the grace and safe to delete.
    return parsed.astimezone(UTC) if parsed.tzinfo is not None else parsed.replace(tzinfo=UTC)


def _claim_view(obj: dict[str, Any]) -> ClaimView:
    status = obj.get("status") or {}
    sandbox = (status.get("sandbox") or {}).get("name")
    ready_reason, ready_message = _ready_condition(status)
    return ClaimView(
        name=obj["metadata"]["name"],
        ready=_conditions_ready(status),
        sandbox_name=sandbox,
        created_at=_parse_timestamp(obj["metadata"].get("creationTimestamp")),
        quota_rejection=_quota_rejection(status),
        ready_reason=ready_reason,
        ready_message=ready_message,
        bundle_ref=_claim_bundle_ref(obj),
    )


def _claim_bundle_ref(obj: dict[str, Any]) -> str | None:
    """The runner's ``CURIE_BUNDLE_REF`` from the claim spec env, or None."""

    for entry in (obj.get("spec") or {}).get("env") or []:
        if (
            isinstance(entry, dict)
            and entry.get("name") == BUNDLE_REF_ENV
            and not entry.get("containerName")
            and isinstance(entry.get("value"), str)
        ):
            return str(entry["value"])
    return None


def _sandbox_view(obj: dict[str, Any]) -> SandboxView:
    status = obj.get("status") or {}
    return SandboxView(
        name=obj["metadata"]["name"],
        ready=_conditions_ready(status),
        service_fqdn=status.get("serviceFQDN") or None,
        operating_mode=str((obj.get("spec") or {}).get("operatingMode", "Running")),
        # The in-cluster headless Service: plain HTTP at the root.
        transport="http",
    )


def _safe_termination_reason(raw: object, *, fallback: str = "Terminated") -> str:
    # Pod and Event reasons are API data. Keep a single short diagnostic token;
    # never pass arbitrary event messages into replies or issue comments.
    if isinstance(raw, str) and re.fullmatch(r"[A-Za-z][A-Za-z0-9_-]{0,63}", raw):
        return raw
    return fallback


_SCRATCH_SIZE_KEYS = "curie.ai/sandbox-scratch-size-keys"
_SCRATCH_KEY_MAX_LEN = 120
# Agent names follow the chart's DNS slug, at most 40 characters. Profile
# names are catalog keys: the chart accepts any nonempty key, including
# factory_large. The segment stays one values-path field, at most 63
# characters, so a dot cannot add another path component.
_AGENT_SLUG = r"[a-z0-9](?:[a-z0-9-]{0,38}[a-z0-9])?"
_PROFILE_SLUG = r"[A-Za-z0-9_-]{1,63}"
_SCRATCH_VALUE_KEY = re.compile(
    rf"(?:agentSandbox\.workspaceSizeLimits\.{_AGENT_SLUG}"
    rf"|agentSandbox\.runner\.workspace\.sizeLimit"
    rf"|agentSandbox\.runner\.hardening\.writablePathSizeLimit"
    rf"|agentSandbox\.resourceProfiles\.{_PROFILE_SLUG}"
    rf"\.(?:workspaceSizeLimit|homeSizeLimit|tmpSizeLimit|writablePathSizeLimit))"
)


def _scratch_mount_path(pod: Any, volume: str) -> str | None:
    """Mount path of ``volume`` when the pod spec also declares that volume.

    Missing attributes stay unmatched. The live client and the tests both use
    attribute access, and pods from older tests omit ``spec``.
    """

    spec = getattr(pod, "spec", None)
    volumes = getattr(spec, "volumes", None)
    if not isinstance(volumes, list) or not any(
        getattr(item, "name", None) == volume for item in volumes
    ):
        return None
    containers = getattr(spec, "containers", None)
    if not isinstance(containers, list):
        return None
    for container in containers:
        mounts = getattr(container, "volume_mounts", None)
        if not isinstance(mounts, list):
            continue
        for mount in mounts:
            if getattr(mount, "name", None) != volume:
                continue
            path = getattr(mount, "mount_path", None)
            if isinstance(path, str) and path:
                return path
    return None


def _scratch_stamp_entry(pod: Any, volume: str) -> dict[str, Any] | None:
    metadata = getattr(pod, "metadata", None)
    annotations = getattr(metadata, "annotations", None)
    if not isinstance(annotations, dict):
        return None
    raw = annotations.get(_SCRATCH_SIZE_KEYS)
    if not isinstance(raw, str) or not raw:
        return None
    try:
        parsed = json.loads(raw)
    except json.JSONDecodeError:
        return None
    if not isinstance(parsed, dict):
        return None
    entry = parsed.get(volume)
    return entry if isinstance(entry, dict) else None


def _scratch_eviction_detail(pod: Any, volume: str, limit: str) -> str | None:
    """Name the mount and the stamped values key, or None to keep the allowlist.

    The volume name and the limit come from the kubelet allowlist match. The
    key comes from the pod annotation and must be one of the envelope paths.
    A rejected key is not copied into the detail. ``ephemeral`` appends the
    type remedy only when it is JSON true; JSON false still names the key.
    """

    mount_path = _scratch_mount_path(pod, volume)
    entry = _scratch_stamp_entry(pod, volume)
    if mount_path is None or entry is None:
        return None
    key = entry.get("key")
    ephemeral = entry.get("ephemeral")
    if (
        not isinstance(key, str)
        or len(key) > _SCRATCH_KEY_MAX_LEN
        or _SCRATCH_VALUE_KEY.fullmatch(key) is None
        or not isinstance(ephemeral, bool)
    ):
        return None
    detail = f"sandbox scratch {mount_path} ({volume}) exceeded {limit}; raise {key}"
    if ephemeral:
        detail += " or set scratchVolume.type=ephemeral"
    return detail


def _safe_pod_message(raw: object, pod: Any = None) -> str | None:
    if not isinstance(raw, str):
        return None
    # Kubernetes messages are untrusted free text. Extract only the shape
    # needed to explain the observed EmptyDir eviction; never publish a raw
    # message or rely on generic secret redaction to recognize every format.
    match = re.search(
        r'Usage of EmptyDir volume "([a-z0-9][a-z0-9.-]{0,62})" '
        r'exceeds the limit "([0-9]{1,12}(?:Ki|Mi|Gi|Ti|Pi|Ei)?)"',
        raw,
    )
    if match is None:
        return None
    volume, limit = match.groups()
    mapped = _scratch_eviction_detail(pod, volume, limit)
    if mapped is not None:
        return mapped
    return f'Usage of EmptyDir volume "{volume}" exceeds the limit "{limit}"'


def _recent(moment: object, *, since: datetime) -> bool:
    return isinstance(moment, datetime) and moment.tzinfo is not None and moment >= since


def _terminated_exit_code(terminated: Any) -> int | None:
    # A bool is an int subclass and is not an exit code.
    exit_code = getattr(terminated, "exit_code", None)
    return exit_code if type(exit_code) is int else None


def _runner_exit_code(status: Any) -> int | None:
    for container in getattr(status, "container_statuses", None) or []:
        if getattr(container, "name", None) != "runner":
            continue
        exit_code = _terminated_exit_code(
            getattr(getattr(container, "state", None), "terminated", None)
        )
        if exit_code is not None:
            return exit_code
    return None


def _pod_termination(pod: Any, *, since: datetime) -> SandboxTermination | None:
    status = getattr(pod, "status", None)
    phase = getattr(status, "phase", None)
    reason = getattr(status, "reason", None)
    if phase == "Failed" and reason == "Evicted":
        return SandboxTermination(
            "Evicted",
            _safe_pod_message(getattr(status, "message", None), pod),
            _runner_exit_code(status),
        )

    # A graceful delete surfaces as a generic Error or Completed runner exit.
    # On a deleting pod only OOMKilled outranks the deletion itself.
    deleting = getattr(getattr(pod, "metadata", None), "deletion_timestamp", None) is not None
    deleted_detail: str | None = None
    deleted_exit_code: int | None = None
    for container in getattr(status, "container_statuses", None) or []:
        if getattr(container, "name", None) != "runner":
            continue
        terminated = getattr(getattr(container, "state", None), "terminated", None)
        if terminated is None:
            continue
        exit_code = getattr(terminated, "exit_code", None)
        detail = f"exit code {exit_code}" if isinstance(exit_code, int) else None
        code = _terminated_exit_code(terminated)
        if deleting and getattr(terminated, "reason", None) != "OOMKilled":
            deleted_detail = detail
            deleted_exit_code = code
            break
        return SandboxTermination(
            _safe_termination_reason(getattr(terminated, "reason", None)), detail, code
        )

    # A restarted runner can be Running by the time the drop is diagnosed.
    # Only OOMKilled is strong enough evidence in last_state: another old
    # termination may predate this turn and must not relabel a network drop.
    for container in getattr(status, "container_statuses", None) or []:
        if getattr(container, "name", None) != "runner":
            continue
        terminated = getattr(getattr(container, "last_state", None), "terminated", None)
        if getattr(terminated, "reason", None) == "OOMKilled" and _recent(
            getattr(terminated, "finished_at", None), since=since
        ):
            exit_code = getattr(terminated, "exit_code", None)
            detail = f"exit code {exit_code}" if isinstance(exit_code, int) else None
            code = _terminated_exit_code(terminated)
            return SandboxTermination("OOMKilled", detail, code)

    if deleting:
        return SandboxTermination("Deleted", deleted_detail, deleted_exit_code)
    if phase in {"Failed", "Succeeded"}:
        return SandboxTermination(
            _safe_termination_reason(
                reason,
                fallback="Failed" if phase == "Failed" else "Completed",
            )
        )
    return None


# The kubelet's own eviction sentences (pkg/kubelet/eviction), matched whole.
# Anything else, including node pressure, names no exhausted limit.
_QUANTITY_TEXT = r"[0-9]+(?:\.[0-9]+)?(?:[eE][+-]?[0-9]+|[KMGTPE]i|[numkMGTPE])?"
_EMPTYDIR_EVICTION = re.compile(
    rf'Usage of EmptyDir volume "([a-z0-9](?:[a-z0-9.-]{{0,61}}[a-z0-9])?)" '
    rf'exceeds the limit "({_QUANTITY_TEXT})"\. ?'
)
_POD_STORAGE_EVICTION = re.compile(
    rf"Pod ephemeral local storage usage exceeds the total limit of containers "
    rf"({_QUANTITY_TEXT})\. ?"
)
_CONTAINER_STORAGE_EVICTION = re.compile(
    rf"Container ([a-z0-9](?:[a-z0-9-]{{0,61}}[a-z0-9])?) exceeded its local ephemeral "
    rf'storage limit "({_QUANTITY_TEXT})"\. ?'
)
# DisruptionTarget reasons that name a disruption outside the sandbox: the
# taint manager, pod garbage collection and an Eviction API call (a node
# drain). Neither this worker nor the chart evicts sandbox pods through the
# Eviction API; pressure retirement deletes the claim. TerminationByKubelet
# (node pressure) and PreemptionByScheduler are deliberately absent.
_EXTERNAL_DISRUPTION_REASONS = frozenset(
    {"DeletionByTaintManager", "DeletionByPodGC", "EvictionByEvictionAPI"}
)


def _wire(value: Any) -> Any:
    """A Kubernetes client model as its camelCase wire dict.

    Raises TypeError for anything that is not a client model, plain JSON data
    or a list or dict of those, so an unknown object never reads as a spec.
    """

    if value is None or isinstance(value, str | int | float):
        return value
    if isinstance(value, list):
        return [_wire(item) for item in value]
    if isinstance(value, dict):
        return {key: _wire(item) for key, item in value.items()}
    attribute_map = getattr(value, "attribute_map", None)
    openapi_types = getattr(value, "openapi_types", None)
    if not isinstance(attribute_map, dict) or not isinstance(openapi_types, dict):
        raise TypeError(f"{type(value).__name__} is not a Kubernetes model")
    return {
        attribute_map[name]: _wire(getattr(value, name))
        for name in openapi_types
        if getattr(value, name) is not None
    }


def _pod_spec(pod: Any) -> dict[str, Any] | None:
    """The wire spec of a pod read from the API, or None when it has none."""

    try:
        spec = _wire(getattr(pod, "spec", None))
    except (TypeError, KeyError):
        return None
    return spec if isinstance(spec, dict) else None


def _storage_exhaustion(spec: dict[str, Any], message: object) -> ResourceExhaustion | None:
    """The storage limit an Evicted pod's own status message names, checked against its spec.

    The message limit must equal the spec limit as a quantity, so a message
    for another limit, a volume the spec does not declare, or a total that
    differs from the containers' sum names nothing.
    """

    if not isinstance(message, str):
        return None
    scratch = _EMPTYDIR_EVICTION.fullmatch(message)
    if scratch is not None:
        volume, text = scratch.groups()
        declared = emptydir_size_limits(spec).get(volume)
        stated = quantity_bytes(text)
        if declared is None or stated != declared:
            return None
        return ResourceExhaustion("scratch", volume, declared)
    total = pod_ephemeral_storage_limit(spec)
    if total is None:
        return None
    pod_level = _POD_STORAGE_EVICTION.fullmatch(message)
    if pod_level is not None:
        if quantity_bytes(pod_level.group(1)) != total:
            return None
        return ResourceExhaustion("ephemeral_storage", None, total)
    container_level = _CONTAINER_STORAGE_EVICTION.fullmatch(message)
    if container_level is not None:
        container, text = container_level.groups()
        own = runner_ephemeral_storage_limit(spec)
        if container != RUNNER_CONTAINER or own is None or quantity_bytes(text) != own:
            return None
        return ResourceExhaustion("ephemeral_storage", None, total)
    return None


def _pod_exhaustion(pod: Any, reason: str) -> ResourceExhaustion | None:
    """Positive identification of what ended the runner, from one readable pod.

    ``reason`` is that same pod's status termination reason. OOMKilled comes
    only from the runner container's own terminated state, Evicted only from
    the pod's own status message, and a node disruption only from an
    allowlisted DisruptionTarget condition. Events never identify anything.
    """

    spec = _pod_spec(pod)
    if spec is None:
        return None
    status = getattr(pod, "status", None)
    if reason == "OOMKilled":
        limit = runner_memory_limit(spec)
        return None if limit is None else ResourceExhaustion("memory", None, limit)
    if reason == "Evicted":
        return _storage_exhaustion(spec, getattr(status, "message", None))
    for condition in getattr(status, "conditions", None) or []:
        if (
            getattr(condition, "type", None) == "DisruptionTarget"
            and getattr(condition, "status", None) == "True"
            and getattr(condition, "reason", None) in _EXTERNAL_DISRUPTION_REASONS
        ):
            return ResourceExhaustion("node_disruption", None, None)
    return None


def _event_time(event: Any) -> object:
    return (
        getattr(getattr(event, "series", None), "last_observed_time", None)
        or getattr(event, "last_timestamp", None)
        or getattr(event, "event_time", None)
        or getattr(getattr(event, "metadata", None), "creation_timestamp", None)
    )


def _bound_storage_eviction(
    events: Any,
    *,
    pod_name: str,
    recorded: RecordedPod | None,
    since: datetime,
    pod: Any = None,
) -> SandboxTermination | None:
    """A storage eviction named by the kubelet's own event for the recorded pod.

    The sandbox controller replaces an evicted pod within seconds, so its own
    status is often gone by the time a dropped stream is diagnosed. The event
    is accepted only because it is bound to the UID and the limit this worker
    recorded at start: the reason is exactly Evicted, the involved object is
    the recorded pod, and the message is the kubelet's sentence in full,
    stating the limit the recorded spec declares. Anything else names nothing.
    """

    if recorded is None or not isinstance(recorded.uid, str) or not recorded.uid:
        return None
    spec = dict(recorded.spec)
    for event in getattr(events, "items", None) or []:
        involved = getattr(event, "involved_object", None)
        if (
            getattr(event, "reason", None) != "Evicted"
            or getattr(involved, "kind", None) != "Pod"
            or getattr(involved, "name", None) != pod_name
            or getattr(involved, "uid", None) != recorded.uid
            or not _recent(_event_time(event), since=since)
        ):
            continue
        message = getattr(event, "message", None)
        exhaustion = _storage_exhaustion(spec, message)
        if exhaustion is not None:
            return SandboxTermination(
                "Evicted", _safe_pod_message(message, pod), exhaustion=exhaustion
            )
    return None


def _event_termination(
    events: Any,
    *,
    pod_name: str,
    pod_uid: str | None,
    since: datetime,
    pod: Any = None,
) -> SandboxTermination | None:
    # Event lists are name filtered at the API, then checked here as well.
    # A readable pod's UID prevents an old event for a reused name from being
    # attributed to this runner.
    matches: list[SandboxTermination] = []
    for event in getattr(events, "items", None) or []:
        involved = getattr(event, "involved_object", None)
        if (
            getattr(involved, "kind", None) != "Pod"
            or getattr(involved, "name", None) != pod_name
            or (pod_uid is not None and getattr(involved, "uid", None) != pod_uid)
        ):
            continue
        if not _recent(_event_time(event), since=since):
            continue
        reason = getattr(event, "reason", None)
        if reason in {"Evicted", "OOMKilled", "OOMKilling"}:
            matches.append(
                SandboxTermination(
                    _safe_termination_reason(reason),
                    _safe_pod_message(getattr(event, "message", None), pod),
                )
            )
    for preferred in ("Evicted", "OOMKilled", "OOMKilling"):
        for match in matches:
            if match.reason == preferred:
                return match
    return None


def _extension_body(kind: str, metadata: dict[str, Any], spec: dict[str, Any]) -> dict[str, Any]:
    """A full extensions-group object body of ``kind``."""

    return {
        "apiVersion": f"{EXT_GROUP}/{EXT_VERSION}",
        "kind": kind,
        "metadata": metadata,
        "spec": spec,
    }


def _claim_timeout(deadline: float) -> float:
    """One claim request's transport bound: the preparation cap, within ``deadline``."""

    remaining = deadline - time.monotonic()
    if remaining <= 0:
        raise ClaimTimeoutError("the claim's deadline passed before its next request")
    return min(_CLAIM_PREPARATION_TIMEOUT_S, remaining)


def _refuse_name_conflict(exc: BaseException, what: str) -> None:
    """Raise ClaimNameConflict for a 409 on a create at a claim-derived name."""

    if isinstance(exc, k8s_client.ApiException) and exc.status == 409:
        raise ClaimNameConflict(f"{what} already exists") from exc


def _aware(moment: object) -> datetime | None:
    if not isinstance(moment, datetime):
        return None
    return moment.astimezone(UTC) if moment.tzinfo is not None else moment.replace(tzinfo=UTC)


def _pod_ready(obj: Any) -> bool:
    """The Ready condition the Service endpoints follow; never for a terminating Pod."""

    if obj.metadata.deletion_timestamp is not None:
        return False
    conditions = getattr(getattr(obj, "status", None), "conditions", None) or []
    return any(c.type == "Ready" and c.status == "True" for c in conditions)


def _daemon_view(kind: DaemonObjectKind, obj: Any) -> DaemonObjectView:
    metadata = obj.metadata
    return DaemonObjectView(
        kind=kind,
        name=str(metadata.name),
        uid=str(metadata.uid),
        claim=(metadata.labels or {}).get(CLAIM_LABEL),
        created_at=_aware(metadata.creation_timestamp),
        phase=getattr(getattr(obj, "status", None), "phase", None) if kind == "Pod" else None,
        ready=kind == "Pod" and _pod_ready(obj),
    )


# Port-forward connects still outstanding, so a hung API server cannot pile up
# threads behind repeated pings (each one fails closed instead).
_PORT_FORWARDS = threading.BoundedSemaphore(8)

# The capacity inventory's three LISTs run here (#5630): three for each of up to
# 16 inventories in flight at once, the default per-worker turn concurrency
# (CURIE_WORKER_MAX_CONCURRENCY). One bounded pool for the process, not one per
# call: threads start lazily and are reused, so ticks do not grow them. A LIST
# still queued when its call ends is cancelled and never issues a request. A
# LIST already reading cannot be interrupted; it finishes in the background on
# its pool thread within the SDK's own timeouts, its result or error is
# discarded, and nothing retries it.
_INVENTORY_LIST_THREADS = 48
_INVENTORY_THREAD_POOL_MAXSIZE = 2
_INVENTORY_POOL = ThreadPoolExecutor(
    max_workers=_INVENTORY_LIST_THREADS, thread_name_prefix="capacity-inventory"
)


def _close_api_clients(clients: list[k8s_client.ApiClient], lock: threading.Lock) -> None:
    with lock:
        pending = list(clients)
        clients.clear()
    for api_client in pending:
        try:
            api_client.close()  # type: ignore[no-untyped-call]
        except Exception:  # noqa: BLE001 - best-effort socket teardown
            pass


def _is_timeout_error(exc: BaseException) -> bool:
    """Whether ``exc`` represents a client-side or transport timeout."""

    if isinstance(exc, (TimeoutError, Urllib3TimeoutError)):
        return True
    if isinstance(exc, MaxRetryError) and isinstance(exc.reason, Urllib3TimeoutError):
        return True
    if isinstance(exc, KubeTransientError) and exc.__cause__ is not None:
        return _is_timeout_error(exc.__cause__)
    return False


def _owner_ref(api_version: str, kind: str, name: str, uid: str) -> dict[str, str]:
    """An ownerReference with no ``controller`` or ``blockOwnerDeletion``."""

    return {"apiVersion": api_version, "kind": kind, "name": name, "uid": uid}


class KubernetesSandboxClient:
    """SandboxClient against a real cluster (kubeconfig or in-cluster auth)."""

    def __init__(
        self,
        namespace: str,
        *,
        kubeconfig: str | None = None,
        configuration: k8s_client.Configuration | None = None,
        api: Any = None,
        core_api: Any = None,
        networking_api: Any = None,
        node_api: Any = None,
        inventory_api_factory: Callable[[], tuple[Any, Any]] | None = None,
    ) -> None:
        injected_apis = any(
            double is not None for double in (api, core_api, networking_api, node_api)
        )
        self._configuration: k8s_client.Configuration | None
        self._api_client: k8s_client.ApiClient | None
        self._api: k8s_client.CustomObjectsApi
        self._core_api: k8s_client.CoreV1Api
        self._networking_api: k8s_client.NetworkingV1Api
        self._node_api: k8s_client.NodeV1Api
        if injected_apis:
            self._configuration = configuration
            self._api_client = None
            self._api = api
            self._core_api = core_api
            self._networking_api = networking_api
            self._node_api = node_api
        else:
            if configuration is None:
                try:
                    k8s_config.load_incluster_config()  # type: ignore[no-untyped-call]
                except k8s_config.ConfigException:
                    k8s_config.load_kube_config(config_file=kubeconfig)  # type: ignore[no-untyped-call]
                configuration = k8s_client.Configuration.get_default_copy()
            # The installed client otherwise inherits urllib3's three retry
            # default. That would multiply every explicit request timeout by four
            # and make the pressure deletion envelope false.
            configuration.retries = 0
            api_client = k8s_client.ApiClient(configuration=configuration)
            self._configuration = configuration
            self._api_client = api_client
            self._api = k8s_client.CustomObjectsApi(api_client)
            self._core_api = k8s_client.CoreV1Api(api_client)
            self._networking_api = k8s_client.NetworkingV1Api(api_client)
            self._node_api = k8s_client.NodeV1Api(api_client)
        self._namespace = namespace
        self._tool_probe_sandboxes: dict[str, str] = {}
        self._runtime_class_cache: dict[str, tuple[float, dict[str, str]]] = {}
        self._runtime_class_cache_lock = threading.Lock()
        self._warm_pool_cache: dict[str, tuple[float, bool]] = {}
        self._warm_pool_cache_lock = threading.Lock()
        self._inventory_thread_local = threading.local()
        self._inventory_clients: list[k8s_client.ApiClient] = []
        self._inventory_clients_lock = threading.Lock()
        self._inventory_finalizer = weakref.finalize(
            self, _close_api_clients, self._inventory_clients, self._inventory_clients_lock
        )
        self._inventory_api_factory: (
            Callable[[], tuple[k8s_client.CustomObjectsApi, k8s_client.CoreV1Api]] | None
        )
        if inventory_api_factory is not None:
            self._inventory_api_factory = inventory_api_factory
        elif not injected_apis:
            self._inventory_api_factory = self._build_thread_inventory_apis
        else:
            self._inventory_api_factory = None

    def close(self) -> None:
        """Close per-thread inventory clients and the main ApiClient, if owned."""

        _close_api_clients(self._inventory_clients, self._inventory_clients_lock)
        self._inventory_thread_local = threading.local()
        if self._api_client is not None:
            self._api_client.close()  # type: ignore[no-untyped-call]

    def _build_thread_inventory_apis(
        self,
    ) -> tuple[k8s_client.CustomObjectsApi, k8s_client.CoreV1Api]:
        """Build a private (CustomObjectsApi, CoreV1Api) for one inventory pool thread.

        Sharing one ``ApiClient`` across the 48-thread ``_INVENTORY_POOL`` causes
        urllib3 connection churn beyond the default ``cpu_count * 5`` pool size
        and concurrent token-refresh mutations on ``Configuration.api_key``.
        Cloning ``self._configuration`` per pool thread lets each worker reuse
        its own keep-alive connections across ticks.
        """

        assert self._configuration is not None
        thread_config = copy.copy(self._configuration)
        if isinstance(self._configuration.api_key, dict):
            thread_config.api_key = dict(self._configuration.api_key)
        if isinstance(self._configuration.api_key_prefix, dict):
            thread_config.api_key_prefix = dict(self._configuration.api_key_prefix)
        thread_config.connection_pool_maxsize = _INVENTORY_THREAD_POOL_MAXSIZE
        api_client = k8s_client.ApiClient(configuration=thread_config)
        with self._inventory_clients_lock:
            self._inventory_clients.append(api_client)
        return (
            k8s_client.CustomObjectsApi(api_client),
            k8s_client.CoreV1Api(api_client),
        )

    def _inventory_apis(self) -> tuple[k8s_client.CustomObjectsApi, k8s_client.CoreV1Api]:
        """Return this inventory pool thread's private (CustomObjectsApi, CoreV1Api)."""

        pair: tuple[k8s_client.CustomObjectsApi, k8s_client.CoreV1Api] | None = getattr(
            self._inventory_thread_local, "apis", None
        )
        if pair is None:
            if self._inventory_api_factory is None:
                raise RuntimeError(
                    "inventory_api_factory is required for capacity_inventory with injected APIs"
                )
            pair = self._inventory_api_factory()
            self._inventory_thread_local.apis = pair
        return pair

    def inspect_tool_probe(self, pool: str, *, deadline: float) -> ProbeSelection:
        template = self._pool_template_name(pool, request_timeout_seconds=_claim_timeout(deadline))
        spec = self._source_template_spec(
            template, request_timeout_seconds=_claim_timeout(deadline)
        )
        return ProbeSelection(
            pool, template, spec, probe_digest([pool, template, spec]), frozenset()
        )

    def create_tool_probe(self, name: str, selection: ProbeSelection, *, deadline: float) -> None:
        """Create a cold claim from the selected image, with no runtime credentials."""
        spec = probe_template(selection, name)
        names = claim_object_names(name)
        labels = {MANAGED_BY_LABEL: MANAGED_BY_VALUE, CLAIM_LABEL: name}
        created = cast(
            dict[str, Any],
            self._api.create_namespaced_custom_object(
                EXT_GROUP,
                EXT_VERSION,
                self._namespace,
                "sandboxtemplates",
                _extension_body(
                    "SandboxTemplate", {"name": names.template, "labels": labels}, spec
                ),
                _request_timeout=_claim_timeout(deadline),
            ),
        )
        owner = _owner_ref(
            f"{EXT_GROUP}/{EXT_VERSION}",
            "SandboxTemplate",
            names.template,
            created["metadata"]["uid"],
        )
        self._api.create_namespaced_custom_object(
            EXT_GROUP,
            EXT_VERSION,
            self._namespace,
            "sandboxwarmpools",
            _extension_body(
                "SandboxWarmPool",
                {"name": names.pool, "labels": labels, "ownerReferences": [owner]},
                {"replicas": 0, "sandboxTemplateRef": {"name": names.template}},
            ),
            _request_timeout=_claim_timeout(deadline),
        )
        self.create_claim(name, pool=names.pool, env={}, labels=labels, deadline=deadline)
        claim = self._get(
            EXT_GROUP,
            EXT_VERSION,
            "sandboxclaims",
            name,
            request_timeout_seconds=_claim_timeout(deadline),
        )
        if claim is None:
            raise ValueError("observation claim disappeared")
        self._api.patch_namespaced_custom_object(
            EXT_GROUP,
            EXT_VERSION,
            self._namespace,
            "sandboxtemplates",
            names.template,
            {
                "metadata": {
                    "ownerReferences": [
                        _owner_ref(
                            f"{EXT_GROUP}/{EXT_VERSION}",
                            "SandboxClaim",
                            name,
                            claim["metadata"]["uid"],
                        )
                    ]
                }
            },
            _request_timeout=_claim_timeout(deadline),
        )

    def read_tool_probe(
        self, sandbox: str, *, deadline: float, probes: tuple[DeclaredProbe, ...] = ()
    ) -> ProbeResult | None:
        """Read only the fixed result and the cluster-reported container identity.

        The declared probes' bounded exit codes ride in the same container's
        output; their stdout and stderr are never read or stored (#6236).
        """
        pod = self._core_api.read_namespaced_pod(
            sandbox, self._namespace, _request_timeout=_claim_timeout(deadline)
        )
        status, spec = pod.status, pod.spec
        if status is None or spec is None:
            return None
        container = next((c for c in status.container_statuses or [] if c.name == "runner"), None)
        if container is None or container.state is None or container.state.terminated is None:
            return None
        if container.state.terminated.exit_code != 0:
            raise ValueError("tool observation failed")
        runner = next(c for c in spec.containers if c.name == "runner")
        security = runner.security_context
        user_id = None if security is None else security.run_as_user
        if user_id is None and spec.security_context is not None:
            user_id = spec.security_context.run_as_user
        if type(user_id) is not int:
            raise ValueError("sandbox user identity unavailable")
        output = self._core_api.read_namespaced_pod_log(
            sandbox,
            self._namespace,
            container="runner",
            limit_bytes=4096,
            _request_timeout=_claim_timeout(deadline),
        )
        if not isinstance(container.image_id, str):
            raise ValueError("runner image identity unavailable")
        present, platform, codes = parse_probe_commands(output, len(probes))
        # The one container is the cluster-reported identity every outcome is
        # verified against; probe outcomes align with the declared probes.
        outcomes = tuple(
            probe_outcome(probe.name, code) for probe, code in zip(probes, codes, strict=True)
        )
        return ProbeResult(
            present, reported_digest(container.image_id), platform, user_id, outcomes
        )

    def delete_tool_probe(self, name: str, *, deadline: float) -> bool:
        if not name.startswith(PROBE_PREFIX):
            raise ValueError("invalid observation claim")
        claim = self.get_claim(name, request_timeout_seconds=_claim_timeout(deadline))
        if claim is not None and claim.sandbox_name is not None:
            self._tool_probe_sandboxes[name] = claim.sandbox_name
        sandbox = self._tool_probe_sandboxes.get(name)
        try:
            self._api.delete_namespaced_custom_object(
                EXT_GROUP,
                EXT_VERSION,
                self._namespace,
                "sandboxclaims",
                name,
                body=k8s_client.V1DeleteOptions(propagation_policy="Foreground"),
                _request_timeout=_claim_timeout(deadline),
            )
        except k8s_client.ApiException as exc:
            if exc.status != 404:
                raise
        self._rollback_delete("sandboxtemplates", claim_object_names(name).template)
        while True:
            claim = self.get_claim(name, request_timeout_seconds=_claim_timeout(deadline))
            pod: Any = None
            if sandbox is not None:
                pod = self._get(
                    CORE_GROUP,
                    CORE_VERSION,
                    "sandboxes",
                    sandbox,
                    request_timeout_seconds=_claim_timeout(deadline),
                )
                if pod is None:
                    try:
                        pod = self._core_api.read_namespaced_pod(
                            sandbox, self._namespace, _request_timeout=_claim_timeout(deadline)
                        )
                    except k8s_client.ApiException as exc:
                        if exc.status != 404:
                            raise
            names = claim_object_names(name)
            template = self._get(
                EXT_GROUP,
                EXT_VERSION,
                "sandboxtemplates",
                names.template,
                request_timeout_seconds=_claim_timeout(deadline),
            )
            pool = self._get(
                EXT_GROUP,
                EXT_VERSION,
                "sandboxwarmpools",
                names.pool,
                request_timeout_seconds=_claim_timeout(deadline),
            )
            if claim is None and pod is None and template is None and pool is None:
                self._tool_probe_sandboxes.pop(name, None)
                return True
            time.sleep(min(0.2, _claim_timeout(deadline)))

    def _resources_pool(
        self,
        pool: str,
        agent_name: str | None,
        runner_resources: dict[str, Any],
        deadline: float,
    ) -> str:
        """Copy the chart template onto a worker-owned pool and return its name.

        The shared template is read and not written. A missing source template
        fails the claim instead of falling back to the chart size.
        """

        if not agent_name:
            raise ValueError("runner resources require an agent name")
        source_name = pool[: -len("-pool")] if pool.endswith("-pool") else pool
        source = self._source_template_spec(
            self._pool_template_name(pool, request_timeout_seconds=_claim_timeout(deadline)),
            request_timeout_seconds=_claim_timeout(deadline),
        )
        templates = {source_name: source}
        warm_pools: dict[str, Any] = {}
        owned_pool = prepare_resources_claim(
            pool, agent_name, runner_resources, templates, warm_pools
        )
        owned_template = owned_pool[: -len("-pool")]
        self._put_extension(
            "sandboxtemplates",
            owned_template,
            "SandboxTemplate",
            templates[owned_template],
            deadline,
        )
        self._put_extension(
            "sandboxwarmpools",
            owned_pool,
            "SandboxWarmPool",
            warm_pools[owned_pool],
            deadline,
        )
        return owned_pool

    def _put_extension(
        self, plural: str, name: str, kind: str, spec: dict[str, Any], deadline: float
    ) -> None:
        body = _extension_body(kind, {"name": name}, spec)
        try:
            self._api.get_namespaced_custom_object(
                EXT_GROUP,
                EXT_VERSION,
                self._namespace,
                plural,
                name,
                _request_timeout=_claim_timeout(deadline),
            )
        except k8s_client.ApiException as exc:
            if exc.status != 404:
                raise
            self._api.create_namespaced_custom_object(
                EXT_GROUP,
                EXT_VERSION,
                self._namespace,
                plural,
                body,
                _request_timeout=_claim_timeout(deadline),
            )
            if plural == "sandboxwarmpools":
                self._invalidate_warm_pool_cache(name)
            return
        self._api.patch_namespaced_custom_object(
            EXT_GROUP,
            EXT_VERSION,
            self._namespace,
            plural,
            name,
            body,
            _request_timeout=_claim_timeout(deadline),
        )
        if plural == "sandboxwarmpools":
            self._invalidate_warm_pool_cache(name)

    def _invalidate_warm_pool_cache(self, name: str) -> None:
        cache: dict[str, tuple[float, bool]] | None = self.__dict__.get("_warm_pool_cache")
        lock: threading.Lock | None = self.__dict__.get("_warm_pool_cache_lock")
        if cache is None or lock is None:
            return
        with lock:
            cache.pop(name, None)

    def _claim_scoped_pool(
        self,
        claim: str,
        pool: str,
        tokens: dict[str, str],
        runner_resources: dict[str, Any] | None,
        deadline: float,
        executor_secret_names: frozenset[str] | None = None,
        executor_withheld: frozenset[str] = frozenset(),
        tool_daemon: ToolDaemonMount | None = None,
        personal_mode: bool = False,
    ) -> tuple[ClaimObjectNames, frozenset[str]]:
        """Write the claim objects; return names and personal credential names.

        The source template is the one ``pool``'s ``sandboxTemplateRef`` names,
        so per-agent connector ``secretKeyRef`` entries (#1488) survive the copy.
        Every refusal (name too long, missing pool or template, no runner
        container, invalid resources) is raised before the first write. The
        Secret and pool are owned by the template, so deleting the template on
        a later failure removes all three.
        """

        names = claim_object_names(claim)
        source_name = self._pool_template_name(
            pool, request_timeout_seconds=_claim_timeout(deadline)
        )
        source_spec = self._source_template_spec(
            source_name, request_timeout_seconds=_claim_timeout(deadline)
        )
        personal_withheld = (
            personal_withheld_names(source_spec) if personal_mode else frozenset()
        )
        spec = claim_template_spec(
            source_spec,
            secret_name=names.secret,
            token_names=sorted(tokens),
            runner_resources=runner_resources,
            claim=claim,
            executor_secret_names=executor_secret_names,
            executor_withheld=executor_withheld,
            tool_daemon=tool_daemon,
            personal_mode=personal_mode,
        )
        labels = {MANAGED_BY_LABEL: MANAGED_BY_VALUE, CLAIM_LABEL: claim}
        try:
            created = cast(
                dict[str, Any],
                self._api.create_namespaced_custom_object(
                    EXT_GROUP,
                    EXT_VERSION,
                    self._namespace,
                    "sandboxtemplates",
                    _extension_body(
                        "SandboxTemplate", {"name": names.template, "labels": labels}, spec
                    ),
                    _request_timeout=_claim_timeout(deadline),
                ),
            )
        except k8s_client.ApiException as exc:
            # Raised with no rollback: a template already at this name is not ours.
            _refuse_name_conflict(exc, f"SandboxTemplate {names.template}")
            raise
        try:
            # No controller or blockOwnerDeletion: either would need
            # ``finalizers`` RBAC the worker is not granted.
            owner = _owner_ref(
                f"{EXT_GROUP}/{EXT_VERSION}",
                "SandboxTemplate",
                names.template,
                created["metadata"]["uid"],
            )
            metadata = {"name": names.secret, "labels": labels, "ownerReferences": [owner]}
            # Token values and daemon client files (ADR 0217) are never logged;
            # ``stringData`` is the only place they are written.
            files = {} if tool_daemon is None else dict(tool_daemon.files)
            self._core_api.create_namespaced_secret(
                self._namespace,
                cast(
                    k8s_client.V1Secret,
                    {
                        "apiVersion": "v1",
                        "kind": "Secret",
                        "type": "Opaque",
                        "metadata": metadata,
                        "stringData": {**tokens, **files},
                    },
                ),
                _request_timeout=_claim_timeout(deadline),
            )
            self._api.create_namespaced_custom_object(
                EXT_GROUP,
                EXT_VERSION,
                self._namespace,
                "sandboxwarmpools",
                _extension_body(
                    "SandboxWarmPool",
                    {**metadata, "name": names.pool},
                    {"replicas": 0, "sandboxTemplateRef": {"name": names.template}},
                ),
                _request_timeout=_claim_timeout(deadline),
            )
        except Exception:
            self._rollback_delete("sandboxtemplates", names.template)
            raise
        return names, personal_withheld

    def _pool_template_name(self, pool: str, *, request_timeout_seconds: float) -> str:
        """The template ``pool``'s ``sandboxTemplateRef`` names; a missing pool refuses."""

        obj = self._get(
            EXT_GROUP,
            EXT_VERSION,
            "sandboxwarmpools",
            pool,
            request_timeout_seconds=request_timeout_seconds,
        )
        if obj is None:
            raise ValueError(f"source pool {pool} is missing")
        ref = (obj.get("spec") or {}).get("sandboxTemplateRef") or {}
        name = ref.get("name")
        if not isinstance(name, str) or not name:
            raise ValueError(f"source pool {pool} names no sandboxTemplateRef")
        return name

    def _source_template_spec(self, name: str, *, request_timeout_seconds: float) -> dict[str, Any]:
        """The spec of source template ``name``; a missing template refuses."""

        obj = self._get(
            EXT_GROUP,
            EXT_VERSION,
            "sandboxtemplates",
            name,
            request_timeout_seconds=request_timeout_seconds,
        )
        if obj is None:
            raise ValueError(f"source template {name} is missing")
        spec: dict[str, Any] = obj.get("spec") or {}
        return spec

    def _runtime_class_overhead(
        self, runtime_class: str, *, request_timeout_seconds: float
    ) -> dict[str, str]:
        """Read-only RuntimeClass podFixed overhead with a short TTL cache.

        Cache attributes are lazily initialized via ``__dict__.setdefault`` so
        test harnesses constructed with ``__new__`` work identically. Only
        successful lookups are cached; errors always retry on the next call.
        """
        cache: dict[str, tuple[float, dict[str, str]]] = self.__dict__.setdefault(
            "_runtime_class_cache", {}
        )
        lock: threading.Lock = self.__dict__.setdefault(
            "_runtime_class_cache_lock", threading.Lock()
        )
        now = time.monotonic()
        with lock:
            entry = cache.get(runtime_class)
            if entry is not None and entry[0] > now:
                return dict(entry[1])
        runtime = _transient_read(
            "runtimeclasses",
            runtime_class,
            lambda: self._node_api.read_runtime_class(
                runtime_class, _request_timeout=request_timeout_seconds
            ),
        )
        overhead = getattr(runtime, "overhead", None)
        pod_fixed = dict(getattr(overhead, "pod_fixed", None) or {})
        with lock:
            cache[runtime_class] = (time.monotonic() + _RUNTIME_CLASS_OVERHEAD_TTL_S, pod_fixed)
        return dict(pod_fixed)

    def _capacity_pod_spec(
        self,
        spec: dict[str, Any],
        *,
        runtime_class_overheads: dict[str, dict[str, str]],
        request_timeout_seconds: float,
    ) -> dict[str, Any]:
        pod = copy.deepcopy(spec)
        runtime_class = pod.get("runtimeClassName")
        if runtime_class and not pod.get("overhead"):
            if runtime_class not in runtime_class_overheads:
                runtime_class_overheads[runtime_class] = self._runtime_class_overhead(
                    runtime_class, request_timeout_seconds=request_timeout_seconds
                )
            pod["overhead"] = dict(runtime_class_overheads[runtime_class])
        return pod

    def _claim_pod_spec(
        self,
        pool: str,
        runner_resources: dict[str, object] | None,
        agent_name: str | None,
        *,
        request_timeout_seconds: float,
    ) -> dict[str, Any]:
        """The pod spec the next claim from ``pool`` would run, read only.

        The source template ``pool`` names plus the override, as the claim
        resolves it. Raises when the template does not resolve.
        """

        source = self._source_template_spec(
            self._pool_template_name(pool, request_timeout_seconds=request_timeout_seconds),
            request_timeout_seconds=request_timeout_seconds,
        )
        if runner_resources is not None:
            if not agent_name:
                raise ValueError("runner resources require an agent name")
            source = claim_resources_spec(source, runner_resources)
        spec: dict[str, Any] = source["podTemplate"]["spec"]
        return spec

    def claim_resources(
        self,
        *,
        pool: str,
        runner_resources: dict[str, object] | None,
        agent_name: str | None,
        executor_secret_names: frozenset[str] | None,
    ) -> dict[str, str]:
        del executor_secret_names
        timeout = 1.0
        return pod_resources(
            self._capacity_pod_spec(
                self._claim_pod_spec(
                    pool, runner_resources, agent_name, request_timeout_seconds=timeout
                ),
                runtime_class_overheads={},
                request_timeout_seconds=timeout,
            )
        )

    def claim_limits(
        self,
        *,
        pool: str,
        runner_resources: dict[str, object] | None,
        agent_name: str | None,
    ) -> DeliveredLimits:
        return spec_limits(
            self._claim_pod_spec(pool, runner_resources, agent_name, request_timeout_seconds=1.0)
        )

    def pod_limits(self, name: str, *, request_timeout_seconds: float) -> DeliveredLimits | None:
        """The limits in the pod's own spec, which a warm pod may hold apart from its template."""

        try:
            pod = self._core_api.read_namespaced_pod(
                name,
                self._namespace,
                _request_timeout=request_timeout_seconds,
            )
        except Exception:  # noqa: BLE001 - an unread pod is an unobserved limit
            return None
        spec = _pod_spec(pod)
        if spec is None:
            return None
        limits = spec_limits(spec)
        uid = getattr(getattr(pod, "metadata", None), "uid", None)
        if isinstance(uid, str) and uid:
            limits = replace(limits, recorded=RecordedPod(uid=uid, spec=spec))
        return limits

    def capacity_inventory(
        self,
        *,
        priority_class: str,
        known_claim_resources: Mapping[str, Mapping[str, str]],
        request_timeout_seconds: float,
    ) -> CapacityInventory:
        started_at = time.monotonic()
        try:
            return self._read_capacity_inventory(
                priority_class=priority_class,
                known_claim_resources=known_claim_resources,
                request_timeout_seconds=request_timeout_seconds,
                started_at=started_at,
            )
        except Exception as exc:
            if _is_timeout_error(exc):
                elapsed = max(0.0, time.monotonic() - started_at)
                logger.warning(
                    "sandbox capacity inventory timed out after %.3fs "
                    "(configured timeout %.3fs, error=%s)",
                    elapsed,
                    request_timeout_seconds,
                    type(exc).__name__,
                )
            raise

    def _read_capacity_inventory(
        self,
        *,
        priority_class: str,
        known_claim_resources: Mapping[str, Mapping[str, str]],
        request_timeout_seconds: float,
        started_at: float,
    ) -> CapacityInventory:
        observed_at = time.time()
        deadline = started_at + request_timeout_seconds

        def budget() -> float:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise TimeoutError("sandbox capacity inventory deadline expired")
            return remaining

        def list_claims() -> list[dict[str, Any]]:
            custom_api, _ = self._inventory_apis()
            return cast(
                dict[str, list[dict[str, Any]]],
                custom_api.list_namespaced_custom_object(
                    EXT_GROUP, EXT_VERSION, self._namespace, "sandboxclaims",
                    _request_timeout=budget(),
                ),
            )["items"]

        def list_sandboxes() -> list[dict[str, Any]]:
            custom_api, _ = self._inventory_apis()
            return cast(
                dict[str, list[dict[str, Any]]],
                custom_api.list_namespaced_custom_object(
                    CORE_GROUP, CORE_VERSION, self._namespace, "sandboxes",
                    _request_timeout=budget(),
                ),
            )["items"]

        def list_pods() -> list[k8s_client.V1Pod]:
            _, core_api = self._inventory_apis()
            try:
                return core_api.list_namespaced_pod(
                    self._namespace, _request_timeout=budget()
                ).items
            except k8s_client.ApiException as exc:
                if exc.status in _TRANSIENT_STATUSES:
                    raise KubeTransientError(f"kube API {exc.status} listing pods") from exc
                raise

        # The three LISTs run concurrently (#5630): issued one after another,
        # three healthy reads were summed against the one total budget, so
        # ordinary API latency failed admission and maintenance. The bound is
        # unchanged (#5296 Decision 3): each LIST still gets the budget
        # remaining when it is issued, and an expired budget raises before any
        # request. The call returns or raises at the first deciding outcome or
        # the deadline, whichever comes first, never later than the sequential
        # code would for the same fault. Results are taken in the fixed order
        # claims, sandboxes, Pods: the first failure whose earlier siblings all
        # succeeded is raised as-is, and a later LIST's failure never preempts
        # an earlier one still in flight. Past the deadline the call raises the
        # same TimeoutError an exhausted budget always has. There is no partial
        # inventory and no retry. On the way out every LIST is cancelled, so
        # one still queued never issues a request; one already reading cannot
        # be interrupted, finishes in the background on its pool thread within
        # the SDK's own timeouts, and its result or error is discarded. Each
        # LIST runs in its own copy of the caller's context, as
        # ``asyncio.to_thread`` would, so context variables set by the caller
        # (the delivery lease, the active span) stay visible to it.
        claims_listed = _INVENTORY_POOL.submit(contextvars.copy_context().run, list_claims)
        sandboxes_listed = _INVENTORY_POOL.submit(
            contextvars.copy_context().run, list_sandboxes
        )
        pods_listed = _INVENTORY_POOL.submit(contextvars.copy_context().run, list_pods)
        listed: tuple[Future[Any], ...] = (claims_listed, sandboxes_listed, pods_listed)
        try:
            while True:
                for future in listed:
                    if not future.done():
                        break
                    future.result()
                else:
                    break
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise TimeoutError("sandbox capacity inventory deadline expired")
                wait(
                    [future for future in listed if not future.done()],
                    timeout=remaining,
                    return_when=FIRST_COMPLETED,
                )
        finally:
            for future in listed:
                future.cancel()
        claims = claims_listed.result()
        sandboxes = sandboxes_listed.result()
        pods = pods_listed.result()
        footprints: dict[str, dict[str, str]] = {}
        claim_names: set[str] = set()
        runtime_class_overheads: dict[str, dict[str, str]] = {}

        def record_footprint(identity: str, footprint: dict[str, str]) -> None:
            previous = footprints.get(identity, {})
            footprints[identity] = {
                key: format(max(Decimal(value), Decimal(previous.get(key, "0"))), "f")
                for key, value in footprint.items()
            }

        owners: dict[str, str | None] = {}
        owners_by_uid: dict[str, str | None] = {}
        owner_modes: dict[str, list[str | None]] = {}
        for sandbox in sandboxes:
            metadata = sandbox["metadata"]
            spec = sandbox.get("spec") or {}
            pod_spec = (spec.get("podTemplate") or {}).get("spec")
            if pod_spec and pod_spec.get("priorityClassName", priority_class) != priority_class:
                continue
            owner = next((
                ref["name"] for ref in metadata.get("ownerReferences", [])
                if ref.get("kind") == "SandboxClaim" and ref.get("uid")
            ), None)
            if owner is None:
                owner = (metadata.get("labels") or {}).get(ADMISSION_CLAIM_LABEL)
            owners[metadata["name"]] = owner
            owners_by_uid[metadata["uid"]] = owner
            if pod_spec:
                footprint = pod_resources(self._capacity_pod_spec(
                    pod_spec, runtime_class_overheads=runtime_class_overheads,
                    request_timeout_seconds=budget(),
                ))
                identity = owner or f"sandbox:{metadata['name']}"
                record_footprint(identity, footprint)
            if owner:
                owner_modes.setdefault(owner, []).append(spec.get("operatingMode"))
        chargeable: dict[str, CapacityPod] = {}
        now = datetime.now(UTC)
        for pod in pods:
            spec = cast(k8s_client.V1PodSpec, pod.spec)
            status = cast(k8s_client.V1PodStatus, pod.status)
            if spec.priority_class_name != priority_class or (
                status.phase == "Succeeded" or status.phase == "Failed"
            ):
                continue
            metadata = cast(k8s_client.V1ObjectMeta, pod.metadata)
            if metadata.deletion_timestamp is not None:
                grace = metadata.deletion_grace_period_seconds
                elapsed = (now - metadata.deletion_timestamp).total_seconds()
                if grace is not None and elapsed > grace:
                    continue
            owner = None
            for ref in metadata.owner_references or []:
                if ref.kind == "Sandbox" and ref.uid in owners_by_uid:
                    owner = owners_by_uid[ref.uid]
                    if owner is None:
                        footprints[f"sandbox:{ref.name}"] = dict.fromkeys(
                            ADMISSION_DIMENSIONS, "0"
                        )
                    break
            if owner is None:
                owner = (metadata.labels or {}).get(ADMISSION_CLAIM_LABEL)
            if not metadata.uid:
                raise ValueError("sandbox capacity Pod has no UID")
            footprint = pod_resources(spec.to_dict())
            chargeable[metadata.uid] = CapacityPod(
                claim_name=owner,
                resources=footprint,
            )
            if owner is not None:
                record_footprint(owner, footprint)
        pool_templates: dict[str, str] = {}
        template_specs: dict[str, dict[str, Any]] = {}
        for claim in claims:
            name = claim["metadata"]["name"]
            if name not in footprints:
                if name in known_claim_resources:
                    footprints[name] = dict(known_claim_resources[name])
                else:
                    pool = claim["spec"]["warmPoolRef"]["name"]
                    if pool not in pool_templates:
                        pool_templates[pool] = self._pool_template_name(
                            pool, request_timeout_seconds=budget()
                        )
                    template = pool_templates[pool]
                    if template not in template_specs:
                        template_specs[template] = self._source_template_spec(
                            template, request_timeout_seconds=budget()
                        )["podTemplate"]["spec"]
                    spec = template_specs[template]
                    if spec.get("priorityClassName", priority_class) != priority_class:
                        continue
                    footprints[name] = pod_resources(self._capacity_pod_spec(
                        spec, runtime_class_overheads=runtime_class_overheads,
                        request_timeout_seconds=budget(),
                    ))
            claim_names.add(name)
        budget()
        return CapacityInventory(
            claims=frozenset(claim_names), sandboxes=owners, pods=chargeable,
            claim_resources=footprints,
            suspended_claims=frozenset(
                owner for owner, modes in owner_modes.items()
                if all(mode == "Suspended" for mode in modes)
            ),
            observed_at=observed_at,
        )

    def read_quota(
        self, quota_name: str, *, request_timeout_seconds: float
    ) -> QuotaStatus:
        quota = _transient_read(
            "resourcequotas",
            quota_name,
            lambda: self._core_api.read_namespaced_resource_quota(
                quota_name, self._namespace, _request_timeout=request_timeout_seconds
            ),
        )
        metadata = cast(k8s_client.V1ObjectMeta, quota.metadata)
        spec = cast(k8s_client.V1ResourceQuotaSpec, quota.spec)
        status = cast(k8s_client.V1ResourceQuotaStatus, quota.status)
        return QuotaStatus(
            name=cast(str, metadata.name),
            namespace=cast(str, metadata.namespace),
            spec_hard=cast(Mapping[str, str], spec.hard),
            status_hard=cast(Mapping[str, str], status.hard),
            status_used=cast(Mapping[str, str], status.used),
        )

    def _rollback_delete(self, plural: str, name: str) -> None:
        """Delete one object a failed claim created; never mask the original error.

        A failed delete is logged by exception class only and left to the
        reaper's per-claim template sweep.
        """

        try:
            self._api.delete_namespaced_custom_object(
                EXT_GROUP,
                EXT_VERSION,
                self._namespace,
                plural,
                name,
                propagation_policy="Background",
                _request_timeout=_CLAIM_PREPARATION_TIMEOUT_S,
            )
        except Exception as exc:  # noqa: BLE001 - a rollback delete is best effort
            if isinstance(exc, k8s_client.ApiException) and exc.status == 404:
                return
            logger.warning(
                "rollback delete of %s %s failed (%s)", plural, name, type(exc).__name__
            )

    # -- SandboxClaim (extensions group) ------------------------------------

    def create_claim(
        self,
        name: str,
        *,
        pool: str,
        env: dict[str, str] | None = None,
        labels: dict[str, str] | None = None,
        deadline: float,
        runner_resources: dict[str, Any] | None = None,
        agent_name: str | None = None,
        executor_secret_names: frozenset[str] | None = None,
        tool_daemon: ToolDaemonMount | None = None,
    ) -> None:
        _claim_timeout(deadline)  # a spent deadline refuses before any write
        env = filter_agent_child_env(env)
        executor = executor_secret_names is not None
        personal_mode = not executor and env.get(MODEL_AUTH_MODE_ENV) == "personal"
        if (labels or {}).get(MODEL_AUTH_MODE_LABEL) == "personal" and not personal_mode:
            # #5378: a claim recorded as one owner's personal runtime boots only
            # from the stripped personal template, never the service pool's.
            raise ValueError("a personal-provenance claim must carry the personal mode env")
        withheld: frozenset[str] = frozenset()
        if executor or personal_mode:
            withheld = executor_withheld_names(env)
        tokens, env = split_claim_tokens(env)
        if executor:
            tokens = {k: v for k, v in tokens.items() if k not in withheld}
        if executor or personal_mode:
            # @spec ACTION-EXECUTOR-5: no model credential, its env-key
            # declaration, or a name that declaration points at reaches an
            # executor runner, by claim or template.
            env = {k: v for k, v in env.items() if k not in withheld}
        if personal_mode:
            env.pop(MODEL_AUTH_MODE_ENV, None)
        # Scoped tokens never ride the value-only claim (#3842): they go to a
        # per-claim Secret read by a per-claim template copy, which also
        # carries any runner resources override. A token-free claim keeps the
        # chart pool or the per-agent resources pool. An executor claim always
        # takes the per-claim path: claim env cannot remove what the pool
        # template carries, so only its own stripped copy can (ACTION-EXECUTOR-5).
        # Personal mode always takes a stripped copy, even without a grant, so
        # the runner cannot inherit the installation's model credential.
        # A Docker-enabled claim takes it too: its daemon client files ride the
        # per-claim Secret, mounted read-only on the runner (ADR 0217).
        claim_template: str | None = None
        if tokens or executor or personal_mode or tool_daemon is not None:
            claim_names, personal_withheld = self._claim_scoped_pool(
                name,
                pool,
                tokens,
                runner_resources,
                deadline,
                executor_secret_names,
                withheld,
                tool_daemon,
                personal_mode=personal_mode,
            )
            if personal_mode:
                env = {k: v for k, v in env.items() if k not in personal_withheld}
            pool = claim_names.pool
            claim_template = claim_names.template
        elif runner_resources is not None:
            pool = self._resources_pool(pool, agent_name, runner_resources, deadline)
        body: dict[str, Any] = {
            "apiVersion": f"{EXT_GROUP}/{EXT_VERSION}",
            "kind": "SandboxClaim",
            "metadata": {
                "name": name,
                "labels": {MANAGED_BY_LABEL: MANAGED_BY_VALUE, **(labels or {})},
            },
            "spec": {
                "warmPoolRef": {"name": pool},
                "additionalPodMetadata": {"labels": {ADMISSION_CLAIM_LABEL: name}},
            },
        }
        if env:
            # Unnamed entries land on the first main container (the runner). The
            # model credential and per-agent connector secrets are deliberately
            # excluded so no secret value is ever persisted in plain text on the
            # claim: the credential reaches the runner via the template's
            # secretKeyRef, and connector secrets are delivered the same way via
            # the per-agent template (#1488). The marker var naming the
            # connector-secret keys is stripped too. Scoped tokens were already
            # split off above and reach the runner through the per-claim
            # Secret (#3842).
            marker = env.get(CONNECTOR_SECRET_KEYS_ENV, "")
            stripped = {
                CREDENTIALS_ENV,
                CONNECTOR_SECRET_KEYS_ENV,
                WORKSPACE_REF_ENV,
                WORKSPACE_SHA256_ENV,
                ATTACHMENTS_REF_ENV,
            }
            stripped.update(k for k in marker.split(",") if k)
            entries: list[dict[str, str]] = [
                {"name": k, "value": v} for k, v in sorted(env.items()) if k not in stripped
            ]
            # The bundle ref must also reach the init containers, which the
            # Overrides policy does not touch without an explicit containerName.
            bundle_ref = env.get(BUNDLE_REF_ENV)
            if bundle_ref is not None:
                for container in BUNDLE_INIT_CONTAINERS:
                    entries.append(
                        {
                            "containerName": container,
                            "name": BUNDLE_REF_ENV,
                            "value": bundle_ref,
                        }
                    )
            # Workspace fetch/extract consumes only the short-lived exact-object
            # reference and digest, plus the trusted origin and repository path
            # it checks the checkout against (ADR 0197). It receives no
            # worker-auth, object-store, or code host credential.
            workspace_ref = env.get(WORKSPACE_REF_ENV)
            if workspace_ref is not None:
                for container in WORKSPACE_INIT_CONTAINERS:
                    for key in WORKSPACE_INIT_ENV:
                        value = env.get(key)
                        if value is not None:
                            entries.append(
                                {"containerName": container, "name": key, "value": value}
                            )
            # The attachment capability reaches ONLY its own init container. An
            # unnamed entry would also hand the presigned URL to the model's own
            # process -- a capability the agent has no need for and, being a
            # plain env var, one it could echo into a channel.
            attachments_ref = env.get(ATTACHMENTS_REF_ENV)
            if attachments_ref is not None:
                for container in ATTACHMENT_INIT_CONTAINERS:
                    entries.append(
                        {
                            "containerName": container,
                            "name": ATTACHMENTS_REF_ENV,
                            "value": attachments_ref,
                        }
                    )
            body["spec"]["env"] = entries
        if claim_template is None:
            try:
                self._api.create_namespaced_custom_object(
                    EXT_GROUP,
                    EXT_VERSION,
                    self._namespace,
                    "sandboxclaims",
                    body,
                    _request_timeout=_claim_timeout(deadline),
                )
            except k8s_client.ApiException as exc:
                _refuse_name_conflict(exc, f"SandboxClaim {name}")
                raise
            return
        claim_created = False
        try:
            created = cast(
                dict[str, Any],
                self._api.create_namespaced_custom_object(
                    EXT_GROUP,
                    EXT_VERSION,
                    self._namespace,
                    "sandboxclaims",
                    body,
                    _request_timeout=_claim_timeout(deadline),
                ),
            )
            claim_created = True
            # Hand the template (and through it the Secret and pool) to the
            # claim, so garbage collection removes all three when the claim
            # goes by any path. Until this lands only the reaper's template
            # sweep covers them.
            owner = _owner_ref(
                f"{EXT_GROUP}/{EXT_VERSION}", "SandboxClaim", name, created["metadata"]["uid"]
            )
            self._api.patch_namespaced_custom_object(
                EXT_GROUP,
                EXT_VERSION,
                self._namespace,
                "sandboxtemplates",
                claim_template,
                {"metadata": {"ownerReferences": [owner]}},
                _request_timeout=_claim_timeout(deadline),
            )
        except Exception as exc:
            if claim_created:
                self._rollback_delete("sandboxclaims", name)
            self._rollback_delete("sandboxtemplates", claim_template)
            if not claim_created:
                _refuse_name_conflict(exc, f"SandboxClaim {name}")
            raise

    def get_claim(self, name: str, *, request_timeout_seconds: float) -> ClaimView | None:
        obj = self._get(
            EXT_GROUP,
            EXT_VERSION,
            "sandboxclaims",
            name,
            request_timeout_seconds=request_timeout_seconds,
        )
        return _claim_view(obj) if obj is not None else None

    def delete_claim(self, name: str, *, request_timeout_seconds: float) -> None:
        try:
            self._api.delete_namespaced_custom_object(
                EXT_GROUP,
                EXT_VERSION,
                self._namespace,
                "sandboxclaims",
                name,
                _request_timeout=request_timeout_seconds,
            )
        except k8s_client.ApiException as exc:
            if exc.status != 404:
                raise

    def list_claims(
        self, *, label_selector: str, request_timeout_seconds: float | None = None
    ) -> list[ClaimView]:
        bound: dict[str, Any] = (
            {} if request_timeout_seconds is None else {"_request_timeout": request_timeout_seconds}
        )
        result = cast(
            dict[str, Any],
            self._api.list_namespaced_custom_object(
                EXT_GROUP,
                EXT_VERSION,
                self._namespace,
                "sandboxclaims",
                label_selector=label_selector,
                **bound,
            ),
        )
        return [_claim_view(item) for item in result.get("items", [])]

    def reap_claim_templates(self, *, keep: set[str], created_before: datetime) -> list[str]:
        """Delete per-claim templates whose claim is gone; return their names.

        Only templates this substrate labelled for a claim are candidates, never
        the chart's. A template whose claim is in ``keep``, that is not older
        than ``created_before``, or whose age is unreadable is spared, the same
        fail-safe direction as claim reaping. Deleting one removes its token
        Secret and pool by ownerReference; a 404 means garbage collection got
        there first and counts as deleted.
        """

        result = cast(
            dict[str, Any],
            self._api.list_namespaced_custom_object(
                EXT_GROUP,
                EXT_VERSION,
                self._namespace,
                "sandboxtemplates",
                label_selector=f"{MANAGED_BY_LABEL}={MANAGED_BY_VALUE},{CLAIM_LABEL}",
            ),
        )
        deleted: list[str] = []
        for item in result.get("items", []):
            metadata = item.get("metadata") or {}
            name = metadata.get("name")
            claim = (metadata.get("labels") or {}).get(CLAIM_LABEL)
            created_at = _parse_timestamp(metadata.get("creationTimestamp"))
            if (
                not name
                or not claim
                or claim in keep
                or created_at is None
                or created_at >= created_before
            ):
                continue
            # The claim inventory behind ``keep`` predates this sweep, so a
            # create_claim that finished since then has a live claim missing
            # from it. Re-read that one claim; only a 404 proves it is gone.
            try:
                live = self.get_claim(claim, request_timeout_seconds=_CLAIM_PREPARATION_TIMEOUT_S)
            except Exception as exc:  # noqa: BLE001 - an unreadable claim is spared
                logger.warning(
                    "claim recheck for template %s failed (%s); sparing it",
                    name,
                    type(exc).__name__,
                )
                continue
            if live is not None:
                continue
            try:
                self._api.delete_namespaced_custom_object(
                    EXT_GROUP,
                    EXT_VERSION,
                    self._namespace,
                    "sandboxtemplates",
                    name,
                    propagation_policy="Background",
                )
            except k8s_client.ApiException as exc:
                if exc.status != 404:
                    raise
            deleted.append(name)
        return deleted

    # -- Sandbox (core group) ------------------------------------------------

    def warm_pool_exists(self, name: str) -> bool:
        """Whether this namespace already has the named SandboxWarmPool.

        A missing pool is false. Any other API error propagates so the caller
        can keep today's pool choice instead of failing the claim. Successful
        reads (both present and 404-missing) are cached for a short TTL; API
        errors are never cached so recovery is immediate.
        """

        cache: dict[str, tuple[float, bool]] = self.__dict__.setdefault(
            "_warm_pool_cache", {}
        )
        lock: threading.Lock = self.__dict__.setdefault(
            "_warm_pool_cache_lock", threading.Lock()
        )
        now = time.monotonic()
        with lock:
            entry = cache.get(name)
            if entry is not None and entry[0] > now:
                return entry[1]
        try:
            self._api.get_namespaced_custom_object(
                EXT_GROUP,
                EXT_VERSION,
                self._namespace,
                "sandboxwarmpools",
                name,
                _request_timeout=5,
            )
        except k8s_client.ApiException as exc:
            if exc.status == 404:
                with lock:
                    cache[name] = (time.monotonic() + _WARM_POOL_MISSING_TTL_S, False)
                return False
            raise
        with lock:
            cache[name] = (time.monotonic() + _WARM_POOL_EXISTS_TTL_S, True)
        return True

    def get_sandbox(self, name: str, *, request_timeout_seconds: float) -> SandboxView | None:
        obj = self._get(
            CORE_GROUP,
            CORE_VERSION,
            "sandboxes",
            name,
            request_timeout_seconds=request_timeout_seconds,
        )
        return _sandbox_view(obj) if obj is not None else None

    def quota_has_headroom(
        self,
        rejection: QuotaRejection,
        *,
        request_timeout_seconds: float,
    ) -> bool:
        if not quota_rejection_is_valid(rejection):
            return False
        try:
            quota = self._core_api.read_namespaced_resource_quota(
                rejection.quota_name,
                self._namespace,
                _request_timeout=request_timeout_seconds,
            )
        except Exception:  # noqa: BLE001 - unreadable quota state fails closed
            return False

        metadata = getattr(quota, "metadata", None)
        spec = getattr(quota, "spec", None)
        status = getattr(quota, "status", None)
        if (
            getattr(metadata, "name", None) != rejection.quota_name
            or getattr(metadata, "namespace", None) != self._namespace
        ):
            return False
        return quota_has_live_headroom(
            rejection,
            spec_hard=getattr(spec, "hard", None),
            status_hard=getattr(status, "hard", None),
            status_used=getattr(status, "used", None),
        )

    def pod_unschedulable(self, name: str, *, request_timeout_seconds: float) -> str | None:
        try:
            pod = self._core_api.read_namespaced_pod(
                name,
                self._namespace,
                _request_timeout=request_timeout_seconds,
            )
        except Exception:  # noqa: BLE001 - unknown pod state keeps the claim timeout
            return None
        status = getattr(pod, "status", None)
        for condition in getattr(status, "conditions", None) or []:
            if (
                getattr(condition, "type", None) == "PodScheduled"
                and getattr(condition, "status", None) == "False"
                and getattr(condition, "reason", None) == "Unschedulable"
            ):
                message = getattr(condition, "message", None)
                return message if isinstance(message, str) and message else "Unschedulable"
        return None

    def pod_log_tail(self, name: str, *, request_timeout_seconds: float) -> str | None:
        """Read the runner's last 8 KB, preferring its terminated instance."""

        deadline = time.monotonic() + request_timeout_seconds
        for previous in (True, False):
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return None
            response: Any = None
            try:
                response = self._core_api.read_namespaced_pod_log(
                    name,
                    self._namespace,
                    container="runner",
                    previous=previous,
                    tail_lines=200,
                    limit_bytes=8192,
                    _preload_content=False,
                    _request_timeout=remaining,
                )
                data = getattr(response, "data", response)
                if isinstance(data, bytes):
                    return data.decode("utf-8", errors="replace")
                return str(data)
            except k8s_client.ApiException as exc:
                if previous and exc.status == 400:
                    continue
                return None
            except Exception:  # noqa: BLE001 - diagnosis is best effort
                return None
            finally:
                for method_name in ("close", "release_conn"):
                    try:
                        method = getattr(response, method_name, None)
                        if callable(method):
                            method()
                    except Exception:  # noqa: BLE001 - response cleanup is best effort
                        pass
        return None

    def pod_termination(
        self,
        name: str,
        *,
        since: datetime,
        request_timeout_seconds: float,
        recorded: RecordedPod | None = None,
    ) -> SandboxTermination | None:
        """Read exact pod state and a bounded set of its events within one budget."""

        deadline = time.monotonic() + request_timeout_seconds
        pod: Any = None
        # A 404 is positive evidence the pod was deleted: the stream was
        # established against it. A 403 or a timeout proves nothing.
        pod_missing = False
        try:
            pod = self._core_api.read_namespaced_pod(
                name,
                self._namespace,
                _request_timeout=max(0.001, deadline - time.monotonic()),
            )
        except k8s_client.ApiException as exc:
            pod_missing = exc.status == 404
        except Exception:  # noqa: BLE001 - diagnosis is best effort
            pass
        # The recorded pod's own Evicted events, read first: once the pod is
        # gone or replaced they are the only evidence that names a limit.
        evictions: Any = None
        if recorded is not None and recorded.uid and time.monotonic() < deadline:
            # A name's events list oldest first and a replacement shares the
            # name, so the kubelet's Evicted event can sit past any first page
            # of the generic list below. This list holds only that event.
            try:
                evictions = self._core_api.list_namespaced_event(
                    self._namespace,
                    field_selector=(
                        f"involvedObject.kind=Pod,involvedObject.name={name},"
                        f"involvedObject.uid={recorded.uid},reason=Evicted"
                    ),
                    limit=10,
                    _request_timeout=max(0.001, deadline - time.monotonic()),
                )
            except Exception:  # noqa: BLE001 - an unread event is no evidence
                evictions = None
        events: Any = None
        if time.monotonic() < deadline:
            try:
                events = self._core_api.list_namespaced_event(
                    self._namespace,
                    field_selector=f"involvedObject.kind=Pod,involvedObject.name={name}",
                    limit=20,
                    _request_timeout=max(0.001, deadline - time.monotonic()),
                )
            except Exception:  # noqa: BLE001 - pod state still provides evidence
                events = None
        # since is taken after the original pod was serving, and creation
        # timestamps truncate to the second, so a pod created at or after it is
        # a controller replacement. Its status and events describe another pod;
        # only an eviction event bound to the recorded pod still names a limit.
        if pod is not None and _recent(
            getattr(getattr(pod, "metadata", None), "creation_timestamp", None), since=since
        ):
            bound = _bound_storage_eviction(
                evictions, pod_name=name, recorded=recorded, since=since
            )
            if bound is not None:
                return bound
            return SandboxTermination("Deleted", "replaced by a new pod with the same name")
        result = self._status_or_event_termination(
            pod, events, name=name, since=since, pod_missing=pod_missing
        )
        # A pod status that itself identified something always wins. Otherwise
        # an Evicted event bound to the UID and limit this worker recorded at
        # start identifies the storage exhaustion the vanished, unreadable or
        # not yet terminal pod no longer shows.
        if result is None or (
            result.reason in {"Evicted", "Deleted"} and result.exhaustion is None
        ):
            pod_uid = getattr(getattr(pod, "metadata", None), "uid", None)
            bound = _bound_storage_eviction(
                evictions,
                pod_name=name,
                recorded=recorded,
                since=since,
                pod=pod if recorded is not None and pod_uid == recorded.uid else None,
            )
            if bound is not None:
                if result is not None and result.exit_code is not None:
                    return replace(bound, exit_code=result.exit_code)
                return bound
        return result

    @staticmethod
    def _status_or_event_termination(
        pod: Any, events: Any, *, name: str, since: datetime, pod_missing: bool
    ) -> SandboxTermination | None:
        """The pod's own status, with its events supplying only a reason and text."""

        status_termination = _pod_termination(pod, since=since) if pod is not None else None
        if status_termination is not None:
            status_termination = replace(
                status_termination,
                exhaustion=_pod_exhaustion(pod, status_termination.reason),
            )
        pod_uid = getattr(getattr(pod, "metadata", None), "uid", None)
        event_termination = (
            None
            if events is None
            else _event_termination(events, pod_name=name, pod_uid=pod_uid, since=since, pod=pod)
        )
        if status_termination is not None and status_termination.reason not in {
            "Failed",
            "Terminated",
            "Error",
        }:
            return status_termination
        if event_termination is not None and (
            event_termination.reason == "Evicted" or pod is None or status_termination is not None
        ):
            if status_termination is not None and status_termination.exit_code is not None:
                # Only the pod's own status identifies an exhaustion; the
                # event chosen for its text never does.
                return replace(
                    event_termination,
                    exit_code=status_termination.exit_code,
                    exhaustion=status_termination.exhaustion,
                )
            if status_termination is not None:
                return replace(event_termination, exhaustion=status_termination.exhaustion)
            return event_termination
        if pod_missing:
            return SandboxTermination("Deleted")
        return status_termination

    def set_sandbox_mode(self, name: str, mode: OperatingMode) -> None:
        self._api.patch_namespaced_custom_object(
            CORE_GROUP,
            CORE_VERSION,
            self._namespace,
            "sandboxes",
            name,
            {"spec": {"operatingMode": mode}},
        )

    # -- tool daemon objects (ADR 0217) ----------------------------------------

    def _daemon_api(self, kind: DaemonObjectKind, verb: str) -> Any:
        api = self._networking_api if kind == "NetworkPolicy" else self._core_api
        plural = {"Pod": "pod", "Service": "service", "Secret": "secret"}.get(
            kind, "network_policy"
        )
        return getattr(api, f"{verb}_namespaced_{plural}")

    def create_daemon_object(
        self, namespace: str, manifest: Mapping[str, Any], *, request_timeout_seconds: float
    ) -> str:
        kind: DaemonObjectKind = manifest["kind"]
        try:
            created = self._daemon_api(kind, "create")(
                namespace, dict(manifest), _request_timeout=request_timeout_seconds
            )
        except k8s_client.ApiException as exc:
            _refuse_name_conflict(exc, f"{kind} {manifest['metadata']['name']} in {namespace}")
            raise
        return str(created.metadata.uid)

    def list_daemon_objects(
        self,
        namespace: str,
        kind: ListableDaemonKind,
        *,
        label_selector: str,
        request_timeout_seconds: float,
    ) -> list[DaemonObjectView]:
        result = self._daemon_api(kind, "list")(
            namespace, label_selector=label_selector, _request_timeout=request_timeout_seconds
        )
        return [_daemon_view(kind, item) for item in result.items or []]

    def delete_daemon_object(
        self,
        namespace: str,
        kind: DaemonObjectKind,
        name: str,
        *,
        uid: str,
        request_timeout_seconds: float,
    ) -> None:
        options = k8s_client.V1DeleteOptions(
            propagation_policy="Background", preconditions=k8s_client.V1Preconditions(uid=uid)
        )
        try:
            self._daemon_api(kind, "delete")(
                name, namespace, body=options, _request_timeout=request_timeout_seconds
            )
        except k8s_client.ApiException as exc:
            # Absent, or replaced since it was observed (the uid precondition's
            # 409): either way not ours to delete.
            if exc.status not in (404, 409):
                raise

    def get_daemon_pod(
        self, namespace: str, name: str, *, request_timeout_seconds: float
    ) -> DaemonObjectView | None:
        try:
            pod = self._core_api.read_namespaced_pod(
                name, namespace, _request_timeout=request_timeout_seconds
            )
        except k8s_client.ApiException as exc:
            if exc.status == 404:
                return None
            if exc.status in _TRANSIENT_STATUSES:
                raise KubeTransientError(f"kube API {exc.status} reading pod {name}") from exc
            raise
        except Urllib3HTTPError as exc:
            raise KubeTransientError(f"kube API transport error reading pod {name}") from exc
        return _daemon_view("Pod", pod)

    @contextmanager
    def open_daemon_stream(
        self, namespace: str, pod: str, port: int, *, timeout_seconds: float
    ) -> Iterator[socket.socket]:
        """A byte stream to ``pod:port`` through an API port-forward.

        ``portforward`` patches its ApiClient for the call's duration, so each
        stream gets a fresh one. Its websocket connect has no timeout, so it
        runs on a daemon thread waited on for ``timeout_seconds``; a connect
        that finishes after the caller gave up closes what it produced.
        """

        if not _PORT_FORWARDS.acquire(blocking=False):
            raise SandboxError("too many tool daemon port-forwards are still connecting")
        deadline = time.monotonic() + timeout_seconds
        api_client = k8s_client.ApiClient(configuration=self._configuration)
        lock = threading.Lock()
        done = threading.Event()
        state: dict[str, Any] = {}

        def connect() -> None:
            forward: Any = None
            error: Exception | None = None
            try:
                connector = k8s_client.CoreV1Api(api_client).connect_get_namespaced_pod_portforward
                forward = portforward(connector, pod, namespace, ports=str(port))
            except Exception as exc:  # noqa: BLE001 - handed to the waiting caller
                error = exc
            finally:
                _PORT_FORWARDS.release()
            with lock:
                abandoned = state.setdefault("abandoned", False)
                state.update(forward=forward, error=error)
            done.set()
            if abandoned:
                if forward is not None:
                    forward.close()
                api_client.close()  # type: ignore[no-untyped-call]

        threading.Thread(target=connect, name=f"daemon-portforward-{pod}", daemon=True).start()
        done.wait(timeout_seconds)
        with lock:
            connected = "error" in state
            state.setdefault("abandoned", True)
        if not connected:
            raise SandboxError(f"port-forward to {pod} did not connect within {timeout_seconds}s")
        forward = state["forward"]
        if forward is None:
            api_client.close()  # type: ignore[no-untyped-call]
            error = state["error"]
            raise SandboxError(f"port-forward to {pod} failed ({type(error).__name__})") from error
        sock: socket.socket | None = None
        try:
            sock = socket.socket(fileno=forward.socket(port).detach())
            sock.settimeout(max(0.001, deadline - time.monotonic()))
            yield sock
        finally:
            if sock is not None:
                sock.close()
            forward.close()
            api_client.close()  # type: ignore[no-untyped-call]

    # -- helpers --------------------------------------------------------------

    def _get(
        self,
        group: str,
        version: str,
        plural: str,
        name: str,
        *,
        request_timeout_seconds: float,
    ) -> dict[str, Any] | None:
        try:
            obj = self._api.get_namespaced_custom_object(
                group,
                version,
                self._namespace,
                plural,
                name,
                _request_timeout=request_timeout_seconds,
            )
        except k8s_client.ApiException as exc:
            if exc.status == 404:
                return None
            if exc.status in _TRANSIENT_STATUSES:
                raise KubeTransientError(f"kube API {exc.status} reading {plural}/{name}") from exc
            raise
        except Urllib3HTTPError as exc:
            # With retries=0 a read timeout or dropped connection surfaces as a
            # raw urllib3 error; typed here so it is a SandboxError (#4181).
            raise KubeTransientError(
                f"kube API transport error reading {plural}/{name}: {type(exc).__name__}"
            ) from exc
        return dict(cast(dict[str, Any], obj))
