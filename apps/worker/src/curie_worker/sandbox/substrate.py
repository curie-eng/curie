"""The sandbox lifecycle substrate: claim, route, suspend/resume, reap.

The one-live-session-per-thread routing rule (detailed-architecture section 2)
is implemented here as: the affinity store maps ``thread_key`` to exactly one
claim; ``claim()`` returns the existing live binding or creates one from the
warm pool; a lost creation race is resolved by deleting the loser's claim and
adopting the winner's. F1 (the worker kernel) composes these primitives; it
never touches Kubernetes directly.

Cold-restart rehydrate design (ADR-0003, PT-1 finding: suspend/resume is a cold
pod restart, the live process never survives): ``suspend()`` records the
caller-supplied history ref on the route; ``resume()`` retires the suspended
claim and creates a NEW claim whose per-claim env injects
``CURIE_HISTORY_REF`` (and the original ``CURIE_SESSION_ID``), so the
replacement runner boots rehydrating from stored history rather than assuming
process or cache warmth. The runner resolves the ref to the thread's transcript
namespace on the durable state store and replays the prior turns as a boot-time
system-prompt preamble; the ref is a harness-agnostic state-store URL, not an SDK
resume id (ADR-0029 superseded that framing). Producing the ref -- the thread's
transcript key -- is the caller's job.
"""

from __future__ import annotations

import asyncio
import hashlib
import logging
import secrets
import threading
import time
import uuid
from collections import OrderedDict
from collections.abc import Callable, Iterator, Mapping
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import TYPE_CHECKING, Any, Literal

from aci_protocol import BootEnv
from curie_telemetry import operation_span, record_metric
from curie_telemetry.redact import redact_text
from opentelemetry.trace import SpanKind, StatusCode
from urllib3.exceptions import MaxRetryError
from urllib3.exceptions import TimeoutError as HTTPTimeoutError

from ..binding import (
    BUNDLE_REF_ENV,
    CONNECTOR_CALLER_TOKEN_ENV,
    HISTORY_TOKEN_ENV,
    MAX_TURNS_ENV,
    RUNNER_TOKEN_ENV,
    SANDBOX_TOKEN_TTL_SECONDS,
    boot_token_facts,
    caller_requester_facts,
)
from ..workitem_dispatch import ResourceGate, TerminationObservation
from . import tool_daemon
from .affinity import AffinityStore
from .docker import DockerSandboxClient
from .k8s import KubernetesSandboxClient
from .quota import admission_quota_headroom, resource_vector
from .static import StaticPoolSandboxClient
from .tool_probe import (
    PROBE_PREFIX,
    DeclaredProbe,
    ProbeResult,
    ProbeSelection,
    pinned_runner_digest,
)
from .types import (
    AGENT_LABEL,
    EXECUTOR_THREAD_KEY_PREFIX,
    MANAGED_BY_LABEL,
    MANAGED_BY_VALUE,
    OWNER_PRINCIPAL_LABEL,
    THREAD_HASH_LABEL,
    TURN_PROGRESS_ELIGIBILITY_ENV,
    AdmissionRejection,
    AdmissionReservation,
    AdmissionUnavailableError,
    CapacityExhaustedError,
    CapacityInventory,
    CapacityRejection,
    ClaimNameConflict,
    ClaimProvenance,
    ClaimTimeoutError,
    ClaimView,
    DeliveredLimits,
    KubeTransientError,
    MissingAgentPoolError,
    NoRouteError,
    OwnerBusy,
    PersonalCreate,
    PersonalModeUnsupported,
    PressureCandidate,
    PressureScanResult,
    ProvenanceMismatch,
    QuotaRejection,
    RecordedPod,
    RepoRunnerPoolRefused,
    RouteChangedError,
    RouteRecord,
    RouteState,
    SandboxClient,
    SandboxHandle,
    SandboxTermination,
    SandboxView,
    SubstrateConfig,
    SuspendedThreadError,
    UnschedulableClaimError,
    WorkItemRouteOwner,
    agent_warm_pool_name,
    claim_warm_pool,
    has_connector_secrets,
    is_executor_thread_key,
    provenance_admits,
    repo_runner_entry,
)

if TYPE_CHECKING:
    from ..repo_runner_pools import RepoRunnerPool
    from .daemon_config import ToolDaemonConfig

# The resume overlay writes these into the replacement claim's per-claim env, and
# the runner reads them out of the same boot contract -- same consumer, so both
# are named from the ONE declaration in ``aci_protocol.BootEnv`` (#488, ADR-0049)
# rather than retyped. A local literal would drift silently on a rename: the
# replacement sandbox boots and answers, having quietly lost its history.
HISTORY_ENV = BootEnv.env_key("history_ref")
SESSION_ENV = BootEnv.env_key("session_id")

logger = logging.getLogger(__name__)

# Leeway added to ``claim_timeout_seconds`` before the reaper will treat an
# unrouted claim as litter. Deliberately generous, for four reasons that all
# push the measured age HIGHER than the true age, which is the direction that
# reaps a live claim early:
#
# 1. Kubernetes serializes ``creationTimestamp`` at whole-second granularity,
#    so a claim can read up to 1s older than it is.
# 2. Nothing keeps the worker's clock and the API server's clock in sync;
#    single-digit seconds of skew is routine, more on a loaded CI node, which
#    is exactly where this race fires.
# 3. ``claim_timeout_seconds`` does not start until _claim_fresh arms its
#    deadline, and ``create_claim`` returns before that with NO request
#    timeout on the underlying API call, so the claim already exists (and
#    already looks reapable) for the whole create-call latency first.
# 4. The put_if_absent race-resolution tail runs affinity reads and
#    ``get_sandbox`` calls, also with no request timeout, AFTER the deadline
#    has passed and therefore entirely outside the budget.
#
# The margin is what absorbs 3 and 4, which nothing else bounds today. Adding
# request timeouts to the Kubernetes calls is a separate change, not this one.
#
# The asymmetry is why the number is padded rather than tuned, and it is the
# reason not to "optimize" it toward zero: overshooting costs at most 30 extra
# seconds of claim retention against a 3600s route TTL (under 1% of worst-case
# litter lifetime, zero steady-state cost), while undershooting kills a live
# sandbox under a blocked turn. A stall that exceeds even this margin does not
# lose data: the claim is reaped, the creator's route then points at a gone
# sandbox, and the next claim() takes the existing _evict_stale path, which
# drops the stale route and rebinds. Slow turn, not corruption.
REAP_GRACE_MARGIN_SECONDS = 30.0
_CONTROL_REQUEST_TIMEOUT_S = 5.0
# After its first poll, a wait loop sends no further poll with less than this
# left before its deadline: a sub-second request timeout cannot get an answer
# from a loaded apiserver and only produces a misleading kube API error in place
# of the real timeout (#4181). The first poll is exempt, so a claim budget an
# operator configured below this floor still gets one look at the claim.
_MIN_POLL_BUDGET_S = 0.5
_GONE_READ_TIMEOUT_S = 1.0
_POD_TERMINATION_TIMEOUT_S = 2.0
_POD_LIMITS_TIMEOUT_S = 2.0
# Runner pod identities kept for termination diagnosis (#5427); one per live sandbox.
_RECORDED_PODS_CAP = 1024
# The gate dimensions whose current limit is a sandbox template fact.
_SUBSTRATE_GATE_DIMENSIONS = frozenset({"memory", "ephemeral_storage", "scratch"})
_probe_monotonic = time.monotonic


def _poll_sleeps(config: SubstrateConfig) -> Iterator[float]:
    """Yield the successive sleep lengths for ONE substrate wait loop.

    The first ``poll_fast_polls`` sleeps are the configured interval, so the
    warm-pool fast path polls exactly as often as the old fixed loop did; after
    that each sleep grows by ``poll_backoff_factor`` up to the cap. The result
    is that a cold boot costs tens of ``get_claim``/``get_sandbox`` calls rather
    than hundreds, without making a warm bind any slower to notice.

    Each wait loop takes its own generator, so the serviceFQDN phase restarts at
    the fast interval: it begins the moment the claim binds, which is exactly
    when the sandbox address is about to appear, and inheriting the bind phase's
    backed-off interval would add half a second to every cold claim.

    The generator is deliberately clock-free. Bounding a sleep by the shared
    deadline is the caller's job, because only the caller knows the deadline.
    """

    interval = config.poll_interval_seconds
    cap = max(config.poll_interval_max_seconds, config.poll_interval_seconds)
    for _ in range(max(0, config.poll_fast_polls)):
        yield interval
    while True:
        interval = min(interval * config.poll_backoff_factor, cap)
        yield interval


def _inventory_unavailable(exc: BaseException) -> bool:
    """Whether ``exc`` means the admission inventory could not be read in time.

    A transport failure, a 5xx, or the bounded read budget running out leaves
    the inventory incomplete rather than wrong. Admission turns this into
    ``AdmissionUnavailableError`` (a durable wait), and maintenance reports it
    as ``inventory-unavailable``; any other error stays its own failure.
    """

    if isinstance(exc, (TimeoutError, HTTPTimeoutError, KubeTransientError)):
        return True
    return isinstance(exc, MaxRetryError) and isinstance(exc.reason, HTTPTimeoutError)


def _sandbox_attributes(operation: str, outcome: str) -> dict[str, str]:
    return {
        "service.name": "curie-worker",
        "operation": operation,
        "outcome": outcome,
    }


def _refuse_executor_key(thread_key: str, operation: str) -> None:
    """Refuse an executor route on a path that cannot strip its template."""

    if is_executor_thread_key(thread_key):
        raise ValueError(
            f"{operation} refuses an {EXECUTOR_THREAD_KEY_PREFIX!r} route; an executor "
            "sandbox is claimed fresh and released, never carried over"
        )


def _refuse_unsecreted_repo_claim(
    runner: RepoRunnerPool | None,
    env: Mapping[str, str] | None,
    agent_name: str | None,
    connector_secret_pools: frozenset[str],
) -> None:
    """Refuse a connector-secret claim a repository pool cannot serve (#2943).

    The repository pool's template must carry the agent's connector secrets
    (rendered per agent and digest, ADR 0216 d5); the values are stripped from
    the claim env, so an agent without a secret pool is refused, as is an
    unnamed one, before any credential is minted or anything is written.
    """

    if runner is None:
        return
    if has_connector_secrets(env) and (not agent_name or agent_name not in connector_secret_pools):
        raise MissingAgentPoolError(agent_name or "(unnamed)", runner.pool)


def _record_inventory(*, active: float, suspended: float) -> None:
    # Both inventories intentionally use one fixed series each. Lifecycle
    # operation labels belong on curie.sandbox.lifecycle; putting claim/release
    # on a state gauge creates several stale last-value series whose sum cannot
    # represent the current inventory.
    attributes = _sandbox_attributes("observe", "observed")
    record_metric("curie.sandbox.active", active, attributes=attributes)
    record_metric("curie.sandbox.suspended", suspended, attributes=attributes)


class SandboxSubstrate:
    """Provision, route, and reap runner sandboxes for conversation threads."""

    def __init__(
        self,
        k8s: SandboxClient,
        affinity: AffinityStore,
        config: SubstrateConfig,
    ) -> None:
        self._k8s = k8s
        self._affinity = affinity
        self._config = config
        self._boot_credential_revoker: Callable[[str, str], bool] | None = None
        self._boot_credential_minter: Callable[[Mapping[str, str]], dict[str, str]] | None = None
        self._pending_tool_probe: str | None = None
        # The runner pod identity read at start, by sandbox name, with the
        # claim it was read under. Bounded: the oldest record is dropped first.
        self._recorded_pods: OrderedDict[str, tuple[str, RecordedPod]] = OrderedDict()
        self._recorded_pods_lock = threading.Lock()

    def set_boot_credential_revoker(self, revoker: Callable[[str, str], bool]) -> None:
        """Report a released boot credential. The kernel wires the API call."""

        self._boot_credential_revoker = revoker

    def set_boot_credential_minter(
        self, minter: Callable[[Mapping[str, str]], dict[str, str]]
    ) -> None:
        """Give each new claim its own boot credential. The kernel wires the signer.

        A retry claims again from the env whose credential the failed claim
        already released, and the API refuses a released credential.
        """

        self._boot_credential_minter = minter

    @staticmethod
    def _capacity_contains(inventory: CapacityInventory, name: str) -> bool:
        return (
            name in inventory.claims
            or name in inventory.sandboxes.values()
            or any(pod.claim_name == name for pod in inventory.pods.values())
        )

    def _admission_inventory(
        self,
        *,
        known_claim_resources: Mapping[str, Mapping[str, str]],
        timeout: float | None = None,
    ) -> CapacityInventory:
        config = self._config.admission
        assert config is not None
        configured = self._config.capacity_inventory_timeout_seconds
        request_timeout = configured if timeout is None else min(configured, timeout)
        return self._k8s.capacity_inventory(
            priority_class=config.priority_class,
            known_claim_resources=known_claim_resources,
            request_timeout_seconds=request_timeout,
        )

    def _reconcile_admission(self, *, deadline: float | None = None) -> CapacityInventory:
        config = self._config.admission
        assert config is not None
        namespace = self._config.namespace
        entries = self._affinity.admission_entries(namespace, config.quota_name)
        inventory_timeout = self._config.capacity_inventory_timeout_seconds

        def read() -> CapacityInventory:
            remaining = inventory_timeout if deadline is None else deadline - time.monotonic()
            if remaining <= 0:
                raise TimeoutError("sandbox admission reconciliation deadline expired")
            return self._admission_inventory(
                known_claim_resources={name: row.resources for name, row in entries.items()},
                timeout=remaining,
            )

        inventory = read()
        grace = self._config.claim_timeout_seconds + REAP_GRACE_MARGIN_SECONDS
        for name, row in entries.items():
            if inventory.observed_at <= row.updated_at:
                continue
            present = self._capacity_contains(inventory, name)
            if row.state == "bound":
                if not present:
                    self._affinity.admission_update(namespace, config.quota_name, name, row, None)
                continue
            if row.state != "retiring":
                if inventory.observed_at - row.updated_at < grace:
                    continue
                retiring = replace(row, state="retiring", updated_at=time.time())
                if not self._affinity.admission_update(
                    namespace, config.quota_name, name, row, retiring
                ):
                    continue
                row = retiring
            if present or inventory.observed_at <= row.updated_at:
                try:
                    remaining = 1.0 if deadline is None else deadline - time.monotonic()
                    if remaining <= 0:
                        raise TimeoutError("sandbox admission reconciliation deadline expired")
                    self._retire_claim(name, request_timeout_seconds=min(1.0, remaining))
                except Exception as exc:  # noqa: BLE001 - uncertain deletion stays charged
                    logger.warning(
                        "sandbox admission retirement unconfirmed (%s)", type(exc).__name__
                    )
                    continue
                inventory = read()
            if (
                inventory.observed_at > row.updated_at
                and not self._capacity_contains(inventory, name)
            ):
                self._affinity.admission_update(namespace, config.quota_name, name, row, None)
        return inventory

    def _refuse_admission(self, rejection: AdmissionRejection) -> None:
        logger.warning(
            "sandbox admission refused evidence_type=admission "
            "quota=%s requested=%s used=%s hard=%s",
            rejection.quota_name, rejection.requested, rejection.used, rejection.hard,
            extra={"evidence_type": "admission"},
        )
        raise CapacityExhaustedError(rejection)

    def _evaluate_admission(
        self,
        name: str,
        *,
        operation: Literal["reserve", "inspect"],
        pool: str,
        runner_resources: dict[str, Any] | None,
        agent_name: str | None,
        executor_secret_names: frozenset[str] | None,
    ) -> AdmissionReservation | None:
        config = self._config.admission
        if config is None:
            return None
        try:
            requested = resource_vector(self._k8s.claim_resources(
                pool=pool, runner_resources=runner_resources, agent_name=agent_name,
                executor_secret_names=executor_secret_names,
            ))
            if set(requested) != set(config.hard):
                raise ValueError("sandbox admission footprint is incomplete")
            inventory = self._reconcile_admission()
            quota = self._k8s.read_quota(config.quota_name, request_timeout_seconds=1.0)
        except Exception as exc:
            if not _inventory_unavailable(exc):
                raise
            raise AdmissionUnavailableError("sandbox admission inventory unavailable") from exc
        live_headroom = admission_quota_headroom(config, self._config.namespace, requested, quota)
        hard = resource_vector(config.hard)
        if config.ceiling == 0:
            self._refuse_admission(AdmissionRejection(
                config.quota_name, requested, dict.fromkeys(hard, "0"), {**hard, "pods": "0"}
            ))
        if not live_headroom:
            self._refuse_admission(AdmissionRejection(
                config.quota_name, requested, quota.status_used, hard
            ))
        now = time.time()
        reservation = AdmissionReservation(
            state="preparing",
            resources=requested,
            owner_token=secrets.token_hex(16) if operation == "reserve" else "",
            created_at=now,
            updated_at=now,
        )
        accepted, used = self._affinity.reserve_admission(
            self._config.namespace,
            config.quota_name,
            name,
            reservation,
            hard,
            inventory,
            operation=operation,
        )
        if not accepted:
            self._refuse_admission(AdmissionRejection(config.quota_name, requested, used, hard))
        return reservation if operation == "reserve" else None

    def _advance_admission(
        self, name: str, row: AdmissionReservation | None, state: Literal["submitted", "bound"]
    ) -> AdmissionReservation | None:
        if row is None:
            return None
        config = self._config.admission
        assert config is not None
        updated = replace(row, state=state, updated_at=time.time())
        if not self._affinity.admission_update(
            self._config.namespace, config.quota_name, name, row, updated
        ):
            raise RouteChangedError("sandbox admission creator lost ownership")
        return updated

    def _remember_claim_credential(self, claim_name: str, env: Mapping[str, str] | None) -> None:
        token = None
        if env is not None:
            token = env.get(HISTORY_TOKEN_ENV) or env.get(BootEnv.env_key("state_token"))
        agent, cred, _exp = boot_token_facts(token)
        if agent and cred:
            self._affinity.remember_claim_credential(
                claim_name, agent, cred, ttl_s=SANDBOX_TOKEN_TTL_SECONDS
            )

    def _report_boot_credential(
        self,
        *,
        claim_name: str | None = None,
        handle: SandboxHandle | None = None,
        env: Mapping[str, str] | None = None,
    ) -> None:
        """Report the boot credential, and keep the record until the API accepts it.

        A missing revoker leaves the record so a later reap can retry once the
        worker is wired. A failed report does the same. Expiry of the record
        matches the longest a token can still be valid.
        """

        agent: str | None = None
        cred: str | None = None
        stored: tuple[str, str] | None = None
        if claim_name is not None:
            stored = self._affinity.claim_credential(claim_name)
            if stored is not None:
                agent, cred = stored
        if not agent or not cred:
            if handle is not None and handle.state_credential_id and handle.state_credential_agent:
                agent, cred = handle.state_credential_agent, handle.state_credential_id
            else:
                token = None
                if env is not None:
                    token = env.get(HISTORY_TOKEN_ENV) or env.get(BootEnv.env_key("state_token"))
                agent, cred, _exp = boot_token_facts(token)
        if agent and cred and claim_name is not None and stored is None:
            self._affinity.remember_claim_credential(
                claim_name, agent, cred, ttl_s=SANDBOX_TOKEN_TTL_SECONDS
            )
        if not agent or not cred:
            return
        if claim_name is not None:
            self._affinity.mark_claim_credential_retiring(
                claim_name, ttl_s=SANDBOX_TOKEN_TTL_SECONDS
            )
        revoker = self._boot_credential_revoker
        if revoker is None:
            return
        try:
            accepted = revoker(agent, cred) is True
        except Exception:  # noqa: BLE001 - the record stays for a later retry
            logger.warning("could not report sandbox credential %s as released", cred)
            accepted = False
        if accepted and claim_name is not None:
            self._affinity.forget_claim_credential(claim_name)

    def _retire_claim(
        self,
        name: str,
        *,
        request_timeout_seconds: float,
        handle: SandboxHandle | None = None,
        env: Mapping[str, str] | None = None,
        daemon: bool = True,
    ) -> None:
        """Revoke the boot credential, delete the claim, then retire its daemon.

        Every claim delete uses this. An admission reservation under ``name`` is
        marked retiring first. The daemon (ADR 0217) is retired even when
        the claim delete raised, with its own ``request_timeout_seconds`` budget
        so a delete that timed out cannot starve it, and the claim's error is the
        one raised. ``daemon=False`` is a caller that retires the daemon itself.
        """

        try:
            admission = self._config.admission
            if admission is not None:
                row = self._affinity.admission_entries(
                    self._config.namespace, admission.quota_name
                ).get(name)
                if row is not None and row.state != "retiring":
                    self._affinity.admission_update(
                        self._config.namespace, admission.quota_name, name, row,
                        replace(row, state="retiring", updated_at=time.time()),
                    )
            self._report_boot_credential(claim_name=name, handle=handle, env=env)
            self._k8s.delete_claim(name, request_timeout_seconds=request_timeout_seconds)
        except Exception:
            if daemon:
                deadline = time.monotonic() + request_timeout_seconds
                self._retire_daemon_quietly(name, handle, deadline)
            raise
        if daemon:
            self._retire_daemon(name, handle, time.monotonic() + request_timeout_seconds)

    def _daemon_configs(self) -> dict[str, ToolDaemonConfig]:
        """The configured tool daemons by namespace; none on the Docker substrate."""

        if isinstance(self._k8s, DockerSandboxClient):
            return {}
        return {
            entry.daemon.namespace: entry.daemon
            for entry in self._config.repo_runner_pools.values()
            if entry.docker and entry.daemon is not None
        }

    def _retire_daemon(self, name: str, handle: SandboxHandle | None, deadline: float) -> None:
        """Delete claim ``name``'s daemon objects, then forget its marker and credential.

        A claim has a daemon when its handle says so or, without one, when the
        Valkey marker does; an unreadable marker means no explicit call, and
        the orphan sweep remains the backstop.
        """

        configs = self._daemon_configs()
        if not configs:
            return
        try:
            namespace = self._affinity.daemon_namespace(name)
        except Exception as exc:  # noqa: BLE001 - unknown, the sweep covers it
            logger.warning("tool daemon marker of %s unreadable (%s)", name, type(exc).__name__)
            namespace = None
        if namespace is None and handle is not None and handle.runner_docker:
            found = repo_runner_entry(handle.workspace_repo, self._config.repo_runner_pools)
            daemon = None if found is None else found[1].daemon
            namespace = None if daemon is None else daemon.namespace
        config = None if namespace is None else configs.get(namespace)
        if config is None:
            return
        tool_daemon.retire(self._k8s, config, name, deadline=deadline)
        self._affinity.forget_daemon(name)

    def _retire_daemon_quietly(
        self, name: str, handle: SandboxHandle | None, deadline: float
    ) -> None:
        """``_retire_daemon`` beside a primary error the caller re-raises."""

        try:
            self._retire_daemon(name, handle, deadline)
        except Exception as exc:  # noqa: BLE001 - the primary error wins
            logger.warning("tool daemon of claim %s not retired (%s)", name, type(exc).__name__)

    def _retire_claim_quietly(
        self,
        name: str,
        *,
        handle: SandboxHandle | None = None,
        env: Mapping[str, str] | None = None,
        daemon: bool = True,
    ) -> None:
        """``_retire_claim`` beside a primary error the caller re-raises."""

        try:
            self._retire_claim(
                name,
                request_timeout_seconds=_CONTROL_REQUEST_TIMEOUT_S,
                handle=handle,
                env=env,
                daemon=daemon,
            )
        except Exception as exc:  # noqa: BLE001 - the primary error wins
            logger.warning("claim %s not retired (%s)", name, type(exc).__name__)

    def _retry_unreported_credentials(self) -> None:
        """Reap retries a report whose claim is already gone."""

        for claim_name, _agent, _cred in self._affinity.iter_claim_credentials():
            if not self._affinity.claim_credential_retiring(claim_name):
                continue
            try:
                still_there = self._k8s.get_claim(
                    claim_name, request_timeout_seconds=_CONTROL_REQUEST_TIMEOUT_S
                )
            except Exception:  # noqa: BLE001 - a lookup failure is not proof the claim is gone
                logger.warning(
                    "could not look up claim %s while retrying its credential", claim_name
                )
                continue
            if still_there is None:
                self._report_boot_credential(claim_name=claim_name)

    def pod_termination(
        self, handle: SandboxHandle, *, since: datetime
    ) -> SandboxTermination | None:
        """Read one bounded, substrate neutral diagnosis for a dropped stream."""

        if handle.namespace != self._config.namespace:
            return None
        with self._recorded_pods_lock:
            entry = self._recorded_pods.get(handle.sandbox_name)
        recorded = entry[1] if entry is not None and entry[0] == handle.claim_name else None
        return self._k8s.pod_termination(
            handle.sandbox_name,
            since=since,
            request_timeout_seconds=_POD_TERMINATION_TIMEOUT_S,
            recorded=recorded,
        )

    def _record_pod(self, handle: SandboxHandle, recorded: RecordedPod | None) -> None:
        with self._recorded_pods_lock:
            self._recorded_pods.pop(handle.sandbox_name, None)
            if recorded is None:
                return
            self._recorded_pods[handle.sandbox_name] = (handle.claim_name, recorded)
            while len(self._recorded_pods) > _RECORDED_PODS_CAP:
                self._recorded_pods.popitem(last=False)

    def delivered_limits(self, handle: SandboxHandle, *, max_turns: int | None) -> DeliveredLimits:
        """The limits ``handle``'s runtime was actually given (ADR 0269, #5427).

        Read from the created pod, never from desired configuration. An
        unreadable pod reports every substrate limit as unobserved, which can
        never release a later gate. ``max_turns`` is what the runtime booted with.
        """

        observed: DeliveredLimits | None = None
        if handle.namespace == self._config.namespace:
            try:
                observed = self._k8s.pod_limits(
                    handle.sandbox_name, request_timeout_seconds=_POD_LIMITS_TIMEOUT_S
                )
            except Exception as exc:  # noqa: BLE001 - an unread limit is unobserved
                logger.warning("delivered limits unreadable (%s)", type(exc).__name__)
            self._record_pod(handle, None if observed is None else observed.recorded)
        if observed is None:
            return DeliveredLimits(
                memory_bytes=None,
                ephemeral_storage_bytes=None,
                scratch_bytes={},
                max_turns=max_turns,
            )
        # The recorded pod stays behind the seam; the caller gets limits only.
        return replace(observed, max_turns=max_turns, recorded=None)

    def resource_gate_readiness(
        self,
        gate: ResourceGate,
        *,
        env: Mapping[str, str] | None,
        workspace_repo: str | None,
        agent_name: str | None,
        runner_resources: dict[str, Any] | None,
    ) -> int | None:
        """The current limit for ``gate``'s dimension when a claim could deliver it, else None.

        Creates nothing. The pool is the one a claim would select, and the limit
        is that pool's template plus the override, resolved as a claim resolves
        it. With admission configured, the resolved footprint must also fit the
        configured hard ceiling, each quantity at most its hard value. That is
        not live headroom: a full quota is a capacity wait at claim time. A
        template that does not resolve, or a scratch volume it does not
        declare, is None. Runner refusals raise as they do at claim.
        """

        if gate.dimension not in _SUBSTRATE_GATE_DIMENSIONS:
            raise ValueError(f"{gate.dimension} is not a sandbox limit")
        _runner, pool = self.select_runner(
            workspace_repo=workspace_repo, env=env, agent_name=agent_name
        )
        admission = self._config.admission
        try:
            limits = self._k8s.claim_limits(
                pool=pool, runner_resources=runner_resources, agent_name=agent_name
            )
            if admission is not None:
                requested = resource_vector(
                    self._k8s.claim_resources(
                        pool=pool,
                        runner_resources=runner_resources,
                        agent_name=agent_name,
                        executor_secret_names=None,
                    )
                )
                hard = resource_vector(admission.hard)
                if set(requested) != set(hard) or any(
                    Decimal(requested[key]) > Decimal(hard[key]) for key in hard
                ):
                    return None
        except Exception as exc:  # noqa: BLE001 - an unresolved template is not ready
            logger.info("resource gate template unresolved (%s)", type(exc).__name__)
            return None
        if gate.dimension == "memory":
            return limits.memory_bytes
        if gate.dimension == "ephemeral_storage":
            return limits.ephemeral_storage_bytes
        return limits.scratch_bytes.get(gate.volume) if gate.volume is not None else None

    def predecessor_absent(self, thread_key: str, claim_name: str) -> bool:
        """Fence a failed predecessor's runtime before its successor claims (ADR 0269).

        Releases ``claim_name`` only while the thread's route names it, then
        confirms the claim object is gone and no route names it. Anything short
        of that, including an unreadable claim, is False.
        """

        try:
            # A release waits, bounded, for the claim and its sandbox to go.
            self.release_if_claim(thread_key, claim_name, wait_gone=True)
            record = self._affinity.get(thread_key)
            if record is not None and record.handle.claim_name == claim_name:
                return False
            return (
                self._k8s.get_claim(claim_name, request_timeout_seconds=_CONTROL_REQUEST_TIMEOUT_S)
                is None
            )
        except Exception as exc:  # noqa: BLE001 - unconfirmed absence is presence
            logger.info("predecessor runtime absence unconfirmed (%s)", type(exc).__name__)
            return False

    # -- claim / lookup -------------------------------------------------------

    def claim(
        self,
        thread_key: str,
        *,
        env: dict[str, str] | None = None,
        agent_name: str | None = None,
        workspace_repo: str | None = None,
        workspace_materialized_head: str | None = None,
        publication_visible_outcome_revision: int = 0,
        fresh_only: bool = False,
        runner_resources: dict[str, Any] | None = None,
        caller_run: str | None = None,
        executor_secret_names: frozenset[str] | None = None,
        personal: PersonalCreate | None = None,
    ) -> SandboxHandle:
        """Return the thread's live sandbox, claiming a warm one if needed.

        ``env`` is per-claim env injection (the resume path uses it for the
        history ref); the fast path passes none so the claim binds a pre-warmed
        generic sandbox. ``agent_name`` selects the per-agent warm pool when
        connector secrets are marked on ``env`` (#1488).

        ``fresh_only`` is for callers whose ``env`` must reach the runner that
        serves the turn (attachment staging, #2739): a live running route, or
        a concurrent winner of the route race, raises ``RouteChangedError``
        instead of being reused. Suspended routes still raise
        ``SuspendedThreadError``.

        ``executor_secret_names`` marks an executor claim (@spec
        ACTION-EXECUTOR-5): ``None`` is an ordinary claim, a set (possibly
        empty) names the connector secrets the target connector's headers
        expand, and the claim runs from a stripped per-claim template. It must
        agree with the ``action-exec:`` thread key prefix, which is what
        pressure filtering keys on; a mismatch raises ``ValueError`` before any
        route read or Kubernetes write.

        ``personal`` makes this a personal owner's claim (#5378, ADR 0268): a
        live route is reused only when it recorded exactly the same owner
        provenance and its claim still binds a ready sandbox, and otherwise
        (including unknown provenance) it is retired under the owner slot,
        observed gone, and replaced. Without it a route that booted with a
        personal grant is never reused either, so no mode crosses.
        """

        if (executor_secret_names is not None) != is_executor_thread_key(thread_key):
            raise ValueError(
                "executor_secret_names must be given exactly for an "
                f"{EXECUTOR_THREAD_KEY_PREFIX!r} thread key"
            )
        started = time.monotonic()
        handle: SandboxHandle | None = None
        error: Exception | None = None
        outcome = "failed"
        with operation_span(
            "curie.sandbox.claim",
            kind=SpanKind.INTERNAL,
            attributes={"service.name": "curie-worker", "operation": "claim"},
        ) as span:
            try:
                # A named repository's refusal is decided before any existing
                # route is evicted, so a refusal leaves the thread as it was.
                preflight = self._preflight_repo_runner(workspace_repo, env, agent_name)
                record = self._affinity.get(thread_key)
                predecessors: tuple[SandboxHandle, ...] = ()
                if record is not None:
                    if record.state is RouteState.SUSPENDED:
                        raise SuspendedThreadError(thread_key)
                    sandbox = self._k8s.get_sandbox(
                        record.handle.sandbox_name,
                        request_timeout_seconds=_CONTROL_REQUEST_TIMEOUT_S,
                    )
                    # A refusal raised by the policy check propagates with the
                    # route untouched: a refusal is a decision, not a fault.
                    if (
                        sandbox is not None
                        and sandbox.operating_mode == "Running"
                        and provenance_admits(
                            None if personal is None else personal.provenance, record.handle
                        )
                        and self._route_matches_runner(
                            record.handle,
                            workspace_repo,
                            agent_name=agent_name,
                            desired=preflight,
                        )
                        # ``adopt`` leaves a stale personal route for this
                        # create, so a personal reuse applies adopt's test too.
                        and (
                            personal is None or (sandbox.ready and self._claim_binds(record.handle))
                        )
                    ):
                        if fresh_only:
                            raise RouteChangedError(thread_key)
                        self._affinity.touch(thread_key, self._config.route_ttl_seconds)
                        handle = record.handle
                        outcome = "reused"
                    elif personal is not None:
                        # #5378: kept, and retired under the owner slot and
                        # observed gone (claim and sandbox) before the create.
                        predecessors = (record.handle,)
                    else:
                        # A stopped sandbox, a runner image its repository's
                        # policy no longer names (ADR 0216), or a runtime that
                        # booted for another owner, generation or mode (#5378).
                        # Never hand back a stale route or let it win the fresh claim.
                        self._evict_stale(thread_key, record)
                if handle is None:
                    handle = self._claim_fresh(
                        thread_key,
                        env=env,
                        state=RouteState.LIVE,
                        agent_name=agent_name,
                        workspace_repo=workspace_repo,
                        workspace_materialized_head=workspace_materialized_head,
                        publication_visible_outcome_revision=(publication_visible_outcome_revision),
                        fresh_only=fresh_only,
                        runner_resources=runner_resources,
                        caller_run=caller_run,
                        executor_secret_names=executor_secret_names,
                        repo_runner=preflight,
                        personal=personal,
                        predecessors=predecessors,
                    )
                    outcome = "claimed"
            except Exception as exc:  # noqa: BLE001 - existing broad catch retained
                error = exc
                if hasattr(span, "set_status"):
                    span.set_status(StatusCode.ERROR)
                span.add_event(
                    "sandbox.claim.failed",
                    {"outcome": "failed", "error.class": type(exc).__name__},
                )
            else:
                span.add_event("sandbox.claim.completed", {"outcome": outcome})

        attributes = _sandbox_attributes("claim", outcome)
        record_metric("curie.sandbox.lifecycle", attributes=attributes)
        record_metric(
            "curie.sandbox.claim.duration",
            max(0.0, time.monotonic() - started),
            attributes=attributes,
        )
        if error is not None:
            raise error
        assert handle is not None
        return handle

    def lookup(self, thread_key: str) -> SandboxHandle | None:
        """The thread's live handle, or None (no route, suspended, or the
        cluster-side sandbox is gone/not ready)."""

        record = self._affinity.get(thread_key)
        if record is None or record.state is not RouteState.LIVE:
            return None
        sandbox = self._k8s.get_sandbox(
            record.handle.sandbox_name,
            request_timeout_seconds=_CONTROL_REQUEST_TIMEOUT_S,
        )
        if sandbox is None or sandbox.operating_mode != "Running":
            return None
        return record.handle

    def bind_work_item(
        self, thread_key: str, claim_name: str, owner: WorkItemRouteOwner
    ) -> None:
        """Record a delivery's adoption while its caller holds the thread lock."""

        record = self._affinity.get(thread_key)
        if record is None or record.handle.claim_name != claim_name:
            raise RouteChangedError(thread_key)
        if not self._affinity.replace_if_generation(
            thread_key,
            expected_claim=claim_name,
            expected_generation=record.handle.generation,
            record=replace(record, work_item_owner=owner),
            ttl_seconds=self._config.route_ttl_seconds,
        ):
            raise RouteChangedError(thread_key)

    def owns_work_item_claim(
        self, thread_key: str, claim_name: str, owner: WorkItemRouteOwner
    ) -> bool:
        """Compare the route's claim and delivery identity under the thread lock."""

        record = self._affinity.get(thread_key)
        return (
            record is not None
            and record.handle.claim_name == claim_name
            and record.work_item_owner == owner
        )

    def touch_live(self, thread_key: str, claim_name: str) -> bool:
        """Refresh the route TTL while a turn streams on ``claim_name`` (#3188).

        Only a LIVE route that still names ``claim_name`` is refreshed: a
        suspended route keeps its own longer TTL, and a route a handoff replaced
        belongs to someone else. Returns whether the TTL was refreshed.
        """

        return self._affinity.touch_if_live_claim(
            thread_key, claim_name, self._config.route_ttl_seconds
        )

    @property
    def claim_timeout_seconds(self) -> float:
        """The fresh claim budget the pressure path must reserve for its retry."""

        return self._config.claim_timeout_seconds

    @property
    def namespace(self) -> str:
        """The only namespace whose routes this substrate may reclaim."""

        return self._config.namespace

    async def pressure_candidates(
        self, *, max_pages: int, max_records: int, deadline: float
    ) -> PressureScanResult:
        """Return a complete, namespace local pressure inventory."""

        result = await self._affinity.pressure_candidates(
            max_pages=max_pages,
            max_records=max_records,
            deadline=deadline,
        )
        if result.outcome != "complete":
            return result
        # Executor routes never reach the kernel's reclamation (@spec
        # ACTION-EXECUTOR-5): the loop releases its own sandbox on every path.
        candidates = tuple(
            candidate
            for candidate in result.candidates
            if candidate.record.handle.namespace == self._config.namespace
            and not is_executor_thread_key(candidate.thread_key)
        )
        if isinstance(self._k8s, StaticPoolSandboxClient):
            candidates = await asyncio.to_thread(self._static_pressure_candidates, candidates)
        return PressureScanResult(candidates, "complete")

    def _static_pressure_candidates(
        self, candidates: tuple[PressureCandidate, ...]
    ) -> tuple[PressureCandidate, ...]:
        """Only idle routes in an exhausted static pool can make room there.

        Static capacity is per pool (a per-agent shell set), unlike a
        namespace quota, so retiring a route of a pool with free shells would
        cost that thread its warm runner and free nothing anyone waits for.
        """

        assert isinstance(self._k8s, StaticPoolSandboxClient)
        exhausted = self._k8s.exhausted_pools()
        return tuple(
            candidate
            for candidate in candidates
            if self._k8s.claim_pool(candidate.record.handle.claim_name) in exhausted
        )

    async def pressure_get(self, thread_key: str) -> RouteRecord | None:
        """Reread one candidate on the bounded pressure connection."""

        return await self._affinity.pressure_get(thread_key)

    async def detach_if_unchanged(
        self,
        thread_key: str,
        *,
        expected_claim: str,
        expected_generation: int,
        expected_expires_at_ms: int,
        lock_key: str,
        lock_token: str,
    ) -> bool:
        """Detach one exact route while its distributed victim lock is owned."""

        return await self._affinity.detach_if_unchanged(
            thread_key,
            expected_claim=expected_claim,
            expected_generation=expected_generation,
            expected_expires_at_ms=expected_expires_at_ms,
            lock_key=lock_key,
            lock_token=lock_token,
        )

    def workspace_repository(self, thread_key: str) -> str | None:
        """The persisted workspace repository for any route state on a thread."""

        record = self._affinity.get(thread_key)
        return None if record is None else record.handle.workspace_repo

    def adopt(
        self, thread_key: str, *, provenance: ClaimProvenance | None = None
    ) -> SandboxHandle | None:
        """Adopt an existing ready live route without ever creating one.

        This is the workspace-safe route primitive: callers can distinguish a
        reusable sandbox from every state that needs a freshly prepared
        workspace reference without a ``lookup()`` then ``claim()`` gap.  A
        suspended route is preserved for ``resume()``; a live route whose
        claim or sandbox is stale or unready is evicted so a subsequent fresh
        claim cannot accidentally inherit it.

        A ready route that did not record ``provenance`` exactly (#5378; for
        None, one that booted with a personal grant) is not adopted: None, so
        the caller replaces it through a fresh claim, which retires it. A
        personal request (``provenance`` given) evicts nothing here either:
        its create retires a stale route under the owner slot and observes it
        gone first, since a claim deleted here can vanish from the owner's
        claim inventory while its sandbox still runs.
        """

        record = self._affinity.get(thread_key)
        if record is None or record.state is not RouteState.LIVE:
            return None

        stale = not self._claim_binds(record.handle)
        if not stale:
            sandbox = self._k8s.get_sandbox(
                record.handle.sandbox_name,
                request_timeout_seconds=_CONTROL_REQUEST_TIMEOUT_S,
            )
            stale = sandbox is None or not sandbox.ready or sandbox.operating_mode != "Running"
        # A runner whose image its repository's entry no longer names is
        # retired, so the caller's fresh claim boots the current one (ADR 0216).
        if stale or not self._route_matches_runner(record.handle, None):
            if provenance is None:
                self._evict_stale(thread_key, record)
            return None

        if not provenance_admits(provenance, record.handle):
            return None

        if not self._affinity.touch(thread_key, self._config.route_ttl_seconds):
            return None
        return record.handle

    def handoff(
        self,
        thread_key: str,
        *,
        expected: SandboxHandle,
        env: dict[str, str],
        workspace_repo: str | None,
        workspace_materialized_head: str | None = None,
        publication_visible_outcome_revision: int = 0,
        agent_name: str | None = None,
        validate_candidate: Callable[[SandboxHandle], None] | None = None,
        runner_resources: dict[str, Any] | None = None,
        caller_run: str | None = None,
        personal: PersonalCreate | None = None,
    ) -> SandboxHandle:
        """Cold create a runner, then CAS it over one retained route.

        The old route remains authoritative while the candidate binds. Losing
        the claim+generation fence deletes only the unexposed candidate. After
        a successful swap the old claim is cleanup-only; a failed deletion is
        intentionally recoverable by the ordinary orphan reaper.

        An executor route is refused with ``ValueError`` before any write: its
        replacement would boot from the unstripped pool template (@spec
        ACTION-EXECUTOR-5).

        A personal handoff (#5378) is retire-then-create instead: the owner has
        one native process slot, so ``_claim_fresh`` deletes the retained claim
        and observes it gone before the candidate is created. The route still
        names the old claim until the CAS below.

        Only a runtime of this request's own provenance hands on its session
        and history (#5378). Any other one (another owner, generation or mode,
        or unknown provenance) is replaced by a new session identity, as
        ``claim()`` replaces it.
        """

        _refuse_executor_key(thread_key, "handoff")
        inherits = provenance_admits(None if personal is None else personal.provenance, expected)
        boot = dict(env)
        if inherits:
            boot[SESSION_ENV] = expected.session_id
            if expected.history_ref is not None:
                boot[HISTORY_ENV] = expected.history_ref
        candidate = self._claim_fresh(
            thread_key,
            env=boot,
            state=RouteState.LIVE,
            session_id=expected.session_id if inherits else None,
            history_ref=expected.history_ref if inherits else None,
            agent_name=agent_name,
            workspace_repo=workspace_repo,
            workspace_materialized_head=workspace_materialized_head,
            publication_visible_outcome_revision=publication_visible_outcome_revision,
            generation=expected.generation + 1,
            publish=False,
            runner_resources=runner_resources,
            caller_run=caller_run,
            personal=personal,
        )
        try:
            if validate_candidate is not None:
                validate_candidate(candidate)
        except Exception:
            # The candidate is ready but still unrouted. Refusal retires only
            # that unexposed claim; the old route remains authoritative until
            # the generation CAS below succeeds.
            self._retire_claim_quietly(candidate.claim_name, handle=candidate)
            raise
        record = RouteRecord(handle=candidate, state=RouteState.LIVE)
        if not self._affinity.replace_if_generation(
            thread_key,
            expected_claim=expected.claim_name,
            expected_generation=expected.generation,
            record=record,
            ttl_seconds=self._config.route_ttl_seconds,
        ):
            self._retire_claim(
                candidate.claim_name,
                request_timeout_seconds=_CONTROL_REQUEST_TIMEOUT_S,
                handle=candidate,
            )
            raise NoRouteError(f"late handoff lost its route fence for {thread_key}")
        try:
            self._retire_claim(
                expected.claim_name,
                request_timeout_seconds=_CONTROL_REQUEST_TIMEOUT_S,
                handle=expected,
            )
        except Exception:  # noqa: BLE001 - route already swapped; reaper owns cleanup
            logger.exception("late handoff left old claim for orphan reaping")
        return candidate

    # -- suspend / resume -------------------------------------------------------

    def suspend(self, thread_key: str, *, history_ref: str | None) -> None:
        """Suspend the thread's sandbox and record the rehydrate ref.

        The pod is deleted by the controller (PT-1: suspend is pod deletion);
        the route flips to SUSPENDED with the longer TTL so ``resume()`` can
        rebuild session state later.
        """

        error: Exception | None = None
        record: RouteRecord | None = None
        with operation_span(
            "curie.sandbox.suspend",
            kind=SpanKind.INTERNAL,
            attributes={"service.name": "curie-worker", "operation": "suspend"},
        ) as span:
            try:
                record = self._affinity.get(thread_key)
                if record is None:
                    raise NoRouteError(thread_key)
                # A suspended route keeps its claim but not its daemon (ADR 0217);
                # resume provisions a fresh one with the replacement claim.
                # The retirement budget starts once the patch returns or raises.
                try:
                    self._k8s.set_sandbox_mode(record.handle.sandbox_name, "Suspended")
                    self._affinity.mark_suspended(
                        thread_key, history_ref, self._config.suspended_route_ttl_seconds
                    )
                except Exception:
                    retire_by = time.monotonic() + _CONTROL_REQUEST_TIMEOUT_S
                    self._retire_daemon_quietly(record.handle.claim_name, record.handle, retire_by)
                    raise
                retire_by = time.monotonic() + _CONTROL_REQUEST_TIMEOUT_S
                self._retire_daemon(record.handle.claim_name, record.handle, retire_by)
            except Exception as exc:  # noqa: BLE001 - existing broad catch retained
                error = exc
                if hasattr(span, "set_status"):
                    span.set_status(StatusCode.ERROR)
                span.add_event(
                    "sandbox.suspend.failed",
                    {"outcome": "failed", "error.class": type(exc).__name__},
                )
            else:
                span.add_event("sandbox.suspended", {"outcome": "suspended"})
        outcome = "failed" if error is not None else "suspended"
        record_metric(
            "curie.sandbox.lifecycle",
            attributes=_sandbox_attributes("suspend", outcome),
        )
        if error is not None:
            raise error
        assert record is not None

    def resume(
        self,
        thread_key: str,
        *,
        env: dict[str, str] | None = None,
        agent_name: str | None = None,
        workspace_repo: str | None = None,
        workspace_materialized_head: str | None = None,
        publication_visible_outcome_revision: int | None = None,
        runner_resources: dict[str, Any] | None = None,
        caller_run: str | None = None,
        personal: PersonalCreate | None = None,
    ) -> SandboxHandle:
        """Rehydrate a suspended thread into a fresh claim.

        The suspended claim is retired (its process and cache are gone either
        way) and a new claim is created with ``CURIE_HISTORY_REF`` injected,
        so the replacement runner boots resuming from stored history.

        ``env`` is the caller's bound boot env (bundle ref, budget, state
        refs), the same one a fresh ``claim()`` would inject. The suspended
        pod was deleted (ADR-0003), so the replacement boots from env alone;
        resuming without it would boot a generic, bundle-less runner. The
        session identity and any recorded history ref are preserved on top,
        and the runner token is minted fresh when the caller did not already
        mint one (issue #63: the old token died with the old claim).

        An executor route is refused with ``ValueError`` before any route read
        or write: executor routes are never suspended, and a replacement would
        boot from the unstripped pool template (@spec ACTION-EXECUTOR-5).

        #5378: only a suspended runtime of this request's own provenance hands
        on its session and history; any other one is replaced by a new
        session. A personal resume deletes nothing before the owner slot: the
        suspended claim is retired under the owner lease, after the grant
        read, and observed gone, and its route goes only once the replacement
        exists. A refusal (``OwnerBusy``, the grant read, authorization)
        before that teardown leaves the route and the suspended claim as
        they were, so the thread can still be resumed after revalidation.
        """

        _refuse_executor_key(thread_key, "resume")
        started = time.monotonic()
        handle: SandboxHandle | None = None
        old: SandboxHandle | None = None
        error: Exception | None = None
        with operation_span(
            "curie.sandbox.resume",
            kind=SpanKind.INTERNAL,
            attributes={"service.name": "curie-worker", "operation": "resume"},
        ) as span:
            try:
                record = self._affinity.get(thread_key)
                if record is None:
                    raise NoRouteError(thread_key)
                old = record.handle
                inherits = provenance_admits(None if personal is None else personal.provenance, old)
                boot = dict(env) if env else {}
                if inherits:
                    boot.setdefault(SESSION_ENV, old.session_id)
                if not boot.get(RUNNER_TOKEN_ENV):
                    boot[RUNNER_TOKEN_ENV] = secrets.token_urlsafe(32)
                if inherits and old.history_ref is not None:
                    boot.setdefault(HISTORY_ENV, old.history_ref)
                # Every refusal is decided before the suspended claim is retired.
                resume_repo = workspace_repo or old.workspace_repo
                runner = self._preflight_repo_runner(resume_repo, boot, agent_name)

                if personal is None:
                    self._retire_claim(
                        old.claim_name,
                        request_timeout_seconds=_CONTROL_REQUEST_TIMEOUT_S,
                        handle=old,
                    )
                    self._affinity.delete_if_claim(thread_key, old.claim_name)
                handle = self._claim_fresh(
                    thread_key,
                    env=boot,
                    state=RouteState.LIVE,
                    session_id=old.session_id if inherits else None,
                    history_ref=old.history_ref if inherits else None,
                    agent_name=agent_name,
                    workspace_repo=resume_repo,
                    workspace_materialized_head=(
                        workspace_materialized_head or old.workspace_materialized_head
                    ),
                    publication_visible_outcome_revision=(
                        publication_visible_outcome_revision
                        if publication_visible_outcome_revision is not None
                        else old.publication_visible_outcome_revision
                    ),
                    generation=old.generation + 1,
                    runner_resources=runner_resources,
                    caller_run=caller_run,
                    repo_runner=runner,
                    personal=personal,
                    predecessors=() if personal is None else (old,),
                )
            except Exception as exc:  # noqa: BLE001 - existing broad catch retained
                error = exc
                if hasattr(span, "set_status"):
                    span.set_status(StatusCode.ERROR)
                span.add_event(
                    "sandbox.resume.failed",
                    {"outcome": "failed", "error.class": type(exc).__name__},
                )
            else:
                span.add_event("sandbox.resumed", {"outcome": "resumed"})
        outcome = "failed" if error is not None else "resumed"
        attributes = _sandbox_attributes("resume", outcome)
        record_metric("curie.sandbox.lifecycle", attributes=attributes)
        record_metric(
            "curie.sandbox.resume.duration",
            max(0.0, time.monotonic() - started),
            attributes=attributes,
        )
        if error is not None:
            raise error
        assert handle is not None and old is not None
        return handle

    # -- release / reap -------------------------------------------------------

    def release(self, thread_key: str, *, wait_gone: bool = False) -> bool:
        """End the thread's session: delete the claim (the claim's lifecycle
        deletes its sandbox and pod) and drop the route. True if a route
        existed.

        Kubernetes delete of a SandboxClaim returns while the object (and its
        pod) still exist under a deletionTimestamp. ``wait_gone=True`` polls
        until ``get_claim`` is None so ResourceQuota is actually free before
        the caller continues (#2259). A wait that times out is logged, not
        raised: the delete was issued, and a following claim is no worse off
        than today's fire-and-forget path. Operator reset-thread keeps the
        default False so it stays inside the kernel's 5s release cap.
        """

        started = time.monotonic()
        released = False
        record: RouteRecord | None = None
        error: Exception | None = None
        with operation_span(
            "curie.sandbox.release",
            kind=SpanKind.INTERNAL,
            attributes={"service.name": "curie-worker", "operation": "release"},
        ) as span:
            try:
                record = self._affinity.get(thread_key)
                if record is not None:
                    claim_name = record.handle.claim_name
                    sandbox_name = record.handle.sandbox_name
                    self._retire_claim(
                        claim_name,
                        request_timeout_seconds=_CONTROL_REQUEST_TIMEOUT_S,
                        handle=record.handle,
                    )
                    self._affinity.delete_if_claim(thread_key, claim_name)
                    released = True
                    if wait_gone:
                        self._await_quota_freed(claim_name, sandbox_name)
            except Exception as exc:  # noqa: BLE001 - existing broad catch retained
                error = exc
                if hasattr(span, "set_status"):
                    span.set_status(StatusCode.ERROR)
                span.add_event(
                    "sandbox.release.failed",
                    {"outcome": "failed", "error.class": type(exc).__name__},
                )
            else:
                span.add_event(
                    "sandbox.released",
                    {"outcome": "released" if released else "observed"},
                )
        outcome = "failed" if error is not None else ("released" if released else "observed")
        attributes = _sandbox_attributes("release", outcome)
        record_metric("curie.sandbox.lifecycle", attributes=attributes)
        record_metric(
            "curie.sandbox.release.duration",
            max(0.0, time.monotonic() - started),
            attributes=attributes,
        )
        if error is not None:
            raise error
        return released

    def executor_routes(self) -> dict[str, SandboxHandle]:
        """The handle of every executor route (``action-exec:<id>``), by thread key.

        @spec AUTOMATED-REMEDIATION-12: read by the executor loop to release a
        crashed holder's sandbox once the API has ended its execution; the
        release itself is ``release_claim`` of exactly the handle read here.
        """

        return {key: record.handle for key, record in self._affinity.executor_routes().items()}

    def release_claim(self, thread_key: str, handle: SandboxHandle) -> bool:
        """Release exactly the claim ``handle`` names (@spec ACTION-EXECUTOR-5).

        For a holder that may have been fenced out: its own claim is retired
        (an idempotent delete) and the route is dropped only while it still
        names that claim, so a later holder's live sandbox on the same thread
        key is never touched. True when the route was dropped.
        """

        self._retire_claim(
            handle.claim_name,
            request_timeout_seconds=_CONTROL_REQUEST_TIMEOUT_S,
            handle=handle,
        )
        dropped = self._affinity.delete_if_claim(thread_key, handle.claim_name)
        record_metric(
            "curie.sandbox.lifecycle",
            attributes=_sandbox_attributes("release", "released" if dropped else "observed"),
        )
        return dropped

    def release_if_claim(
        self, thread_key: str, claim_name: str, *, wait_gone: bool = False
    ) -> bool:
        """Release the thread's session only while its route names ``claim_name``.

        A WorkItem run releases the claim it recorded, never whatever the
        thread holds now (#4331). When the route is absent or names another
        claim, nothing is deleted: no Kubernetes delete, no route delete, and
        the call returns False. When it names ``claim_name``, the claim is
        retired and the route dropped exactly as ``release`` does, and the call
        returns True. The caller holds the cross-worker thread lock, which a
        successor's claim also holds, so the read and the delete cannot
        interleave with it. ``wait_gone`` then waits, bounded, for the claim
        and its sandbox to be absent, as ``release`` does (#5378).
        """

        started = time.monotonic()
        released = False
        current_claim: str | None = None
        error: Exception | None = None
        with operation_span(
            "curie.sandbox.release",
            kind=SpanKind.INTERNAL,
            attributes={"service.name": "curie-worker", "operation": "release_if_claim"},
        ) as span:
            try:
                record = self._affinity.get(thread_key)
                current_claim = record.handle.claim_name if record is not None else None
                if record is not None and current_claim == claim_name:
                    self._retire_claim(
                        claim_name,
                        request_timeout_seconds=_CONTROL_REQUEST_TIMEOUT_S,
                        handle=record.handle,
                    )
                    self._affinity.delete_if_claim(thread_key, claim_name)
                    released = True
                    if wait_gone:
                        self._await_quota_freed(claim_name, record.handle.sandbox_name)
            except Exception as exc:  # noqa: BLE001 - failure boundary
                error = exc
                if hasattr(span, "set_status"):
                    span.set_status(StatusCode.ERROR)
                span.add_event(
                    "sandbox.release.failed",
                    {"outcome": "failed", "error.class": type(exc).__name__},
                )
            else:
                span.add_event(
                    "sandbox.released",
                    {"outcome": "released" if released else "fenced"},
                )
        if error is None and not released:
            logger.info(
                "sandbox release fenced: thread %s route names claim %s, run owns claim %s;"
                " leaving the route",
                thread_key,
                current_claim,
                claim_name,
            )
        outcome = "failed" if error is not None else ("released" if released else "fenced")
        attributes = _sandbox_attributes("release", outcome)
        record_metric("curie.sandbox.lifecycle", attributes=attributes)
        record_metric(
            "curie.sandbox.release.duration",
            max(0.0, time.monotonic() - started),
            attributes=attributes,
        )
        if error is not None:
            raise error
        return released

    def terminate_thread(
        self,
        thread_key: str,
        *,
        claim_name: str | None,
        sandbox_name: str | None,
        observer: str = "",
    ) -> TerminationObservation | None:
        """Delete every claim for the thread and observe claim+sandbox absence.

        SQL-stored names from ``start`` are always in the target set, plus any
        ``list_claims`` match on the thread hash and the affinity record. An
        empty listing is not success while a named sandbox is still present.
        Timeout returns None and keeps the stored names for a later retry.
        """

        observation: TerminationObservation | None = None
        error: Exception | None = None
        timed_out = False
        with operation_span(
            "curie.sandbox.terminate",
            kind=SpanKind.INTERNAL,
            attributes={"service.name": "curie-worker", "operation": "terminate"},
        ) as span:
            try:
                observation = self._observe_thread_gone(
                    thread_key,
                    claim_name=claim_name,
                    sandbox_name=sandbox_name,
                    observer=observer,
                )
                if observation is None:
                    timed_out = True
                    span.add_event(
                        "sandbox.terminate.timeout",
                        {"outcome": "timeout"},
                    )
                else:
                    span.add_event(
                        "sandbox.terminated",
                        {"outcome": "terminated"},
                    )
            except Exception as exc:  # noqa: BLE001 - existing broad catch retained
                error = exc
                if hasattr(span, "set_status"):
                    span.set_status(StatusCode.ERROR)
                span.add_event(
                    "sandbox.terminate.failed",
                    {"outcome": "failed", "error.class": type(exc).__name__},
                )
        if error is not None:
            outcome = "failed"
        elif timed_out:
            outcome = "timeout"
        else:
            outcome = "terminated"
        attributes = _sandbox_attributes("terminate", outcome)
        record_metric("curie.sandbox.lifecycle", attributes=attributes)
        if error is not None:
            raise error
        return observation

    def _observe_thread_gone(
        self,
        thread_key: str,
        *,
        claim_name: str | None,
        sandbox_name: str | None,
        observer: str,
    ) -> TerminationObservation | None:
        claim_names: set[str] = set()
        sandbox_names: set[str] = set()
        if claim_name:
            claim_names.add(claim_name)
        if sandbox_name:
            sandbox_names.add(sandbox_name)
        record = self._affinity.get(thread_key)
        # The route may name a replacement claim the SQL row has not heard
        # about (ADR 0178: a token that would outlive the deadline is handed
        # off before the turn). That live claim is part of this thread.
        if record is not None:
            claim_names.add(record.handle.claim_name)
            sandbox_names.add(record.handle.sandbox_name)
        if not claim_names:
            thread_hash = hashlib.sha256(thread_key.encode("utf-8")).hexdigest()[:10]
            try:
                labelled = self._k8s.list_claims(
                    label_selector=f"{THREAD_HASH_LABEL}={thread_hash}"
                )
            except Exception as exc:  # noqa: BLE001 - still terminate known names
                logger.warning(
                    "terminate could not list claims for thread %s: %s",
                    thread_key,
                    type(exc).__name__,
                )
                labelled = []
            for view in labelled:
                claim_names.add(view.name)
                if view.sandbox_name:
                    sandbox_names.add(view.sandbox_name)
        affinity_claim = record.handle.claim_name if record is not None else None
        for name in list(claim_names):
            try:
                self._retire_claim(
                    name,
                    request_timeout_seconds=_CONTROL_REQUEST_TIMEOUT_S,
                    handle=record.handle if record is not None and name == affinity_claim else None,
                )
            except Exception as exc:  # noqa: BLE001 - absence poll still decides
                logger.warning(
                    "terminate delete of claim %s failed: %s",
                    name,
                    type(exc).__name__,
                )
            if affinity_claim is not None and name == affinity_claim:
                self._affinity.delete_if_claim(thread_key, name)

        deadline = time.monotonic() + self._config.release_gone_timeout_seconds
        sleeps = _poll_sleeps(self._config)
        while time.monotonic() < deadline:
            remaining_claims = set()
            remaining_sandboxes = set()
            timeout = min(
                _GONE_READ_TIMEOUT_S,
                max(0.001, deadline - time.monotonic()),
            )
            for name in claim_names:
                try:
                    claim_view = self._k8s.get_claim(
                        name,
                        request_timeout_seconds=timeout,
                    )
                except Exception as exc:  # noqa: BLE001 - absence is not proven
                    logger.warning(
                        "terminate gone wait could not read claim %s: %s",
                        name,
                        type(exc).__name__,
                    )
                    remaining_claims.add(name)
                    continue
                if claim_view is not None:
                    remaining_claims.add(name)
                    if claim_view.sandbox_name:
                        sandbox_names.add(claim_view.sandbox_name)
            timeout = min(
                _GONE_READ_TIMEOUT_S,
                max(0.001, deadline - time.monotonic()),
            )
            for name in sandbox_names:
                try:
                    sandbox_view = self._k8s.get_sandbox(
                        name,
                        request_timeout_seconds=timeout,
                    )
                except Exception as exc:  # noqa: BLE001 - absence is not proven
                    logger.warning(
                        "terminate gone wait could not read sandbox %s: %s",
                        name,
                        type(exc).__name__,
                    )
                    remaining_sandboxes.add(name)
                    continue
                if sandbox_view is not None:
                    remaining_sandboxes.add(name)
            if not remaining_claims and not remaining_sandboxes:
                return TerminationObservation(
                    claims=tuple(sorted(claim_names)),
                    sandboxes=tuple(sorted(sandbox_names)),
                    observed_at=datetime.now(UTC),
                    observer=observer,
                )
            time.sleep(max(0.0, min(next(sleeps), deadline - time.monotonic())))
        logger.warning(
            "terminate of thread %s timed out after %.1fs; claims=%s sandboxes=%s",
            thread_key,
            self._config.release_gone_timeout_seconds,
            ",".join(sorted(claim_names)) or "-",
            ",".join(sorted(sandbox_names)) or "-",
        )
        return None

    def _await_quota_freed(self, claim_name: str, sandbox_name: str) -> None:
        """Poll until the deleted claim AND its sandbox are absent.

        ResourceQuota charges the pod, not the SandboxClaim. A default
        background delete can hide the CR while the pod is still terminating,
        which is the #2259 race: eval reports, the CLI starts cluster message,
        and the new claim waits on quota the dying pod still holds. Timeout
        logs and returns: the delete was issued, and a stuck finalizer must
        not turn a successful eval report into a CLI hang.
        """

        deadline = time.monotonic() + self._config.release_gone_timeout_seconds
        sleeps = _poll_sleeps(self._config)
        while time.monotonic() < deadline:
            claim_gone = False
            try:
                claim_gone = (
                    self._k8s.get_claim(
                        claim_name,
                        request_timeout_seconds=min(
                            _GONE_READ_TIMEOUT_S,
                            max(0.001, deadline - time.monotonic()),
                        ),
                    )
                    is None
                )
            except Exception as exc:  # noqa: BLE001 - the gone wait is soft
                logger.warning(
                    "release gone wait could not read claim: %s",
                    type(exc).__name__,
                )

            sandbox_gone = False
            try:
                sandbox_gone = (
                    self._k8s.get_sandbox(
                        sandbox_name,
                        request_timeout_seconds=min(
                            _GONE_READ_TIMEOUT_S,
                            max(0.001, deadline - time.monotonic()),
                        ),
                    )
                    is None
                )
            except Exception as exc:  # noqa: BLE001 - the gone wait is soft
                logger.warning(
                    "release gone wait could not read sandbox: %s",
                    type(exc).__name__,
                )
            if claim_gone and sandbox_gone:
                return
            time.sleep(max(0.0, min(next(sleeps), deadline - time.monotonic())))
        logger.warning(
            "sandbox claim %s / sandbox %s still present %.1fs after delete; "
            "quota may stay held until the controller finishes (#2259)",
            claim_name,
            sandbox_name,
            self._config.release_gone_timeout_seconds,
        )

    def delete_detached(
        self,
        record: RouteRecord,
        rejection: CapacityRejection,
        *,
        deadline: float,
    ) -> bool:
        """Delete one detached claim and prove exact quota headroom."""

        remaining = deadline - time.monotonic()
        if remaining <= 0:
            return False
        try:
            self._retire_claim(
                record.handle.claim_name,
                request_timeout_seconds=min(_CONTROL_REQUEST_TIMEOUT_S, remaining),
                handle=record.handle,
            )
            sleeps = _poll_sleeps(self._config)
            while True:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    return False
                claim_gone = sandbox_gone = False
                try:
                    claim_gone = (
                        self._k8s.get_claim(
                            record.handle.claim_name,
                            request_timeout_seconds=min(_GONE_READ_TIMEOUT_S, remaining),
                        )
                        is None
                    )

                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        return False
                    sandbox_gone = (
                        self._k8s.get_sandbox(
                            record.handle.sandbox_name,
                            request_timeout_seconds=min(_GONE_READ_TIMEOUT_S, remaining),
                        )
                        is None
                    )
                except KubeTransientError as exc:
                    # A failed read proves neither presence nor absence. Keep
                    # polling within the original cleanup window, and require
                    # both real absence observations before the quota proof.
                    logger.warning(
                        "idle route reclamation skipped a transient disappearance read: %s",
                        type(exc).__name__,
                    )
                if claim_gone and sandbox_gone:
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        return False
                    try:
                        if self._config.admission is not None:
                            inventory = self._reconcile_admission(deadline=deadline)
                            admission = self._config.admission
                            rows = self._affinity.admission_entries(
                                self._config.namespace, admission.quota_name
                            )
                            if (
                                record.handle.claim_name not in rows
                                and not self._capacity_contains(inventory, record.handle.claim_name)
                            ):
                                probe = AdmissionReservation(
                                    state="preparing",
                                    resources=resource_vector(rejection.requested),
                                    owner_token="", created_at=time.time(), updated_at=time.time(),
                                )
                                headroom, _used = self._affinity.reserve_admission(
                                    self._config.namespace, admission.quota_name, "", probe,
                                    admission.hard, inventory, operation="inspect",
                                )
                                remaining = deadline - time.monotonic()
                                if remaining <= 0:
                                    return False
                                quota = self._k8s.read_quota(
                                    admission.quota_name,
                                    request_timeout_seconds=min(_GONE_READ_TIMEOUT_S, remaining),
                                )
                                if headroom and admission_quota_headroom(
                                    admission, self._config.namespace, rejection.requested, quota
                                ):
                                    return True
                        elif isinstance(rejection, QuotaRejection) and self._k8s.quota_has_headroom(
                            rejection, request_timeout_seconds=min(_GONE_READ_TIMEOUT_S, remaining)
                        ):
                            return True
                        elif (
                            isinstance(self._k8s, StaticPoolSandboxClient)
                            and isinstance(rejection, AdmissionRejection)
                            and self._k8s.pool_has_headroom(rejection.quota_name)
                        ):
                            # The retired route's shell was proven clean and
                            # returned to the pool the refused claim needs.
                            return True
                    except Exception as exc:  # noqa: BLE001 - quota state is unknown
                        logger.warning(
                            "idle route reclamation could not prove quota headroom: %s",
                            type(exc).__name__,
                        )

                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    return False
                time.sleep(min(next(sleeps), remaining))
        except Exception as exc:  # noqa: BLE001 - pressure cleanup fails closed
            logger.warning(
                "idle route reclamation could not prove sandbox deletion: %s",
                type(exc).__name__,
            )
            return False

    def claim_bundle_ref(self, claim_name: str) -> str | None:
        """The ``CURIE_BUNDLE_REF`` a claim was created with, or None (ADR 0100).

        Sync control plane read, like the rest of this seam."""

        view = self._k8s.get_claim(claim_name, request_timeout_seconds=_CONTROL_REQUEST_TIMEOUT_S)
        return None if view is None else view.bundle_ref

    def reap_orphans(self) -> list[str]:
        """Run the orphan sweep and the admission reconciliation as two operations.

        Each runs whatever the other did, and each reports its own outcome
        (#5976). The sweep is the cleanup outcome on ``curie.sandbox.cleanup``:
        ``orphan-cleaned``, ``observed`` or ``failed``. Reconciling the
        admission ledger against the full capacity inventory is reported as
        ``curie.sandbox.lifecycle`` with ``operation=reconcile`` and outcome
        ``reconciled``, ``inventory-unavailable`` (the inventory could not be
        read completely, for example a Pod LIST 503) or ``failed``, plus a
        ``sandbox.inventory.*`` event on the same cleanup span. A failed
        inventory read therefore never hides orphans the sweep removed, and an
        incomplete inventory is never counted as reconciled:
        ``_reconcile_admission`` changes the ledger only from a complete read,
        and the admission path reads its own inventory before every decision.

        A sweep failure is raised, with any reconciliation failure attached as
        a note; otherwise a reconciliation failure is raised. Either way the
        maintenance tick logs the failing tick once and its other steps run.
        """

        deleted: list[str] = []
        observed_claims: set[str] = set()
        inventory: dict[RouteState, set[str]] = {state: set() for state in RouteState}
        sweep_error: Exception | None = None
        reconcile_error: Exception | None = None
        reconcile_outcome: str | None = None
        with operation_span(
            "curie.sandbox.cleanup",
            kind=SpanKind.INTERNAL,
            attributes={"service.name": "curie-worker", "operation": "cleanup"},
        ) as span:
            try:
                self._retry_unreported_credentials()
                inventory = self._affinity.route_inventory()
                deleted, observed_claims = self._reap_orphans(inventory)
            except Exception as exc:  # noqa: BLE001 - existing broad catch retained
                sweep_error = exc
                if hasattr(span, "set_status"):
                    span.set_status(StatusCode.ERROR)
                span.add_event(
                    "sandbox.cleanup.failed",
                    {"outcome": "failed", "error.class": type(exc).__name__},
                )
            else:
                span.add_event(
                    "sandbox.cleanup.completed",
                    {"outcome": "orphan-cleaned" if deleted else "observed"},
                )
            if self._config.admission is not None:
                try:
                    self._reconcile_admission()
                except Exception as exc:  # noqa: BLE001 - reported, then re-raised below
                    reconcile_error = exc
                    reconcile_outcome = (
                        "inventory-unavailable" if _inventory_unavailable(exc) else "failed"
                    )
                    span.add_event(
                        "sandbox.inventory.failed",
                        {"outcome": reconcile_outcome, "error.class": type(exc).__name__},
                    )
                else:
                    reconcile_outcome = "reconciled"
                    span.add_event("sandbox.inventory.reconciled", {"outcome": "reconciled"})
        outcome = (
            "failed" if sweep_error is not None else ("orphan-cleaned" if deleted else "observed")
        )
        attributes = _sandbox_attributes("cleanup", outcome)
        record_metric("curie.sandbox.lifecycle", attributes=attributes)
        record_metric("curie.sandbox.cleanup", float(len(deleted)), attributes=attributes)
        if reconcile_outcome is not None:
            record_metric(
                "curie.sandbox.lifecycle",
                attributes=_sandbox_attributes("reconcile", reconcile_outcome),
            )
        if sweep_error is not None:
            if reconcile_error is not None:
                sweep_error.add_note(
                    f"admission inventory reconciliation also failed: "
                    f"{type(reconcile_error).__name__}"
                )
            raise sweep_error
        active_routes = inventory[RouteState.LIVE]
        suspended_routes = inventory[RouteState.SUSPENDED]
        _record_inventory(
            active=float(len(active_routes & observed_claims)),
            suspended=float(len(suspended_routes & observed_claims)),
        )
        record_metric(
            "curie.thread.route.active",
            float(len(active_routes)),
            attributes={
                "service.name": "curie-worker",
                "source": "worker",
                "outcome": "observed",
            },
        )
        if reconcile_error is not None:
            raise reconcile_error
        return deleted

    def _reap_orphans(self, inventory: dict[RouteState, set[str]]) -> tuple[list[str], set[str]]:
        """Delete substrate-managed claims that no live route references AND
        that are older than the bind-window grace.

        Routes expire from Valkey by TTL (idle threads); the corresponding
        claims are then orphans on the cluster. Runs from a periodic worker
        tick. Returns the deleted claim names plus the still-observed claim
        names so the caller can publish authoritative inventory without a
        second cluster or Valkey scan.

        "No route" alone does NOT mean litter. ``_claim_fresh`` writes the
        thread's route only after the claim binds a sandbox and that sandbox
        publishes a dial target, so a claim still inside that window is live
        and routeless at the same time. Reaping it deletes a running sandbox
        out from under a blocked creator, which then polls a claim that no
        longer exists until its deadline and reports a bind timeout. Age
        disambiguates: past the grace no creator can
        still be waiting, because ``_claim_fresh`` deletes its own claim on
        both failure paths.

        The grace is pinned to ``claim_timeout_seconds`` because that is the
        one budget every in-flight claim is created under: ``create_claim`` is
        called from exactly one place, ``_claim_fresh``, reached only from
        ``claim()`` and ``resume()``. A future second creation path with a
        different budget would silently fall outside this guard.

        The clock here is deliberately wall clock, not the ``time.monotonic``
        ``_claim_fresh`` measures its deadline with: ``created_at`` comes from
        another process on another node, and there is no shared monotonic
        epoch to compare it against. That mismatch is precisely what
        REAP_GRACE_MARGIN_SECONDS pads for; do not unify the two clocks.
        """

        live = set().union(*inventory.values())
        deleted: list[str] = []
        selector = f"{MANAGED_BY_LABEL}={MANAGED_BY_VALUE}"
        grace = self._config.claim_timeout_seconds + REAP_GRACE_MARGIN_SECONDS
        cutoff = datetime.now(UTC) - timedelta(seconds=grace)
        claims = self._k8s.list_claims(label_selector=selector)
        for claim in claims:
            if claim.name in live:
                continue
            if claim.created_at is None:
                # Unknown age is never reaped, in the fail-safe direction. It
                # is also the one state that exempts a claim indefinitely
                # instead of merely delaying it, so it must announce itself:
                # an adapter bug or a parse defect that yields None for every
                # claim turns orphan reaping off entirely, and claims then
                # accumulate to ResourceQuota exhaustion with nothing anywhere
                # reporting it.
                logger.warning(
                    "sandbox claim %s reports no creation instant; its age is unknown "
                    "so it will not be reaped. Orphan reaping is disabled for every "
                    "claim the substrate client answers this way.",
                    claim.name,
                )
                continue
            if claim.created_at >= cutoff:
                # Inside the bind window: a creator may still be waiting on it.
                # The comparison is >=, so a claim exactly at the grace is
                # spared. Ties go to the creator; do not simplify this to >.
                continue
            self._retire_claim(
                claim.name,
                request_timeout_seconds=_CONTROL_REQUEST_TIMEOUT_S,
            )
            deleted.append(claim.name)
        observed = {claim.name for claim in claims} - set(deleted)
        # A claim carrying scoped tokens owns a per-claim template (and through
        # it the token Secret and pool) only once ``create_claim`` patches the
        # template's ownerReference to the claim (#3842). A worker crash
        # between creating that template and the patch leaves it owned by
        # nothing, so garbage collection never removes it or its Secret. Sweep
        # those with the same cutoff as claims, keeping every claim still
        # observed. Best effort: a failed sweep must not cost claim reaping or
        # the inventory metric, and only the exception class is logged because
        # the API error body can carry object detail.
        try:
            self._k8s.reap_claim_templates(keep=observed, created_before=cutoff)
        except Exception as exc:  # noqa: BLE001 - a failed sweep retries next tick
            logger.warning(
                "sandbox claim-template sweep failed (%s); orphaned per-claim "
                "templates are retried on the next tick",
                type(exc).__name__,
            )
        self._sweep_daemons(keep=observed)
        return deleted, observed

    def _sweep_daemons(self, *, keep: set[str]) -> None:
        """Retire daemons a crash left without a claim (ADR 0217). Best effort.

        Runs only after a successful claim inventory, so a failed one never
        reads as "no claims". A daemon is swept once strictly older than the
        claim timeout, the longest a creator can still be provisioning it.
        """

        def claim_exists(claim: str) -> bool:
            view = self._k8s.get_claim(claim, request_timeout_seconds=_CONTROL_REQUEST_TIMEOUT_S)
            return view is not None

        for config in self._daemon_configs().values():
            try:
                retired = tool_daemon.sweep_orphans(
                    self._k8s,
                    config,
                    keep=keep,
                    max_age_s=self._config.claim_timeout_seconds,
                    now=datetime.now(UTC),
                    claim_exists=claim_exists,
                )
                for claim in retired:
                    self._affinity.forget_daemon(claim)
            except Exception as exc:  # noqa: BLE001 - a failed sweep retries next tick
                logger.warning("tool daemon sweep failed (%s)", type(exc).__name__)

    # -- internals --------------------------------------------------------------

    def _existing_agent_pool(self, base_pool: str, agent_name: str | None) -> str | None:
        """The derived per-agent warm pool when the cluster already has it."""

        if not agent_name:
            return None
        derived = agent_warm_pool_name(base_pool, agent_name)
        if derived == base_pool:
            return None
        probe = getattr(self._k8s, "warm_pool_exists", None)
        if not callable(probe):
            return None
        try:
            present = bool(probe(derived))
        except Exception:  # noqa: BLE001 - an unreadable pool must not fail the claim
            logger.warning(
                "could not read the agent SandboxWarmPool; the claim keeps the chart pool choice",
            )
            return None
        return derived if present else None

    def _repo_runner(
        self, workspace_repo: str | None, *, agent_name: str | None = None
    ) -> RepoRunnerPool | None:
        """The repository's runner pool entry, checked usable, or None (ADR 0216).

        None on the Docker substrate (no warm pools) and for a repository
        without an entry, which keeps today's agent pool routing. An entry
        built on another platform runner, or whose pool was not rendered,
        raises RepoRunnerPoolRefused; an unreadable pool is transient.
        """

        if isinstance(self._k8s, DockerSandboxClient):
            return None
        found = repo_runner_entry(workspace_repo, self._config.repo_runner_pools)
        if found is None:
            return None
        repo, entry = found
        platform = self._config.platform_runner_digest
        if platform is None or platform != entry.base:
            raise RepoRunnerPoolRefused(
                repo=repo,
                pool=entry.pool,
                reason="stale_base",
                agent_name=agent_name,
                base=entry.base,
                platform_digest=platform,
            )
        probe = getattr(self._k8s, "warm_pool_exists", None)
        if callable(probe):
            try:
                present = bool(probe(entry.pool))
            except Exception as exc:
                # Only the class: an API error body can carry object detail.
                logger.warning(
                    "could not read the repository SandboxWarmPool (%s)", type(exc).__name__
                )
                raise KubeTransientError(f"could not read SandboxWarmPool {entry.pool}") from exc
            if not present:
                raise RepoRunnerPoolRefused(
                    repo=repo, pool=entry.pool, reason="missing_pool", agent_name=agent_name
                )
        return entry

    def _preflight_repo_runner(
        self,
        workspace_repo: str | None,
        env: Mapping[str, str] | None,
        agent_name: str | None,
    ) -> RepoRunnerPool | None:
        """The repository's checked runner pool entry, with its secret refusal.

        Raises every refusal ``_repo_runner`` and the connector secret guard
        decide, so a caller runs it before any eviction, retirement, or
        credential mint.
        """

        runner = self._repo_runner(workspace_repo, agent_name=agent_name)
        _refuse_unsecreted_repo_claim(runner, env, agent_name, self._config.connector_secret_pools)
        return runner

    def _route_matches_runner(
        self,
        handle: SandboxHandle,
        workspace_repo: str | None,
        *,
        agent_name: str | None = None,
        desired: RepoRunnerPool | None = None,
    ) -> bool:
        """Whether a retained route still runs the image its repository needs.

        A caller naming a repository never adopts a route prepared for another
        one (or for none). The desired entry is the one for ``workspace_repo``,
        or the route's own repository when the caller names none. With no
        entry on either side the image matches, so an installation without
        repository pools reuses as before. Docker has no repository pools.
        ``desired`` is the caller's already checked entry for ``workspace_repo``;
        None recomputes it, which for a repository without an entry is
        deterministic and probes nothing.
        """

        if isinstance(self._k8s, DockerSandboxClient):
            return True
        if workspace_repo is not None and (
            handle.workspace_repo is None
            or handle.workspace_repo.casefold() != workspace_repo.casefold()
        ):
            return False
        if desired is not None and workspace_repo is not None:
            entry: RepoRunnerPool | None = desired
        else:
            repo = workspace_repo if workspace_repo is not None else handle.workspace_repo
            entry = self._repo_runner(repo, agent_name=agent_name)
        wanted = (None, False) if entry is None else (entry.digests, entry.docker)
        if (handle.runner_digests, handle.runner_docker) != wanted:
            return False
        return self._retained_runner_healthy(handle, entry)

    def _retained_runner_healthy(self, handle: SandboxHandle, entry: RepoRunnerPool | None) -> bool:
        """Whether a retained repository runner may serve another turn.

        A Docker-enabled route is reused only after its daemon answers an
        authenticated ping with the claim's own certificate within
        ``pingTimeoutSeconds`` (ADR 0217). It fails closed: a missing
        credential, Pod or answer replaces the route. Other routes issue no
        daemon call.
        """

        if entry is None or entry.daemon is None or not handle.runner_docker:
            return True
        daemon = entry.daemon
        try:
            files = self._affinity.daemon_credential(handle.claim_name)
        except Exception as exc:  # noqa: BLE001 - unknown is not healthy
            logger.warning("tool daemon credential unreadable (%s)", type(exc).__name__)
            return False
        if files is None:
            return False
        deadline = time.monotonic() + daemon.ping_timeout_seconds
        # Service, policy and ping all share one pingTimeoutSeconds budget.
        if not tool_daemon.endpoint_present(
            self._k8s, daemon, handle.claim_name, deadline=deadline
        ):
            return False
        host = tool_daemon.service_host(handle.claim_name, daemon.namespace)
        return tool_daemon.ping(
            self._k8s,
            daemon.namespace,
            handle.claim_name,
            daemon.port,
            host,
            files,
            deadline - time.monotonic(),
        )

    def _claim_pool(
        self,
        *,
        env: Mapping[str, str] | None,
        agent_name: str | None,
        runner: RepoRunnerPool | None,
    ) -> str:
        config = self._config
        if isinstance(self._k8s, DockerSandboxClient):
            return config.warm_pool
        if runner is not None:
            return runner.pool
        if isinstance(self._k8s, StaticPoolSandboxClient):
            dedicated = config.agent_pools | config.connector_secret_pools
            return (
                agent_warm_pool_name(config.warm_pool, agent_name)
                if agent_name in dedicated
                else config.warm_pool
            )
        pool = claim_warm_pool(
            config.warm_pool,
            env,
            agent_name,
            config.agent_pools,
            config.connector_secret_pools,
        )
        # A per-agent pool cloned after a hosted connector deploy is usable
        # even when the chart did not list the agent. Absence keeps the
        # choice above, including the generic pool and the secret refusal.
        if pool == config.warm_pool:
            derived = self._existing_agent_pool(config.warm_pool, agent_name)
            if derived is not None:
                pool = derived
        return pool

    def preflight_capacity(
        self,
        *,
        env: dict[str, str] | None = None,
        workspace_repo: str | None = None,
        agent_name: str | None = None,
        runner_resources: dict[str, Any] | None = None,
    ) -> None:
        if self._config.admission is None:
            return
        runner, pool = self.select_runner(
            workspace_repo=workspace_repo, env=env, agent_name=agent_name
        )
        self._evaluate_admission(
            "",
            operation="inspect",
            pool=pool,
            runner_resources=runner_resources,
            agent_name=agent_name,
            executor_secret_names=None,
        )

    def select_runner(
        self,
        *,
        workspace_repo: str | None,
        env: Mapping[str, str] | None = None,
        agent_name: str | None = None,
        repo_runner: RepoRunnerPool | None = None,
    ) -> tuple[RepoRunnerPool | None, str]:
        """Recompute a claim's runner without creating or changing a route."""
        runner = (
            repo_runner
            if repo_runner is not None
            else self._preflight_repo_runner(workspace_repo, env, agent_name)
        )
        return runner, self._claim_pool(env=env, agent_name=agent_name, runner=runner)

    def declared_repo_probes(self, workspace_repo: str | None) -> tuple[DeclaredProbe, ...]:
        """The repository's operator-declared probes, from startup input only.

        Config lookup without cluster contact (#6236): the observer can name a
        bounded ``unknown`` outcome for every declared probe ID even when the
        selected pool or template cannot be inspected. A repository without a
        binding declares none, and an absent probe ID is never inferred from
        the fixed PATH catalog.
        """

        if isinstance(self._k8s, DockerSandboxClient):
            return ()
        found = repo_runner_entry(workspace_repo, self._config.repo_runner_pools)
        if found is None:
            return ()
        return tuple(
            DeclaredProbe(probe.name, tuple(probe.command), probe.public_safe)
            for probe in found[1].probes
        )

    def inspect_tools(
        self, *, workspace_repo: str, agent_name: str, selector_env: Mapping[str, str]
    ) -> tuple[ProbeSelection, bool]:
        if not isinstance(self._k8s, KubernetesSandboxClient):
            raise ValueError("image observations require the Kubernetes substrate")
        runner, pool = self.select_runner(
            workspace_repo=workspace_repo, agent_name=agent_name, env=selector_env
        )
        selection = self._k8s.inspect_tool_probe(pool, deadline=time.monotonic() + 10)
        if runner is not None:
            declared = frozenset(runner.digests)
        elif pool != self._config.warm_pool:
            pinned = pinned_runner_digest(selection)
            declared = frozenset() if pinned is None else frozenset({pinned})
        else:
            platform = self._config.platform_runner_digest
            declared = frozenset() if platform is None else frozenset({platform})
        if pinned_runner_digest(selection) not in declared:
            declared = frozenset()
        probes = (
            ()
            if runner is None
            else tuple(
                DeclaredProbe(probe.name, tuple(probe.command), probe.public_safe)
                for probe in runner.probes
            )
        )
        return replace(selection, declared_digests=declared, probes=probes), bool(
            runner is not None and runner.docker and runner.daemon is not None
        )

    def probe_tools(self, selection: ProbeSelection, *, agent_name: str) -> ProbeResult:
        if not selection.declared_digests:
            raise ValueError("runner has no declared immutable identity")
        if not isinstance(self._k8s, KubernetesSandboxClient):
            raise ValueError("image observations require the Kubernetes substrate")
        name = PROBE_PREFIX + uuid.uuid4().hex[:16]
        deadline = _probe_monotonic() + 120
        if self._pending_tool_probe is not None:
            if not self._k8s.delete_tool_probe(self._pending_tool_probe, deadline=deadline - 90):
                raise ClaimTimeoutError("previous observation release unconfirmed")
            self._pending_tool_probe = None
        reservation = self._evaluate_admission(
            name,
            operation="reserve",
            pool=selection.pool,
            runner_resources=None,
            agent_name=agent_name,
            executor_secret_names=frozenset(),
        )
        self._pending_tool_probe = name
        try:
            self._k8s.create_tool_probe(name, selection, deadline=deadline - 30)
            reservation = self._advance_admission(name, reservation, "submitted")
            while _probe_monotonic() < deadline - 30:
                claim = self._k8s.get_claim(
                    name,
                    request_timeout_seconds=max(0.001, min(5, deadline - 30 - _probe_monotonic())),
                )
                if claim is not None and claim.quota_rejection is not None:
                    raise CapacityExhaustedError(claim.quota_rejection)
                if claim is not None and claim.sandbox_name is not None:
                    result = self._k8s.read_tool_probe(
                        claim.sandbox_name, deadline=deadline - 30, probes=selection.probes
                    )
                    if result is not None:
                        return result
                time.sleep(min(0.2, max(0, deadline - 30 - _probe_monotonic())))
            raise ClaimTimeoutError("tool observation timed out")
        finally:
            if not self._k8s.delete_tool_probe(name, deadline=deadline):
                raise ClaimTimeoutError("observation release unconfirmed")
            self._pending_tool_probe = None
            admission = self._config.admission
            if reservation is not None and admission is not None:
                self._affinity.admission_update(
                    self._config.namespace, admission.quota_name, name, reservation, None
                )

    def _claim_fresh(
        self,
        thread_key: str,
        *,
        env: dict[str, str] | None,
        state: RouteState,
        session_id: str | None = None,
        history_ref: str | None = None,
        agent_name: str | None = None,
        workspace_repo: str | None = None,
        workspace_materialized_head: str | None = None,
        publication_visible_outcome_revision: int = 0,
        generation: int = 0,
        publish: bool = True,
        fresh_only: bool = False,
        runner_resources: dict[str, Any] | None = None,
        caller_run: str | None = None,
        executor_secret_names: frozenset[str] | None = None,
        repo_runner: RepoRunnerPool | None = None,
        personal: PersonalCreate | None = None,
        predecessors: tuple[SandboxHandle, ...] = (),
    ) -> SandboxHandle:
        # ``repo_runner`` is a caller's preflight of ``workspace_repo``'s entry,
        # refusals already decided. None recomputes it: a repository without an
        # entry resolves to None again with no probe. ``predecessors`` (a
        # personal create only) are runtimes of this thread its caller kept
        # instead of deleting: retired under the owner slot, and their routes
        # dropped only once this create has bound (#5378).
        config = self._config
        nonce = uuid.uuid4().hex[:6]
        name = config.claim_name_for(thread_key, nonce)
        thread_hash = name.rsplit("-", 1)[0].rsplit("-", 1)[-1]
        labels = {THREAD_HASH_LABEL: thread_hash}
        if agent_name:
            labels[AGENT_LABEL] = agent_name
        provenance = None if personal is None else personal.provenance
        if personal is not None:
            assert provenance is not None
            # #5378, ADR 0268 decision 2: refused before any container call.
            if isinstance(self._k8s, (DockerSandboxClient, StaticPoolSandboxClient)):
                raise PersonalModeUnsupported()
            env = {**(env or {}), **self._take_owner_slot(thread_key, personal, predecessors)}
            labels.update(provenance.labels())

        # Docker has no warm pools and passes connector secrets directly to
        # the runner. The rendered pool check applies only to Kubernetes.
        # A repository bound to a runner pool (ADR 0216) claims that pool,
        # checked before any credential is minted so a refusal has no side
        # effects. A repository without one routes exactly as before.
        runner, pool = self.select_runner(
            workspace_repo=workspace_repo, env=env, agent_name=agent_name,
            repo_runner=repo_runner,
        )
        reservation = self._evaluate_admission(
            name,
            pool=pool,
            runner_resources=runner_resources,
            agent_name=agent_name,
            executor_secret_names=executor_secret_names,
            operation="reserve",
        )
        # Passed only for an executor claim, so a client that predates the
        # keyword keeps serving ordinary claims unchanged.
        executor_kwargs: dict[str, Any] = (
            {"executor_secret_names": executor_secret_names}
            if executor_secret_names is not None
            else {}
        )
        # One budget for daemon start, claim create, bind, serviceFQDN and the
        # daemon's first authenticated ping (ADR 0217).
        deadline = time.monotonic() + config.claim_timeout_seconds
        daemon = runner.daemon if runner is not None and runner.docker else None
        provisioned: tool_daemon.Provisioned | None = None
        marked = remembered = created = False
        try:
            if personal is not None:
                # After the inventory, the grant read, the predecessor's
                # absence and admission: the request is still authorized and
                # the owner lease still this create's, or nothing is written
                # (a refusal, or ``OwnerBusy``).
                personal.fence()
            if daemon is not None:
                # Associated before the first object exists, so even a crash
                # mid-provision leaves the claim's daemon findable.
                marked = self._affinity.mark_daemon(name, daemon.namespace)
                provisioned = tool_daemon.provision(
                    self._k8s,
                    daemon,
                    claim=name,
                    release_namespace=config.namespace,
                    egress_class=self._egress_class(workspace_repo, runner),
                    deadline=deadline,
                )
                self._affinity.remember_daemon_credential(
                    name, provisioned.mount.files, ttl_s=daemon.max_claim_lifetime_seconds
                )
                remembered = True
            # From here this attempt owns the claim name, even when the create
            # raises after the API server stored it.
            created = True
            if env is not None and self._boot_credential_minter is not None:
                env = self._boot_credential_minter(env)
            self._remember_claim_credential(name, env)
            reservation = self._advance_admission(name, reservation, "submitted")
            self._k8s.create_claim(
                name,
                pool=pool,
                env=env,
                labels=labels,
                runner_resources=runner_resources,
                agent_name=agent_name,
                deadline=deadline,
                tool_daemon=None if provisioned is None else provisioned.mount,
                **executor_kwargs,
            )
            reservation = self._advance_admission(name, reservation, "bound")
            sandbox_name = self._await_bound(name, deadline)
            bound = self._await_service_fqdn(sandbox_name, deadline)
            if provisioned is not None:
                tool_daemon.await_ready(self._k8s, provisioned, deadline, _poll_sleeps(config))
        except BaseException as exc:  # noqa: BLE001 - retire owned resources on creator interruption
            # A 409 means the name is someone else's claim: never retire it.
            if created and not isinstance(exc, ClaimNameConflict):
                self._retire_claim_quietly(name, env=env, daemon=False)
            # Nothing was submitted under this name, so this attempt's own
            # reservation is released now rather than after the reconcile grace.
            if not created and reservation is not None and config.admission is not None:
                try:
                    self._affinity.admission_update(
                        config.namespace, config.admission.quota_name, name, reservation, None
                    )
                except Exception as cleanup:  # noqa: BLE001 - the primary error wins
                    logger.warning(
                        "sandbox admission reservation of %s not released (%s)",
                        name,
                        type(cleanup).__name__,
                    )
            # Only what this attempt created goes: its objects by uid, and the
            # marker and credential only if this attempt wrote them.
            try:
                if provisioned is None or tool_daemon.rollback(
                    self._k8s, provisioned.config.namespace, provisioned.created
                ):
                    self._affinity.forget_daemon(name, marker=marked, credential=remembered)
            except Exception as cleanup:  # noqa: BLE001 - the primary error wins
                logger.warning("tool daemon of %s not forgotten (%s)", name, type(cleanup).__name__)
            raise

        credential_agent, credential_id, credential_exp = boot_token_facts(
            (env or {}).get(HISTORY_TOKEN_ENV)
        )
        # ADR 0270 decision 3: the requester this runner's cct booted with and
        # its expiry, read from the env actually submitted (after the per-claim
        # minter), so every boot records a fact and never None.
        caller_requester, caller_token_exp = caller_requester_facts(env)
        handle = SandboxHandle(
            thread_key=thread_key,
            claim_name=name,
            sandbox_name=sandbox_name,
            namespace=config.namespace,
            service_fqdn=bound.service_fqdn or "",
            port=bound.port if bound.port is not None else config.runner_port,
            transport=bound.transport,
            base_path=bound.base_path,
            # The route must describe the runner that actually booted.  Bound
            # claims receive their authoritative identity in this exact env;
            # the explicit values remain fallbacks for lifecycle callers that
            # preserve identity without carrying those optional env entries.
            session_id=(env or {}).get(SESSION_ENV) or session_id or f"thread-{thread_hash}",
            history_ref=(env or {}).get(HISTORY_ENV) or history_ref,
            token=(env or {}).get(RUNNER_TOKEN_ENV, ""),
            workspace_repo=workspace_repo,
            workspace_materialized_head=workspace_materialized_head,
            publication_visible_outcome_revision=publication_visible_outcome_revision,
            generation=generation,
            max_turns=(env or {}).get(MAX_TURNS_ENV),
            carries_caller_token=CONNECTOR_CALLER_TOKEN_ENV in (env or {}),
            carries_turn_progress=TURN_PROGRESS_ELIGIBILITY_ENV in (env or {}),
            caller_run=caller_run,
            caller_requester=caller_requester,
            caller_token_exp=caller_token_exp,
            state_credential_agent=credential_agent,
            state_credential_id=credential_id,
            state_token_exp=credential_exp,
            bundle_ref=(env or {}).get(BUNDLE_REF_ENV),
            runner_digests=None if runner is None else runner.digests,
            runner_docker=False if runner is None else runner.docker,
            model_auth_mode=None if provenance is None else provenance.model_auth_mode,
            owner_tenant_id=None if provenance is None else provenance.owner_tenant_id,
            owner_principal_id=None if provenance is None else provenance.owner_principal_id,
            enrollment_generation=(
                None if provenance is None else provenance.enrollment_generation
            ),
        )
        if not publish:
            return handle
        for predecessor in predecessors:
            self._affinity.delete_if_claim(thread_key, predecessor.claim_name)
        record = RouteRecord(handle=handle, state=state)
        for _ in range(3):
            if self._affinity.put_if_absent(thread_key, record, config.route_ttl_seconds):
                return handle
            # Lost the race: another worker recorded a route first. Adopt the
            # winner only if its sandbox is actually alive; a stale route
            # (dead sandbox) is evicted and the put retried.
            winner = self._affinity.get(thread_key)
            if winner is None:
                continue
            if winner.state is RouteState.SUSPENDED:
                self._retire_claim(
                    name,
                    request_timeout_seconds=_CONTROL_REQUEST_TIMEOUT_S,
                    handle=handle,
                )
                raise SuspendedThreadError(thread_key)
            sandbox = self._k8s.get_sandbox(
                winner.handle.sandbox_name,
                request_timeout_seconds=_CONTROL_REQUEST_TIMEOUT_S,
            )
            # A winner running an image this repository's policy does not
            # name is evicted like a dead one (ADR 0216).
            try:
                adoptable = (
                    sandbox is not None
                    and sandbox.operating_mode == "Running"
                    and self._route_matches_runner(
                        winner.handle,
                        workspace_repo,
                        agent_name=agent_name,
                        desired=runner,
                    )
                )
            except Exception:
                self._retire_claim_quietly(name, handle=handle)
                raise
            if adoptable and not provenance_admits(provenance, winner.handle):
                # #5378: the winner booted for another owner, generation or
                # mode. Neither adopted nor evicted: this request is refused.
                self._retire_claim(
                    name,
                    request_timeout_seconds=_CONTROL_REQUEST_TIMEOUT_S,
                    handle=handle,
                )
                raise ProvenanceMismatch()
            if adoptable:
                self._retire_claim(
                    name,
                    request_timeout_seconds=_CONTROL_REQUEST_TIMEOUT_S,
                    handle=handle,
                )
                if fresh_only:
                    # The winner never saw this claim's env (#2739).
                    raise RouteChangedError(thread_key)
                return winner.handle
            self._evict_stale(thread_key, winner)
        self._retire_claim(
            name,
            request_timeout_seconds=_CONTROL_REQUEST_TIMEOUT_S,
            handle=handle,
        )
        raise NoRouteError(f"could not record a route for {thread_key} after repeated races")

    def _take_owner_slot(
        self,
        thread_key: str,
        personal: PersonalCreate,
        predecessors: tuple[SandboxHandle, ...] = (),
    ) -> Mapping[str, str]:
        """Make this thread the owner's one native process; return its grant env.

        ADR 0268 decision 2 (#5378). Under the owner launch lease: list the
        owner's claims by label; another thread's claim, suspended or not, is
        the owner's live slot (``OwnerBusy``). Then read the grant (a fresh
        authority check after all preparation; a refusal raises before any
        delete). This thread's own earlier claims, and the ``predecessors``
        the caller kept (whose claim the listing may no longer show while its
        sandbox still runs), are deleted and observed gone, claim and
        sandbox, before the caller creates the successor. Every request here
        carries a timeout well inside the lease TTL.
        """

        personal.begin()
        principal = personal.provenance.owner_principal_id
        try:
            views = self._k8s.list_claims(
                label_selector=f"{OWNER_PRINCIPAL_LABEL}={principal}",
                request_timeout_seconds=_CONTROL_REQUEST_TIMEOUT_S,
            )
        except Exception as exc:  # noqa: BLE001 - any failure is a retryable read
            # Only the class: an API error body can carry object detail.
            raise KubeTransientError(
                f"owner claim inventory failed ({type(exc).__name__})"
            ) from None
        own_prefix = self._config.claim_name_for(thread_key, "")
        if any(not view.name.startswith(own_prefix) for view in views):
            logger.info("owner launch for thread %s deferred: the owner holds a claim", thread_key)
            raise OwnerBusy()
        grant_env = dict(personal.grant_env())
        if views or predecessors:
            self._retire_predecessors(thread_key, views, predecessors)
        return grant_env

    def _retire_predecessors(
        self,
        thread_key: str,
        views: list[ClaimView],
        predecessors: tuple[SandboxHandle, ...] = (),
    ) -> None:
        """Delete this thread's earlier owner claims and observe them gone."""

        record = self._affinity.get(thread_key)
        handles = {handle.claim_name: handle for handle in predecessors}
        if record is not None:
            handles.setdefault(record.handle.claim_name, record.handle)
        claim_names = {view.name for view in views} | {h.claim_name for h in predecessors}
        sandbox_names = {view.sandbox_name for view in views if view.sandbox_name}
        for name in sorted(claim_names):
            handle = handles.get(name)
            if handle is not None:
                sandbox_names.add(handle.sandbox_name)
            self._retire_claim(
                name,
                request_timeout_seconds=_CONTROL_REQUEST_TIMEOUT_S,
                handle=handle,
            )
        deadline = time.monotonic() + self._config.release_gone_timeout_seconds
        sleeps = _poll_sleeps(self._config)
        while time.monotonic() < deadline:
            timeout = min(_GONE_READ_TIMEOUT_S, max(0.001, deadline - time.monotonic()))
            try:
                present = any(
                    self._k8s.get_claim(name, request_timeout_seconds=timeout) is not None
                    for name in claim_names
                ) or any(
                    self._k8s.get_sandbox(name, request_timeout_seconds=timeout) is not None
                    for name in sandbox_names
                )
            except Exception:  # noqa: BLE001 - absence is not proven
                present = True
            if not present:
                return
            time.sleep(max(0.0, min(next(sleeps), deadline - time.monotonic())))
        logger.warning(
            "owner launch for thread %s deferred: its previous runtime is still present",
            thread_key,
        )
        raise OwnerBusy()

    def _egress_class(self, workspace_repo: str | None, runner: RepoRunnerPool | None) -> str:
        """The chart's egress class for the daemon Pod: ``public``, or the
        allowlist of the repository's binding path (``repo-<sha256[:16]>``)."""

        found = repo_runner_entry(workspace_repo, self._config.repo_runner_pools)
        if runner is None or not runner.egress or found is None:
            return "public"
        return "repo-" + hashlib.sha256(found[0].encode()).hexdigest()[:16]

    def _claim_binds(self, handle: SandboxHandle) -> bool:
        """Whether a route's claim still exists, is ready and names its sandbox."""

        claim = self._k8s.get_claim(
            handle.claim_name, request_timeout_seconds=_CONTROL_REQUEST_TIMEOUT_S
        )
        return claim is not None and claim.ready and claim.sandbox_name == handle.sandbox_name

    def _evict_stale(self, thread_key: str, record: RouteRecord) -> None:
        """Retire a route whose sandbox is gone: delete its claim (idempotent)
        and drop the route, guarded so a fresher route is never deleted."""

        self._retire_claim(
            record.handle.claim_name,
            request_timeout_seconds=_CONTROL_REQUEST_TIMEOUT_S,
            handle=record.handle,
        )
        self._affinity.delete_if_claim(thread_key, record.handle.claim_name)

    def _await_bound(self, claim_name: str, deadline: float) -> str:
        last_quota_rejection = None
        last_ready_condition: tuple[str | None, str | None] | None = None
        consecutive_quota = 0
        last_unschedulable: str | None = None
        last_pod_name = claim_name
        sleeps = _poll_sleeps(self._config)
        poll_count = 0
        saw_claim = False
        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0 or (poll_count > 0 and remaining < _MIN_POLL_BUDGET_S):
                break
            poll_count += 1
            try:
                claim = self._k8s.get_claim(
                    claim_name,
                    request_timeout_seconds=min(_CONTROL_REQUEST_TIMEOUT_S, remaining),
                )
            except KubeTransientError as exc:
                # No observation this poll: the debounce and the last Ready
                # condition stay as the last real read left them, so the final
                # timeout still reports what the claim was actually waiting on.
                logger.info("transient read of claim %s: %s", claim_name, exc)
                claim = None
            if claim is not None:
                saw_claim = True
                last_pod_name = claim.sandbox_name or claim_name
                last_quota_rejection = claim.quota_rejection
                if claim.quota_rejection is not None:
                    consecutive_quota += 1
                    # Two observations is the debounce: a single-poll blip can
                    # still bind (#1572 transient-clear), but a persisting
                    # ResourceQuota rejection is terminal now rather than after
                    # claim_timeout_seconds (#1534).
                    if consecutive_quota >= 2:
                        raise CapacityExhaustedError(claim.quota_rejection)
                else:
                    consecutive_quota = 0
                if claim.ready_reason is not None or claim.ready_message is not None:
                    last_ready_condition = (claim.ready_reason, claim.ready_message)
                if claim.ready and claim.sandbox_name:
                    return claim.sandbox_name
                if (
                    claim.quota_rejection is None
                    and poll_count >= 3
                    and (poll_count - 3) % 4 == 0
                ):
                    # Skip the first two fast warm-bind ticks and sample every
                    # fourth poll thereafter to cut apiserver Pod reads during
                    # normal warm/cold binds. A final probe on timeout ensures
                    # the latest pod state always decides UnschedulableClaimError.
                    # Cold-path pods carry the claim's name until the claim
                    # reports its sandbox (#3169).
                    last_unschedulable = self._k8s.pod_unschedulable(
                        claim.sandbox_name or claim_name,
                        request_timeout_seconds=min(
                            _CONTROL_REQUEST_TIMEOUT_S,
                            max(0.001, deadline - time.monotonic()),
                        ),
                    )
            # Clamped to the time left in the shared budget: an unclamped
            # backed-off sleep would overshoot the deadline by up to the cap and
            # steal that much from the serviceFQDN phase downstream.
            time.sleep(max(0.0, min(next(sleeps), deadline - time.monotonic())))
        if last_quota_rejection is not None:
            raise CapacityExhaustedError(last_quota_rejection)
        if saw_claim:
            # The latest read wins: a pod placed after an early Unschedulable
            # is a slow start, not missing capacity. Reading once right at
            # timeout also catches short-timeout claims that only polled once.
            last_unschedulable = self._k8s.pod_unschedulable(
                last_pod_name,
                request_timeout_seconds=min(
                    _CONTROL_REQUEST_TIMEOUT_S,
                    max(_GONE_READ_TIMEOUT_S, deadline - time.monotonic()),
                ),
            )
        condition_detail = "no Ready condition was observed"
        if last_ready_condition is not None:
            reason, message = last_ready_condition
            condition_detail = f"last Ready condition had reason={reason!r} and message={message!r}"
        if last_unschedulable is not None:
            raise UnschedulableClaimError(
                f"claim {claim_name} not bound within {self._config.claim_timeout_seconds}s; "
                f"its pod is Unschedulable: {last_unschedulable}"
            )
        if isinstance(self._k8s, KubernetesSandboxClient):
            tail = self._k8s.pod_log_tail(last_pod_name, request_timeout_seconds=5.0)
            if tail:
                logger.warning(
                    "runner log tail for claim %s pod %s:\n%s",
                    claim_name,
                    last_pod_name,
                    redact_text(tail),
                )
        raise ClaimTimeoutError(
            f"claim {claim_name} not bound within {self._config.claim_timeout_seconds}s; "
            f"{condition_detail}."
        )

    def _await_service_fqdn(self, sandbox_name: str, deadline: float) -> SandboxView:
        sleeps = _poll_sleeps(self._config)
        polled = False
        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0 or (polled and remaining < _MIN_POLL_BUDGET_S):
                break
            polled = True
            try:
                sandbox = self._k8s.get_sandbox(
                    sandbox_name,
                    request_timeout_seconds=min(_CONTROL_REQUEST_TIMEOUT_S, remaining),
                )
            except KubeTransientError as exc:
                logger.info("transient read of sandbox %s: %s", sandbox_name, exc)
                sandbox = None
            if sandbox is not None and sandbox.service_fqdn:
                return sandbox
            time.sleep(max(0.0, min(next(sleeps), deadline - time.monotonic())))
        raise ClaimTimeoutError(
            f"sandbox {sandbox_name} has no serviceFQDN within "
            f"{self._config.claim_timeout_seconds}s (is spec.service true in the template?)"
        )
