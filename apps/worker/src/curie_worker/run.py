"""Process entrypoint: wire the kernel and consumer, then run.

Reads the environment, builds the async Valkey client (stream, locks, markers),
a sync Valkey client for the substrate's affinity store, the sandbox substrate,
the runner HTTP client, and the Slack sink, then runs the consumer until a
signal asks it to stop. Run with ``python -m curie_worker``.
"""

from __future__ import annotations

import asyncio
import logging
import math
import os
import signal
import threading
import time
import uuid
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass
from functools import partial
from pathlib import Path
from typing import Any, Literal, NoReturn, TypedDict

import httpx
from aci_protocol.s3 import build_s3_client
from aci_protocol.turn import DEFAULT_IDENTITY
from aiohttp import web
from curie_channel_gateway.read_transport import GatewayClient, RemoteFileSource
from curie_channel_gateway.tls import gateway_http_mounts
from curie_channel_gateway.token_custody import refuse_slack_tokens
from curie_internal.valkey import AsyncRedis, Redis
from curie_internal.workspace_objects import WorkspaceObjectPort
from curie_protected_hooks.source_policy_sql import SourceGate
from curie_telemetry import bootstrap_service_telemetry, record_metric
from redis.asyncio.retry import Retry
from redis.backoff import NoBackoff
from redis.maint_notifications import MaintNotificationsConfig
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine

from . import __version__
from .action_executor_loop import ActionExecutorLoop
from .actions import ActionClient, ActionRecorder
from .approval_cards import ApprovalCardStore
from .approval_reminders import deliver_reminder
from .approval_status_delivery import ApprovalStatusDeliveryLoop, PostgresApprovalStatusStore
from .approvals import ApprovalClient
from .attachment_access_client import AttachmentAccessClient
from .attachments import (
    AttachmentCoordinator,
    AttachmentLimits,
    ChannelPortFileClient,
    _file_transport,
)
from .binding import BindingResolver
from .boot_grace import BOOT_GRACE_S, is_dependency_not_ready
from .bundle_store import BundleReader, build_bundle_reader
from .config import WorkerConfig
from .connector_loop import ConnectorReconcileLoop, HttpManifestSource
from .connector_probe import DbCapabilityRows, HttpProbeRequester, ProbeTrigger
from .consumer import Consumer
from .consumer_liveness import ConsumerLivenessStore, ThreadLockOwnerLiveness
from .cron_loop import BundleTriggerSource, CronSchedulerLoop, TriggerSource
from .dead_letter_alert import install_dead_letter_alerting
from .delivery_lease import DeliveryLeaseStore
from .deploy_notice import DeployNoticeConsumer
from .e2e_reaper import E2EReaperLoop
from .eval import EvalReporter, EvalStreamConsumer, LangfuseEvalRecorder
from .factory_credit import FactoryCreditLoop
from .factory_slack_progress import (
    FactorySlackProgressLoop,
    PostgresFactorySlackStore,
    PublicIssueReference,
    PublicQuestions,
)
from .factory_steering import FactorySteeringClient
from .factory_tool_observer import FactoryToolObserver
from .heartbeat import run_heartbeat
from .hook_runs import HookRunRecorder
from .hook_source_guard import CronHookSourceGuard
from .identity_authority import HttpTurnAuthorityClient
from .kernel.channel_read import drain_pending_channel_read_closes
from .kernel.core import Kernel
from .kernel.memory import drain_pending_memory_closes
from .killswitch import KillSwitch
from .ledger_client import ThreadAttachmentLedgerClient
from .markers import Markers
from .personal_custody import (
    CustodySecret,
    PersonalCustodyReader,
    SecretReader,
    build_secret_reader,
)
from .personal_execution import PersonalExecution, owner_lease_ttl_ms
from .progress import ProgressStore
from .provider_probe import ProviderProbeLoop
from .publication_candidate_capture import PublicationCandidateCapture
from .publication_candidate_storage import (
    PATCH_LIMIT_BYTES as PUBLICATION_CANDIDATE_PATCH_LIMIT_BYTES,
)
from .publication_candidate_storage import (
    CandidateObjectStore,
    CandidateReader,
    CandidateWriter,
    build_candidate_collector,
)
from .publication_candidates import PublicationCandidateClient
from .publication_clients import (
    PublicationCodeHostClient,
    PublicationCredentialClient,
    PublicationLineageClient,
    PublicationTranscriptClient,
)
from .publication_docker import DockerPublicationCluster, DockerPublicationSettings
from .publication_k8s import KubernetesPublicationCluster, PublicationJobSettings
from .publication_loop import (
    PublicationReconcileLoop,
    PublicationReconciler,
)
from .publication_store import PostgresPublicationStore
from .remediation_cards import PostgresRemediationCardStore, RemediationCardLoop
from .remediation_receipts import PostgresRemediationReceiptStore, RemediationReceiptLoop
from .reply_sink import ObservedReplySink, ReplySinkRouter, build_reply_sink
from .repo_runner_pools import (
    REPO_RUNNER_POOLS_ENV,
    parse_repo_runner_pools,
    platform_runner_digest,
)
from .runner_client import RunnerClient
from .sandbox import (
    AffinityStore,
    DockerSandboxClient,
    KubernetesSandboxClient,
    RunnerHardening,
    SandboxClient,
    SandboxSubstrate,
    StaticPoolSandboxClient,
    SubstrateConfig,
    SuspendedThreadError,
    agent_warm_pool_name,
    parse_static_shells,
    shell_ssl_context,
)
from .sandbox.quota import parse_admission_config
from .sandbox.static import cleanup_stale_archives, parse_agent_credential_files
from .schema_startup import assert_worker_schema
from .sibling_turns import build_sibling_limit
from .stream_retention import StreamRetention, build_stream_retention
from .sweep import SweepCoverage
from .threadlock import ThreadLock
from .upgrade_drain import UpgradeDrainGate
from .worker_lifecycle import WorkerResources
from .workitem_dispatch import WorkItemDispatchClient
from .workitem_orphans import WorkItemOrphanSweeper
from .workspace import (
    SubprocessCommands,
    WorkspaceClaimCoordinator,
    WorkspaceCredentialClient,
    WorkspaceLimits,
    WorkspaceObjectStore,
    WorkspacePreparer,
)
from .workspace_fs import LocalFilesystemWorkspaceStore
from .workspace_recovery import WorkspaceRecoveryClient
from .workspace_recovery_capture import WorkspaceRecoveryCapture
from .workspace_recovery_storage import (
    RecoveryCheckpointWriter,
    RecoveryCollector,
    RecoveryObjectStore,
    build_recovery_s3_client,
)

logger = logging.getLogger(__name__)


@dataclass
class Runtime:
    """@spec PROTECTED-HOOK-SOURCE-2."""

    consumer: Consumer
    killswitch: KillSwitch
    eval_consumer: EvalStreamConsumer
    runner: RunnerClient
    # Held here for the same reason the runner client is: the HTTP egress adapter
    # keeps ONE aiohttp session for the process's life, so the sink needs a
    # disposal site alongside the other long-lived transports.
    sink: ReplySinkRouter
    async_redis: AsyncRedis
    pressure_async_redis: AsyncRedis
    eval_redis: AsyncRedis
    eval_http: httpx.AsyncClient
    engine: AsyncEngine
    # The SAME store the kernel settles cards through, exposed so ``_run`` can
    # drive its one-shot legacy rekey at boot (#1751) without constructing a
    # second client-and-config pair that could drift from the kernel's.
    card_store: ApprovalCardStore
    approval_reference_reader: ApprovalClient
    # None unless the connector reconciler is enabled (ADR-0090, #1184). Held
    # here so `_run` supervises it beside the consumers rather than letting it
    # run unsupervised.
    connector_loop: ConnectorReconcileLoop | None = None
    factory_tool_observer: FactoryToolObserver | None = None
    # The cron scheduler (#268). Always built by ``build``; optional only so a
    # Runtime constructed elsewhere need not name it.
    cron_loop: CronSchedulerLoop | None = None
    publication_loop: PublicationReconcileLoop | None = None
    # None unless automated remediation is on (AUTOMATED-REMEDIATION-15): posts
    # remediation approval cards beside the publication loop, outside the
    # consumer and the stream path.
    remediation_cards: RemediationCardLoop | None = None
    # None unless automated remediation is on (AUTOMATED-REMEDIATION-20): posts
    # one thread message per remediation stage, beside the card loop and outside
    # the consumer, the thread lock and the markers.
    remediation_receipts: RemediationReceiptLoop | None = None
    # Always built by ``build``. Delivers reply wire 1.6 approval status
    # updates from the API's outbox (ADR 0309), outside the consumer, the
    # thread lock and the markers. Optional only so a Runtime constructed in
    # tests need not name it.
    approval_status: ApprovalStatusDeliveryLoop | None = None
    # None unless factory Slack progress is on (#5414): posts each factory
    # run's owed progress to its agent's Slack destination, outside the
    # consumer, the thread lock and the markers.
    factory_slack_progress: FactorySlackProgressLoop | None = None
    # Always built. Records model_credit facts from this worker's own model
    # credential (issue 5581). Optional only so a Runtime constructed in tests
    # need not name it.
    factory_credit: FactoryCreditLoop | None = None
    # Always built. Registers this worker's provider scope and probes its
    # allowance while a provider gate waits on it (#5426). Optional only so a
    # Runtime constructed in tests need not name it.
    provider_probe: ProviderProbeLoop | None = None
    # None unless the action executor is enabled (ACTION-EXECUTOR-1). Launched
    # beside the connector reconcile loop, never inside the consumer.
    action_executor: ActionExecutorLoop | None = None
    # None when the worker has no internal token and so no WorkItem client.
    orphan_sweeper: WorkItemOrphanSweeper | None = None
    # None unless the end to end connector and the connector reconciler are
    # both on (#3245).
    e2e_reaper: E2EReaperLoop | None = None
    # None unless workspace recovery is on with the internal token (ADR 0251).
    workspace_recovery_gc: RecoveryCollector | None = None
    # None unless publication candidates are on with the internal token (#5428).
    publication_candidates_gc: RecoveryCollector | None = None
    deploy_notice_consumer: DeployNoticeConsumer | None = None
    # Trims settled entries off the runs and eval streams (ADR 0184). Optional
    # only so a Runtime constructed elsewhere need not name it.
    stream_retention: StreamRetention | None = None
    resources: WorkerResources | None = None
    source_gate: SourceGate | None = None
    attachment_broker: web.AppRunner | None = None


# 365 days, the ceiling shared by all three operator-tunable seconds knobs
# (#1388). It is the smallest bound unambiguously above every legitimate
# setting: 365x the shipped suspended_route_ttl_seconds default (86400) and
# 8760x the route_ttl_seconds default (3600). It also sits ~9 orders of
# magnitude below the boundary where Valkey's millisecond expiry arithmetic
# overflows a signed 64-bit value and the store answers "value is not an
# integer or out of range", so that failure class becomes structurally
# unreachable rather than merely unlikely. And it doubles as an accumulation
# guard in the spirit of #1380: route expiry IS the orphan signal reap_orphans
# keys off, so a year-long route already means "never reaped by TTL" and
# anything longer is definitionally a leak.
_MAX_TUNABLE_SECONDS = 31_536_000


# How long the one-shot legacy approval-card rekey (#1751) may hold up boot.
# Not an operator knob: the number that matters is not "how big is the keyspace"
# but "how long may readiness stall", and that answer is the same everywhere.
# WHY a bound exists at all: this pass is awaited BEFORE the asyncio.gather that
# starts the liveness heartbeat, so nothing is touching the heartbeat file while
# it runs. Per-entry errors are swallowed and the loop continues, which means a
# degraded Valkey costs roughly one socket timeout per entry with nothing
# capping the total -- and the k8s exec probe, finding a stale heartbeat, kills
# the pod. Unbounded, a best-effort migration becomes a restart loop that never
# reaches the consumers. Cutting it short only leaves some legacy refs behind,
# and those lapse with their own TTL.
_CARD_MIGRATION_BUDGET_S = 30.0

# The boot orphan sweep (#3076) runs before the heartbeat too, so it is bounded
# the same way. A cut short sweep is finished by the supervised loop.
_ORPHAN_SWEEP_BUDGET_S = 30.0


def _bounded_seconds(
    env: Mapping[str, str], name: str, cast: Callable[[str], int | float]
) -> int | float | None:
    """Read one operator-tunable seconds knob, or None when it is unset.

    None means "leave the SubstrateConfig default in place", so an install that
    sets nothing is unaffected. Everything else is refused at boot with a
    ValueError naming the env var and the offending value, because these numbers
    reach Valkey as expiries: a non-positive TTL makes ``SET ... EX 0`` raise a
    ResponseError the kernel does not classify, and ``EXPIRE key 0`` silently
    DELETES the route instead of erroring. Refusing here turns a first-message
    hang that leaks a sandbox per attempt into a startup failure an operator can
    read (#1388).
    """
    raw = env.get(name)
    if raw is None:
        return None
    if not raw.strip():
        raise ValueError(
            f"{name} is set to an empty value ({raw!r}): unset it to take the "
            f"default, or set a number of seconds greater than 0 and at most "
            f"{_MAX_TUNABLE_SECONDS}"
        )
    try:
        value = cast(raw)
    except (TypeError, ValueError) as exc:
        kind = "a whole number of seconds" if cast is int else "a number of seconds"
        raise ValueError(f"{name} must be {kind}, got {raw!r}") from exc
    # inf (from "inf" or an overflowing literal like "1e400") makes the claim
    # deadline never elapse, so the wait spins forever inside the per-thread
    # lock; nan compares False against everything, so the wait never runs and
    # every claim fails instantly. The bounds check below does reject all three
    # on its own, but only because ``0 < nan`` happens to evaluate False --
    # implicit IEEE semantics a later "simplification" of that line would break
    # silently. This branch states the intent and owns the clearer message.
    # It is scoped to the float path because only a float can be non-finite,
    # and math.isfinite() on an int too large to convert to float raises
    # OverflowError, which would escape this helper as something other than a
    # ValueError naming the knob. Such an int is finite; the bounds check
    # rejects it, in integer arithmetic, as out of range.
    if isinstance(value, float) and not math.isfinite(value):
        raise ValueError(f"{name} must be a finite number of seconds, got {raw!r}")
    if not 0 < value <= _MAX_TUNABLE_SECONDS:
        raise ValueError(
            f"{name} must be greater than 0 and at most {_MAX_TUNABLE_SECONDS} "
            f"seconds (365 days), got {raw!r}"
        )
    return value


def _agent_names(env: Mapping[str, str], key: str) -> frozenset[str]:
    return frozenset(name.strip() for name in env.get(key, "").split(",") if name.strip())


SandboxSubstrateKind = Literal["kubernetes", "docker", "static"]
_SANDBOX_SUBSTRATES: tuple[SandboxSubstrateKind, ...] = ("kubernetes", "docker", "static")


def sandbox_substrate(env: Mapping[str, str]) -> SandboxSubstrateKind:
    """``CURIE_SANDBOX_SUBSTRATE``: kubernetes (the default), docker or static.

    Any other value refuses worker start. It used to select Kubernetes
    silently, which turned a typo into a worker claiming pods it was never
    meant to reach.
    """

    raw = env.get("CURIE_SANDBOX_SUBSTRATE", "kubernetes").strip().lower()
    for kind in _SANDBOX_SUBSTRATES:
        if raw == kind:
            return kind
    raise ValueError(
        f"CURIE_SANDBOX_SUBSTRATE={raw!r} is not a sandbox substrate; "
        "use kubernetes, docker or static"
    )


def _substrate_config(env: Mapping[str, str]) -> SubstrateConfig:
    # claim_timeout is overridable so a slow cluster can raise it; when unset the
    # authoritative default lives in SubstrateConfig. Keep any override below the
    # per-thread lock TTL (WorkerConfig.lock_ttl_ms) -- see that comment.
    overrides: dict[str, Any] = {}
    substrate = sandbox_substrate(env)
    admission = parse_admission_config(env.get("CURIE_SANDBOX_ADMISSION"))
    if admission is not None and substrate != "kubernetes":
        raise ValueError(f"the {substrate} substrate cannot use Kubernetes quota admission")
    repo_runner_pools = parse_repo_runner_pools(env.get(REPO_RUNNER_POOLS_ENV)).root
    if repo_runner_pools and substrate == "static":
        # A repository runner pool is a Kubernetes warm pool, and a Docker
        # enabled one adds a privileged per-claim tool daemon (ADR 0216, 0217);
        # a static shell is neither, so binding one is refused, not ignored.
        raise ValueError(f"the static substrate cannot serve {REPO_RUNNER_POOLS_ENV}")
    claim_timeout = _bounded_seconds(env, "CURIE_CLAIM_TIMEOUT_SECONDS", float)
    if claim_timeout is not None:
        overrides["claim_timeout_seconds"] = claim_timeout
    # The route TTLs govern how long a thread PINS its sandbox, which is the
    # term that decides how many exist at once. Leaving them hardcoded while
    # claim_timeout was tunable gave operators the deadline knob but not the
    # accumulation knob -- and raising a deadline only makes a doomed turn fail
    # slower (#1380). Both are exposed because they are the same mechanism:
    # capping the live TTL while a suspended route still pins a sandbox for a
    # day would just move the accumulation.
    route_ttl = _bounded_seconds(env, "CURIE_ROUTE_TTL_SECONDS", int)
    if route_ttl is not None:
        overrides["route_ttl_seconds"] = route_ttl
    suspended_route_ttl = _bounded_seconds(env, "CURIE_SUSPENDED_ROUTE_TTL_SECONDS", int)
    if suspended_route_ttl is not None:
        overrides["suspended_route_ttl_seconds"] = suspended_route_ttl
    capacity_inventory_timeout = _bounded_seconds(
        env, "CURIE_CAPACITY_INVENTORY_TIMEOUT_SECONDS", float
    )
    if capacity_inventory_timeout is not None:
        overrides["capacity_inventory_timeout_seconds"] = capacity_inventory_timeout
    return SubstrateConfig(
        namespace=env.get("CURIE_NAMESPACE", "default"),
        warm_pool=env.get("CURIE_WARM_POOL", "curie-runner-pool"),
        admission=admission,
        agent_pools=_agent_names(env, "CURIE_AGENT_SANDBOX_POOLS"),
        connector_secret_pools=_agent_names(env, "CURIE_AGENT_CONNECTOR_SECRET_POOLS"),
        # ADR 0216: malformed input fails worker startup rather than routing a
        # bound repository to the generic pool.
        repo_runner_pools=repo_runner_pools,
        platform_runner_digest=platform_runner_digest(env.get("CURIE_RUNNER_IMAGE")),
        runner_port=int(env.get("CURIE_RUNNER_PORT", "8080")),
        **overrides,
    )


# The SDK credential env the runner authenticates a real model with; presence of
# either satisfies the local-middle-mode credential requirement.
_MODEL_CREDENTIAL_ENV = ("CLAUDE_CODE_OAUTH_TOKEN", "ANTHROPIC_API_KEY")


def _workspace_limits(config: WorkerConfig) -> WorkspaceLimits:
    """One typed envelope shared by preparation and Docker extraction."""

    return WorkspaceLimits(
        clone_timeout_seconds=config.workspace_clone_timeout_seconds,
        archive_timeout_seconds=config.workspace_archive_timeout_seconds,
        upload_timeout_seconds=config.workspace_upload_timeout_seconds,
        total_timeout_seconds=config.workspace_total_timeout_seconds,
        max_checkout_bytes=config.workspace_max_checkout_bytes,
        max_archive_bytes=config.workspace_max_archive_bytes,
        max_members=config.workspace_max_members,
        max_compression_ratio=config.workspace_max_compression_ratio,
        reference_ttl_seconds=config.workspace_reference_ttl_seconds,
        max_concurrent_clones=config.workspace_max_concurrent_clones,
    )


def build_sweep_coverage(
    config: WorkerConfig,
    *,
    engine: AsyncEngine,
    trigger_source: TriggerSource,
    client: httpx.AsyncClient,
) -> SweepCoverage:
    """The kernel's sweep coverage reader (ADR-0160, #2878), on the platform key."""

    return SweepCoverage(
        engine=engine,
        db_schema=config.db_schema,
        trigger_source=trigger_source,
        client=client,
        api_base_url=config.api_base_url,
        api_key=config.api_key,
    )


def _attachment_limits(config: WorkerConfig) -> AttachmentLimits:
    """The operator-configured envelope for the inbound-attachment lane."""

    return AttachmentLimits(
        max_file_bytes=config.attachment_max_file_bytes,
        reference_ttl_seconds=config.attachment_reference_ttl_seconds,
        retention_ttl_seconds=config.attachment_retention_ttl_seconds,
        thread_max_files=config.attachment_thread_max_files,
        thread_max_bytes=config.attachment_thread_max_bytes,
    )


def _static_pool_client(
    config: WorkerConfig,
    env: Mapping[str, str],
    sub_config: SubstrateConfig,
    redis_client: Redis | None,
    *,
    bundle_store: BundleReader | None = None,
) -> StaticPoolSandboxClient:
    """The static shell pool (``CURIE_SANDBOX_SUBSTRATE=static``).

    The deployment supplies the shell inventory (``CURIE_STATIC_SHELLS``), the
    CA bundle that signs every shell's certificate
    (``CURIE_STATIC_SHELL_CA_FILE``) and the control credential the shells
    share with the worker (``CURIE_STATIC_SHELL_CONTROL_TOKEN``). Leases live
    in the worker's own Valkey beside the routes.
    """

    if config.action_executor_enabled:
        # The executor's serving attestation reads Kubernetes Deployments,
        # which a static pool has none of; static connector endpoints refuse
        # it for the same reason.
        raise ValueError("the static substrate does not run the action executor")
    if redis_client is None:
        raise ValueError("the static substrate keeps its leases in the worker's Valkey")
    slots = parse_static_shells(env.get("CURIE_STATIC_SHELLS"))
    ca_file = env.get("CURIE_STATIC_SHELL_CA_FILE")
    if not ca_file:
        raise ValueError("CURIE_STATIC_SHELL_CA_FILE names the CA that signs the shells")
    pools = {slot.pool for slot in slots}
    missing = sorted(
        agent
        for agent in sub_config.agent_pools | sub_config.connector_secret_pools
        if agent_warm_pool_name(sub_config.warm_pool, agent) not in pools
    )
    if missing:
        raise ValueError(
            "CURIE_AGENT_SANDBOX_POOLS or CURIE_AGENT_CONNECTOR_SECRET_POOLS names agents "
            "with no static shell: " + ", ".join(missing)
        )
    if sub_config.warm_pool not in pools:
        logger.warning(
            "no static shell serves the generic pool %s; claims of agents without "
            "their own shells will be refused",
            sub_config.warm_pool,
        )
    cleanup_stale_archives()
    return StaticPoolSandboxClient(
        slots=slots,
        redis_client=redis_client,
        control_token=env.get("CURIE_STATIC_SHELL_CONTROL_TOKEN", ""),
        ssl_context=shell_ssl_context(ca_file),
        bundle_store=bundle_store if bundle_store is not None else build_bundle_reader(config),
        key_prefix=sub_config.key_prefix,
        bundle_max_uncompressed_bytes=config.bundle_max_uncompressed_bytes,
        bundle_max_compression_ratio=config.bundle_max_compression_ratio,
        bundle_max_members=config.bundle_max_members,
        workspace_limits=_workspace_limits(config),
        attachment_limits=_attachment_limits(config),
        connector_upload_signing_key=config.connector_caller_signing_key,
        agent_credential_files=parse_agent_credential_files(
            env.get("CURIE_AGENT_CREDENTIAL_FILES")
        ),
    )


def _sandbox_client(
    config: WorkerConfig,
    env: Mapping[str, str],
    sub_config: SubstrateConfig,
    *,
    redis_client: Redis | None = None,
    bundle_store: BundleReader | None = None,
) -> SandboxClient:
    """The cluster/Docker/static seam, chosen by ``CURIE_SANDBOX_SUBSTRATE``.

    ``kubernetes`` (default) claims agent-sandbox CRs; ``docker`` boots runner
    containers locally (middle mode on a laptop, no cluster); ``static`` leases
    long-lived shells from a fixed pool (``redis_client`` holds the leases).
    The eval consumer shares the substrate this client backs, so the choice
    applies to both lanes.

    Local middle mode defaults to a REAL model. Fake model is an explicit
    offline/test opt-in, so a Docker worker with neither a model credential,
    ``CURIE_MODEL_BASE_URL``, nor ``CURIE_FAKE_MODEL`` fails loudly here
    rather than booting a real runner that would fail cryptically or silently
    degrading to a fake. A credential can be an SDK var
    (``CLAUDE_CODE_OAUTH_TOKEN`` / ``ANTHROPIC_API_KEY``) or the ACI
    ``CURIE_CREDENTIALS`` reference, which the runner maps onto an SDK var.
    """
    substrate = sandbox_substrate(env)
    if substrate == "static":
        return _static_pool_client(
            config, env, sub_config, redis_client, bundle_store=bundle_store
        )
    if substrate == "docker":
        bundle_store = bundle_store if bundle_store is not None else build_bundle_reader(config)
        has_credential = bool(config.credentials) or any(v in env for v in _MODEL_CREDENTIAL_ENV)
        has_local_model = bool(config.model_base_url)
        if not config.fake_model and not has_credential and not has_local_model:
            raise SystemExit(
                "Local middle mode (CURIE_SANDBOX_SUBSTRATE=docker) defaults to a "
                "real model, but no model credential is set. Export "
                "CURIE_CREDENTIALS, CLAUDE_CODE_OAUTH_TOKEN, or ANTHROPIC_API_KEY "
                "before starting the worker, set CURIE_MODEL_BASE_URL to a local "
                "endpoint for local-model mode, or set CURIE_FAKE_MODEL=1 for an "
                "offline/test run."
            )
        runner_otel_endpoint = env.get(
            "CURIE_RUNNER_OTEL_EXPORTER_OTLP_ENDPOINT",
            env.get("OTEL_EXPORTER_OTLP_ENDPOINT", ""),
        )
        if not runner_otel_endpoint:
            logger.warning(
                "Docker substrate selected but the runner OTLP endpoint is unset; "
                "runner traces will not be exported"
            )
        client = DockerSandboxClient(
            image=env.get("CURIE_RUNNER_IMAGE", "curie-runner"),
            bundle_store=bundle_store,
            network=env.get("CURIE_DOCKER_NETWORK") or None,
            otel_endpoint=runner_otel_endpoint or None,
            default_plugin_dir=config.bundle_plugin_dir,
            # Container isolation for every spawned runner (#631): read-only
            # rootfs, dropped caps, no-new-privileges, bounded resources. Mirrors
            # the K8s runner securityContext; overridable via CURIE_RUNNER_*.
            hardening=RunnerHardening.from_env(env),
            environ=env,
            bundle_max_uncompressed_bytes=config.bundle_max_uncompressed_bytes,
            bundle_max_compression_ratio=config.bundle_max_compression_ratio,
            bundle_max_members=config.bundle_max_members,
            workspace_limits=_workspace_limits(config),
            # The same operator envelope the Kubernetes lane gets. Without it
            # this substrate would redeem attachment capabilities under library
            # defaults while the cluster used the configured caps -- the two
            # tiers disagreeing on how big a file may be is the kind of skew
            # that only shows up as a refusal in one place and not the other.
            attachment_limits=_attachment_limits(config),
            attachment_cache_size_bytes=config.attachment_cache_size_bytes,
        )
        # Prewarm the runner image once at startup so the first claim window is
        # not gated on a cold pull. Best-effort inside ensure_image.
        client.ensure_image()
        return client
    return KubernetesSandboxClient(sub_config.namespace)


def create_source_gate_engine(config: WorkerConfig) -> AsyncEngine:
    """@spec PROTECTED-HOOK-SOURCE-2."""
    return create_async_engine(
        config.database_url, pool_size=4, max_overflow=0, pool_timeout=30, pool_pre_ping=True
    )


async def _close_sync(close: Callable[[], None]) -> None:
    """@spec PROTECTED-HOOK-SOURCE-2."""
    await asyncio.to_thread(close)


def _attachment_coordinator(
    config: WorkerConfig, objects: WorkspaceObjectPort, slack_files: Mapping[str, RemoteFileSource]
) -> AttachmentCoordinator | None:
    """Keep legacy object retention cleanup active during lazy rollout."""
    return (
        AttachmentCoordinator(
            # Bind every configured identity to its gateway file source.
            files=slack_files.get(DEFAULT_IDENTITY),
            identity_files={
                name: source for name, source in slack_files.items() if name != DEFAULT_IDENTITY
            },
            channel_files=(
                ChannelPortFileClient(
                    credentials=config.adapter_credentials,
                    read_chunk_bytes=_attachment_limits(config).read_chunk_bytes,
                )
                if config.adapter_credentials
                else None
            ),
            objects=objects,
            limits=_attachment_limits(config),
        )
        if config.attachment_enabled
        and (
            config.attachment_mode == "lazy"
            or bool(slack_files)
            or bool(config.adapter_credentials)
        )
        else None
    )


def refuse_filesystem_object_store_on_kubernetes(
    config: WorkerConfig, env: Mapping[str, str]
) -> None:
    """Local filesystem bundle storage requires a single-host substrate."""

    if config.object_store == "filesystem" and sandbox_substrate(env) == "kubernetes":
        raise ValueError(
            "filesystem_object_store_requires_local_substrate: CURIE_OBJECT_STORE=filesystem "
            "cannot be used with CURIE_SANDBOX_SUBSTRATE=kubernetes; use CURIE_OBJECT_STORE=s3"
        )


def refuse_personal_without_kubernetes(config: WorkerConfig, env: Mapping[str, str]) -> None:
    """A personal installation needs the Kubernetes substrate (#5378, ADR 0268).

    Docker and static runners have no per-claim grant Secret or owner labels,
    so worker start refuses before any substrate or container exists.
    """

    if config.factory_model_auth_mode == "personal" and sandbox_substrate(env) != "kubernetes":
        raise ValueError(
            "personal_mode_requires_kubernetes: FACTORY_MODEL_AUTH_MODE=personal needs "
            "CURIE_SANDBOX_SUBSTRATE=kubernetes"
        )


class _LazySecretReader:
    """The custody Secret reader, built on the first personal grant read.

    A worker that never launches a personal execution (a laptop on Docker)
    never loads cluster credentials. A failed build is a failed read, which
    the custody reader refuses ``custody_unreadable``.
    """

    def __init__(self) -> None:
        self._reader: SecretReader | None = None
        self._guard = threading.Lock()

    def read_secret(self, namespace: str, name: str) -> CustodySecret | None:
        with self._guard:
            if self._reader is None:
                self._reader = build_secret_reader()
            reader = self._reader
        return reader.read_secret(namespace, name)


def build_personal_execution(
    config: WorkerConfig,
    env: Mapping[str, str],
    *,
    engine: AsyncEngine,
    binding: BindingResolver,
    async_redis: AsyncRedis,
    claim_timeout_seconds: float,
) -> PersonalExecution:
    """The Kernel's personal execution authority (#5378), in both modes.

    A service installation still meets personal requests only through their
    own snapshot, so it carries the same authority and refuses what it
    cannot run (``personal_mode_requires_kubernetes`` off Kubernetes).
    """

    return PersonalExecution(
        authority=binding,
        custody=PersonalCustodyReader(
            engine,
            schema=config.db_schema,
            namespace=config.personal_grant_namespace,
            secrets=_LazySecretReader(),
        ),
        owner_lock=ThreadLock(
            async_redis,
            ttl_ms=owner_lease_ttl_ms(
                thread_lock_ttl_ms=config.lock_ttl_ms,
                claim_timeout_seconds=claim_timeout_seconds,
            ),
            # One attempt: a held owner lease answers OwnerBusy at once.
            acquire_timeout_s=0.0,
            poll_interval_s=config.lock_poll_interval_s,
            owner=config.consumer_name,
        ),
        owner_key=lambda provenance: (
            f"{config.key_prefix}:personal-owner:"
            f"{provenance.owner_tenant_id}:{provenance.owner_principal_id}"
        ),
        kubernetes=sandbox_substrate(env) == "kubernetes",
    )


def build(
    config: WorkerConfig, env: Mapping[str, str], *, resources: WorkerResources | None = None
) -> Runtime:
    """@spec PROTECTED-HOOK-SOURCE-2."""
    refuse_slack_tokens(env)
    refuse_personal_without_kubernetes(config, env)
    refuse_filesystem_object_store_on_kubernetes(config, env)
    owner = resources if resources is not None else WorkerResources()
    owner.register_close("memory-drain", drain_pending_memory_closes, order=0)
    # Channel read revocations likewise (ADR 0100): one not finished leaves the
    # capability to expire at its stream deadline.
    owner.register_close("channel-read-drain", drain_pending_channel_read_closes, order=1)
    gate_engine = create_source_gate_engine(config)
    owner.register_close("source-gate", gate_engine.dispose, order=100)
    source_gate = SourceGate(gate_engine)
    engine = create_async_engine(config.database_url, pool_pre_ping=True)
    owner.register_close("work-engine", engine.dispose, order=90)
    async_redis: AsyncRedis = AsyncRedis(
        **config.valkey_client_kwargs(),
        socket_timeout=config.valkey_socket_timeout_s,
    )
    owner.register_close("runs-redis", async_redis.aclose, order=40)
    sync_redis = Redis(
        **config.valkey_client_kwargs(),
        socket_timeout=config.valkey_socket_timeout_s,
    )
    owner.register_close("affinity-redis", lambda: _close_sync(sync_redis.close), order=43)
    pressure_async_redis: AsyncRedis = AsyncRedis(
        retry_reads=False,
        **config.valkey_client_kwargs(),
        socket_timeout=1.0,
        socket_connect_timeout=1.0,
        retry=Retry(NoBackoff(), 0),
        driver_info=None,
        maint_notifications_config=MaintNotificationsConfig(enabled=False),
    )
    owner.register_close("pressure-redis", pressure_async_redis.aclose, order=41)
    sub_config = _substrate_config(env)
    s3_enabled = config.object_store == "s3"
    shared_bundle_store: BundleReader
    workspace_objects: WorkspaceObjectPort
    if s3_enabled:
        # One shared S3 client + BundleStore across workspace objects, Docker/static
        # substrates, cron/sweep trigger reads, kernel channel-read grants, evals,
        # and the action executor (avoids ~90-120 MB RSS per duplicate boto3 client).
        shared_s3 = build_s3_client(
            endpoint_url=config.s3_endpoint_url,
            access_key=config.s3_access_key,
            secret_key=config.s3_secret_key,
            region=config.s3_region,
        )
        owner.register_close("workspace-s3", lambda: _close_sync(shared_s3.close), order=70)
        shared_bundle_store = build_bundle_reader(config, client=shared_s3)
        workspace_objects = WorkspaceObjectStore(
            client=shared_s3,
            bucket=config.workspace_bucket,
            prefix=config.workspace_object_prefix,
        )
    else:
        shared_bundle_store = build_bundle_reader(config)
        fs_workspace_objects = LocalFilesystemWorkspaceStore(
            root=config.object_store_path,
            bucket=config.workspace_bucket,
            prefix=config.workspace_object_prefix,
        )
        owner.register_close(
            "workspace-fs", lambda: _close_sync(fs_workspace_objects.close), order=70
        )
        workspace_objects = fs_workspace_objects
        logger.info(
            "CURIE_OBJECT_STORE=filesystem active at %s; skipping S3 client initialization "
            "(bundles, managed workspaces, and attachments use local filesystem storage; "
            "workspace recovery and publication candidate retention remain S3-only)",
            config.object_store_path,
        )
    sandbox_client = (
        _sandbox_client(config, env, sub_config, redis_client=sync_redis)
        if sandbox_substrate(env) == "kubernetes"
        else _sandbox_client(
            config,
            env,
            sub_config,
            redis_client=sync_redis,
            bundle_store=shared_bundle_store,
        )
    )
    substrate = SandboxSubstrate(
        sandbox_client,
        AffinityStore(sync_redis, pressure_client=pressure_async_redis),
        sub_config,
    )
    runner = RunnerClient(
        connect_timeout_s=config.runner_connect_timeout_s,
        total_timeout_s=config.runner_total_timeout_s,
        snapshot_patch_max_bytes=config.publication_patch_max_bytes,
        # A static shell answers HTTPS under the deployment's shell CA.
        ssl_context=(
            shell_ssl_context(env["CURIE_STATIC_SHELL_CA_FILE"])
            if isinstance(sandbox_client, StaticPoolSandboxClient)
            else None
        ),
    )
    owner.register_close("runner", runner.close, order=10)
    workspace = (
        WorkspaceClaimCoordinator(
            preparer=WorkspacePreparer(
                credentials=WorkspaceCredentialClient(
                    api_url=config.api_base_url,
                    worker_token=config.internal_worker_token,
                ),
                commands=SubprocessCommands(),
                objects=workspace_objects,
                scratch_root=Path(config.workspace_scratch_root),
                limits=_workspace_limits(config),
            ),
            substrate=substrate,
            suspended_error=SuspendedThreadError,
            ownership_ttl_seconds=sub_config.route_ttl_seconds,
        )
        if config.workspace_enabled
        else None
    )
    # The inbound-attachment lane (#2567). Wired only when the operator has
    # switched the lane on AND this deployment holds the channel credential.
    #
    # ``attachment_enabled`` is the lane's single off switch and it ships off:
    # off means the coordinator is never built, so no file is downloaded, no
    # bytes are parked, no retention ledger is written and no capability is
    # minted -- and because nothing is minted the claim carries no
    # ``CURIE_ATTACHMENTS_REF``, so the k8s driver emits no Overrides entry
    # naming an init container the chart did not render. The kernel treats an
    # unwired lane as "the concept does not exist here" and leaves the turn
    # otherwise untouched, so a message carrying files is answered exactly as
    # v0.8.8 answers it. The chart's ``worker.attachments.enabled`` gates the
    # sandbox half from the same value, so there is one knob and not two.
    #
    # In eager mode the lane downloads through gateway caller credentials or
    # a channel-port adapter's secret
    # (ADR-0153), and the kernel treats a wired lane as authoritative. An
    # install holding neither (compose smoke) keeps running every turn exactly
    # as it does today rather than failing on the first message with a file.
    # An install holding only one gets a lane whose other client is None, and
    # a file on that other kind is refused by name.
    #
    # Lazy mode retains this coordinator only for legacy retention cleanup,
    # even without provider credentials; all new downloads use the broker.
    #
    # It parks eager bytes in the PRIVATE workspace store, never the public bundle
    # bucket -- under its own ``attachments/`` key prefix, with its retention
    # ledger a sibling of ``_ownership/`` -- so an inbound file is reachable only
    # through a short-lived one-object presigned URL redeemed by the sandbox's
    # attachments-init container.
    #
    # File sources bind an identity at the gateway; the worker holds only its caller token.
    gateway_identities = tuple(identity.name for identity in config.slack_identities) or (
        DEFAULT_IDENTITY,
    )
    slack_files = (
        {
            name: RemoteFileSource(
                config.channel_gateway_url,
                config.channel_gateway_token,
                name,
                allow_insecure_http=config.channel_gateway_allow_insecure,
                transport=_file_transport,
                chunk_bytes=_attachment_limits(config).read_chunk_bytes,
                max_bytes=config.attachment_max_file_bytes,
            )
            for name in gateway_identities
        }
        if config.channel_gateway_url
        else {}
    )
    attachments = _attachment_coordinator(config, workspace_objects, slack_files)
    # One API-lane HTTP client shared by the approval writer (#244) and the two
    # eval-lane reporters below; httpx.AsyncClient is task-safe.
    eval_http = httpx.AsyncClient(
        timeout=30.0, mounts=gateway_http_mounts(config.channel_gateway_url)
    )
    owner.register_close("eval-http", eval_http.aclose, order=30)
    # @spec HTTP-INVOCATION-EXECUTION-18/22: one client answers the kernel's
    # current checks and the binding owner's per-identity classification.
    identity_authority = (
        HttpTurnAuthorityClient(
            api_base_url=config.api_base_url,
            worker_token=config.internal_worker_token,
            client=eval_http,
        )
        if config.internal_worker_token
        else None
    )
    binding = BindingResolver(
        engine, config, identity_classifier=identity_authority, http_client=eval_http
    )
    recovery_s3 = (
        build_recovery_s3_client(
            endpoint_url=config.s3_endpoint_url,
            access_key=config.s3_access_key,
            secret_key=config.s3_secret_key,
            region=config.s3_region,
        )
        if s3_enabled
        and (config.workspace_recovery_enabled or config.publication_candidates_enabled)
        and config.internal_worker_token
        else None
    )
    if recovery_s3 is not None:
        owner.register_close(
            "workspace-recovery-s3", lambda: _close_sync(recovery_s3.close), order=70
        )
    recovery_gc: RecoveryCollector | None = None
    recovery_capture: WorkspaceRecoveryCapture | None = None
    if s3_enabled and config.workspace_recovery_enabled and config.internal_worker_token:
        assert recovery_s3 is not None
        recovery_ledger = WorkspaceRecoveryClient(
            api_base_url=config.api_base_url,
            worker_token=config.internal_worker_token,
            client=eval_http,
        )
        recovery_store = RecoveryObjectStore(client=recovery_s3, bucket=config.workspace_bucket)
        recovery_gc = RecoveryCollector(
            ledger=recovery_ledger,
            store=recovery_store,
            collector_id=config.consumer_name,
        )
        # The terminal capture (#5143). The config refuses recovery without
        # managed workspaces, so the coordinator is always built here.
        if workspace is not None:
            recovery_capture = WorkspaceRecoveryCapture(
                ledger=recovery_ledger,
                writer=RecoveryCheckpointWriter(
                    ledger=recovery_ledger,
                    store=recovery_store,
                    scratch_root=Path(config.workspace_scratch_root) / "recovery",
                    base_archive_limit_bytes=config.workspace_max_archive_bytes,
                ),
                runner=runner,
                coordinator=workspace,
            )
    candidates_gc: RecoveryCollector | None = None
    candidate_capture: PublicationCandidateCapture | None = None
    candidate_reader: CandidateReader | None = None
    if s3_enabled and config.publication_candidates_enabled and config.internal_worker_token:
        assert recovery_s3 is not None
        candidate_ledger = PublicationCandidateClient(
            api_base_url=config.api_base_url,
            worker_token=config.internal_worker_token,
            client=eval_http,
        )
        candidate_store = CandidateObjectStore(client=recovery_s3, bucket=config.workspace_bucket)
        candidates_gc = build_candidate_collector(
            ledger=candidate_ledger, store=candidate_store, collector_id=config.consumer_name
        )
        # The pre-validation capture (#5428). The config refuses candidates
        # without managed workspaces, so the coordinator is always built here.
        if workspace is not None:
            candidate_capture = PublicationCandidateCapture(
                ledger=candidate_ledger,
                writer=CandidateWriter(
                    ledger=candidate_ledger,
                    store=candidate_store,
                    scratch_root=Path(config.workspace_scratch_root) / "candidates",
                    base_archive_limit_bytes=config.workspace_max_archive_bytes,
                    patch_limit_bytes=min(
                        PUBLICATION_CANDIDATE_PATCH_LIMIT_BYTES,
                        config.publication_patch_max_bytes,
                    ),
                ),
                coordinator=workspace,
            )
            # The reader a publication recovery run reads its candidate
            # through (#5429). Signed reads go to a bare transport, never an
            # httpx client, whose logger would record the signed URL.
            candidate_read_transport = httpx.AsyncHTTPTransport()
            owner.register_close(
                "publication-candidates-read", candidate_read_transport.aclose, order=30
            )
            candidate_reader = CandidateReader(
                ledger=candidate_ledger,
                store=candidate_store,
                transport=candidate_read_transport,
                reference_ttl_seconds=config.workspace_reference_ttl_seconds,
            )
    attachment_access_client = None
    broker_server = None
    if config.attachment_enabled and config.attachment_mode == "lazy":
        from .attachment_broker import AttachmentBroker

        broker = AttachmentBroker(
            internal_token=config.internal_worker_token,
            routes_for_agent=binding.routes_for_agent,
            slack_files=slack_files,
            channel_files=(
                ChannelPortFileClient(
                    credentials=config.adapter_credentials, read_chunk_bytes=64 * 1024
                )
                if config.adapter_credentials
                else None
            ),
            api_url=config.api_base_url,
            max_concurrent=config.attachment_broker_max_concurrent,
            transfer_timeout_seconds=config.attachment_transfer_timeout_seconds,
        )
        broker_server = web.AppRunner(broker.create_app(), handler_cancellation=True)
        owner.register_close("attachment-broker", broker_server.cleanup, order=25)
        attachment_access_client = AttachmentAccessClient(
            api_base_url=config.api_base_url,
            worker_token=config.internal_worker_token,
            client=eval_http,
        )
    approval_client = ApprovalClient(
        api_base_url=config.api_base_url,
        api_key=config.api_key,
        client=eval_http,
        worker_token=config.internal_worker_token,
        # This read runs inside per thread ordering. A short timeout safely
        # defers card settlement without changing creation or shared clients.
        read_timeout_s=2.0,
    )
    action_client = _build_action_recorder(
        config,
        engine,
        ActionClient(
            api_base_url=config.api_base_url,
            api_key=config.api_key,
            client=eval_http,
            worker_token=config.internal_worker_token,
        ),
    )
    sink = build_reply_sink(config)
    owner.register_close("reply-sink", sink.aclose, order=20)
    # ADR-0168 decision 6. None unless a sibling identity can exist here, so a
    # stock install asks no auth.test, reads no binding and makes no Valkey
    # call for it.
    gateway_senders = (
        GatewayClient(
            eval_http,
            config.channel_gateway_url,
            config.channel_gateway_token,
            allow_insecure_http=config.channel_gateway_allow_insecure,
            identities=gateway_identities,
        )
        if config.channel_gateway_url and len(config.slack_identities) > 1
        else None
    )
    if gateway_senders is not None:
        owner.register_close("gateway-senders", gateway_senders.aclose, order=19)
    sibling_limit = build_sibling_limit(config, async_redis, slack=gateway_senders, channel=binding)
    card_store = ApprovalCardStore(async_redis, config)
    work_items = (
        WorkItemDispatchClient(
            api_base_url=config.api_base_url,
            worker_token=config.internal_worker_token,
            client=eval_http,
        )
        if config.internal_worker_token
        else None
    )
    # One bundle trigger source, shared: the cron loop fires slots from it, and
    # a sweep's coverage read dates the slot in the same trigger's zone (#2878).
    # Uses the worker's single shared S3 client / BundleStore above.
    trigger_source = BundleTriggerSource(
        shared_bundle_store,
        max_uncompressed_bytes=config.bundle_max_uncompressed_bytes,
        max_compression_ratio=config.bundle_max_compression_ratio,
        max_members=config.bundle_max_members,
    )
    kernel = Kernel(
        substrate=substrate,
        runner=runner,
        sink=sink,
        lock=ThreadLock(
            async_redis,
            ttl_ms=config.lock_ttl_ms,
            acquire_timeout_s=config.lock_acquire_timeout_s,
            poll_interval_s=config.lock_poll_interval_s,
            owner=config.consumer_name,
            owner_liveness=ThreadLockOwnerLiveness(
                ConsumerLivenessStore(async_redis),
                stream=config.stream,
                group=config.consumer_group,
            ),
            dead_owner_proof_s=config.consumer_heartbeat_ttl_ms / 1000.0,
        ),
        pressure_lock=ThreadLock(
            pressure_async_redis,
            ttl_ms=config.lock_ttl_ms,
            acquire_timeout_s=0.1,
            poll_interval_s=0.02,
            owner=None,
        ),
        markers=Markers(async_redis, config),
        config=config,
        binding=binding,
        identity_authority=identity_authority,
        workspace=workspace,
        recovery=recovery_capture,
        publication_candidates=candidate_capture,
        publication_candidate_reader=candidate_reader,
        attachments=attachments,
        attachment_access=attachment_access_client,
        # ADR 0205: the thread attachment ledger, behind the internal worker
        # token and nothing else. Without the token (or without the lane) no
        # ledger is wired and every turn's attachments behave as before.
        attachment_ledger=(
            ThreadAttachmentLedgerClient(
                api_base_url=config.api_base_url,
                worker_token=config.internal_worker_token,
                client=eval_http,
            )
            if attachments is not None and config.internal_worker_token
            else None
        ),
        approvals=approval_client,
        # Publication runs on Kubernetes (production) and local Docker (ADR 0314).
        # Static substrate stays disabled and sees an actionable refusal in the kernel.
        publication_creator=_publication_creator(config, env, approval_client),
        # The same client, handed in twice under the two roles the kernel needs
        # (#1084). Two parameters rather than one so a test can fake the create
        # half without also implementing a read it never exercises.
        approval_reader=approval_client,
        actions=action_client,
        card_store=card_store,
        hook_runs=HookRunRecorder(engine, config.db_schema),
        sweep=build_sweep_coverage(
            config, engine=engine, trigger_source=trigger_source, client=eval_http
        ),
        route_ttl_seconds=sub_config.route_ttl_seconds,
        suspended_route_ttl_seconds=sub_config.suspended_route_ttl_seconds,
        work_items=work_items,
        sibling_limit=sibling_limit,
        # Deliberate progress (ADR 0130): the durable record a person's turn
        # reports on, the one the maintenance tick sweeps.
        progress=ProgressStore(async_redis, config),
        # ADR 0100: the stored bundle is where a turn's channel read grant is
        # read from, so the kernel knows it without asking the API.
        bundles=shared_bundle_store,
        # Factory run steering (#5414): always built, so a factory run's Slack
        # root never starts ordinary chat on any worker.
        factory_steering=_build_factory_steering(
            config, engine, async_redis, client=eval_http, sink=sink
        ),
        # #5378: a WorkItem request runs only as the owner its snapshot names.
        personal_execution=build_personal_execution(
            config,
            env,
            engine=engine,
            binding=binding,
            async_redis=async_redis,
            claim_timeout_seconds=sub_config.claim_timeout_seconds,
        ),
        record_channel_turns=True,
    )
    owner.register_close("work-item-settlement", kernel.close, order=5)
    killswitch = KillSwitch(async_redis, on_kill=kernel.interrupt_agent)
    kernel.attach_killswitch(killswitch)
    # Delivery ownership leases (ADR-0131), built from the CONCRETE async client
    # for the same reason ``Markers`` above is: the fence needs Lua scripting and
    # server ``TIME``, which the ``StreamBroker`` port deliberately does not
    # carry. Each lane gets its own store bound to its own connection, so the
    # eval lane's blocking read can never stall a runs-lane heartbeat.

    # The pre-upgrade drain gate (#2010). ONE gate object shared by both
    # delivery lanes: the quiesce flag is release-wide, and two gates reading
    # the same key would only be two ways to answer the same question.
    drain_gate = UpgradeDrainGate(async_redis, config)
    consumer = Consumer(
        redis=async_redis,
        kernel=kernel,
        config=config,
        leases=DeliveryLeaseStore(async_redis, config),
        drain=drain_gate,
        reminders=partial(
            deliver_reminder,
            reader=approval_client,
            cards=card_store,
            sink=ObservedReplySink(sink),
        ),
    )

    # The eval lane (F3): a second consumer group on curie:evals, on its own
    # Valkey connection so its blocking read never stalls the runs consumer. It
    # reuses the same substrate (eval runs provision from the same warm pool) and
    # the binding resolver as its repo lookup for the /evals/report payload.
    eval_redis: AsyncRedis = AsyncRedis(
        **config.valkey_client_kwargs(),
        socket_timeout=config.valkey_socket_timeout_s,
    )
    owner.register_close("eval-redis", eval_redis.aclose, order=42)
    eval_consumer = EvalStreamConsumer(
        redis=eval_redis,
        config=config,
        leases=DeliveryLeaseStore(eval_redis, config),
        drain=drain_gate,
        bundle_store=shared_bundle_store,
        substrate=substrate,
        reporter=EvalReporter(
            api_base_url=config.api_base_url,
            api_key=config.api_key,
            client=eval_http,
            max_attempts=config.report_max_attempts,
            backoff_base_s=config.report_backoff_base_s,
        ),
        recorder=LangfuseEvalRecorder(
            base_url=config.langfuse_host,
            public_key=config.langfuse_public_key,
            secret_key=config.langfuse_secret_key,
            client=eval_http,
        ),
        repo_lookup=binding,
    )
    deploy_notice_consumer = DeployNoticeConsumer(
        redis=eval_redis,
        sink=sink,
        config=config,
        leases=DeliveryLeaseStore(eval_redis, config),
        drain=drain_gate,
    )
    publication_loop = _build_publication_loop(
        config,
        env,
        engine,
        sink,
        eval_http,
        card_store,
    )
    connector_manifests = (
        HttpManifestSource(
            api_base_url=config.api_base_url,
            api_key=config.api_key,
            release=config.connector_release,
            namespace=config.connector_namespace,
            app_name=config.connector_app_name,
        )
        if config.connector_reconcile_enabled
        or (
            config.action_executor_enabled
            and config.internal_worker_token
            and config.executor_reads_connectors
        )
        else None
    )
    if connector_manifests is not None:
        owner.register_close(
            "connector-manifests-http",
            lambda: _close_sync(connector_manifests.close),
            order=31,
        )
    return Runtime(
        consumer=consumer,
        killswitch=killswitch,
        eval_consumer=eval_consumer,
        deploy_notice_consumer=deploy_notice_consumer,
        runner=runner,
        sink=sink,
        async_redis=async_redis,
        pressure_async_redis=pressure_async_redis,
        eval_redis=eval_redis,
        eval_http=eval_http,
        engine=engine,
        resources=owner,
        attachment_broker=broker_server,
        source_gate=source_gate,
        card_store=card_store,
        orphan_sweeper=(
            WorkItemOrphanSweeper(
                work_items,
                ThreadLockOwnerLiveness(
                    ConsumerLivenessStore(async_redis),
                    stream=config.stream,
                    group=config.consumer_group,
                ),
                self_name=config.consumer_name,
                locally_owned=kernel.owns_work_item,
                absence_proof_s=config.consumer_heartbeat_ttl_ms / 1000,
                interval_s=config.work_item_orphan_sweep_interval_s,
            )
            if work_items is not None
            else None
        ),
        connector_loop=_build_connector_loop(
            config, engine, client=eval_http, manifests=connector_manifests
        ),
        factory_tool_observer=(
            FactoryToolObserver(engine=engine, substrate=substrate, db_schema=config.db_schema)
            if isinstance(sandbox_client, KubernetesSandboxClient) else None
        ),
        action_executor=_build_action_executor(
            config,
            engine,
            substrate=substrate,
            runner=runner,
            killswitch=killswitch,
            binding=binding,
            client=eval_http,
            bundles=shared_bundle_store,
            manifests=connector_manifests,
        ),
        e2e_reaper=_build_e2e_reaper(config, work_items),
        workspace_recovery_gc=recovery_gc,
        publication_candidates_gc=candidates_gc,
        cron_loop=CronSchedulerLoop(
            source_guard=CronHookSourceGuard(source_gate, engine),
            engine=engine,
            redis=async_redis,
            source=trigger_source,
            is_killed=killswitch.is_killed,
            db_schema=config.db_schema,
            stream=config.stream,
            interval_seconds=config.cron_tick_interval_s,
            claim_lease_s=config.effective_hook_claim_lease_s,
            default_max_usd_per_run=config.default_max_usd_per_run,
            default_max_output_tokens_per_run=config.default_max_output_tokens_per_run,
        ),
        publication_loop=publication_loop,
        approval_reference_reader=approval_client,
        remediation_cards=_build_remediation_cards(config, engine, sink, card_store),
        remediation_receipts=_build_remediation_receipts(config, engine, sink),
        approval_status=ApprovalStatusDeliveryLoop(
            store=PostgresApprovalStatusStore(
                engine, schema=config.db_schema, lease_owner=config.consumer_name
            ),
            # Its own observed sink, as the receipt loop has.
            replies=ObservedReplySink(sink),
            notice_refs=card_store,
        ),
        factory_slack_progress=_build_factory_slack_progress(config, engine, sink, eval_http),
        factory_credit=FactoryCreditLoop(engine, config),
        provider_probe=ProviderProbeLoop(engine, config, async_redis),
        stream_retention=build_stream_retention(config, async_redis),
    )


_SUPERVISED_OPERATIONS = frozenset(
    {
        "runs",
        "killswitch",
        "evals",
        "heartbeat",
        "connectors",
        "cron",
        "publications",
        "e2e-reaper",
        "workspace-recovery-gc",
        "publication-candidates-gc",
        "factory-credit",
        "provider-probe",
    }
)


def _restart_delay_s(consecutive_failures: int, *, base_s: float, max_s: float) -> float:
    """Delay before restart number ``consecutive_failures`` (1-based).

    Doubles from ``base_s`` per consecutive crash and never exceeds ``max_s``
    (#2637), so a hot crash loop settles at one attempt per ``max_s`` instead of
    one per second.
    """

    if consecutive_failures < 1 or base_s <= 0:
        return 0.0
    # Clamp the exponent so a long streak cannot overflow the float math.
    exponent = min(consecutive_failures - 1, 62)
    return min(base_s * float(2**exponent), max_s)


def _record_supervised(name: str, outcome: str) -> None:
    try:
        record_metric(
            "curie.worker.supervised.restart",
            1,
            attributes={
                "service.name": "curie-worker",
                "operation": (name if name in _SUPERVISED_OPERATIONS else "other"),
                "outcome": outcome,
            },
        )
    except Exception:
        logger.exception("worker task %s restart metric failed", name)


async def _supervise(
    name: str,
    factory: Callable[[], Awaitable[None]],
    shutdown: asyncio.Event,
    *,
    restart_backoff_s: float = 1.0,
    max_restart_backoff_s: float = 60.0,
    max_consecutive_failures: int = 10,
    failure_reset_s: float = 300.0,
    boot_grace_s: float = 0.0,
    clock: Callable[[], float] = time.monotonic,
) -> None:
    """Run a worker task, restarting it if it crashes, until shutdown is requested.

    Each consumer's ``run()`` returns only when its own stop is requested. If one
    instead raises -- a latent bug, or an error that escaped its own read loop --
    restarting it keeps its siblings (runs, evals, killswitch, heartbeat) alive
    rather than letting the exception propagate out of the top-level gather and
    tear the whole worker down (#673). Paired with ``return_exceptions=True`` on
    that gather, this is the defense-in-depth behind the per-entry isolation in
    ``StreamConsumer._consume``. ``CancelledError`` is a ``BaseException`` and
    still propagates, so cooperative shutdown is unaffected.

    Restarts are bounded (#2637). The delay before each restart doubles from
    ``restart_backoff_s`` up to ``max_restart_backoff_s``. An attempt that ran
    for at least ``failure_reset_s`` before crashing starts a fresh streak, so a
    loop that fails once a day is never treated as a crash loop. After
    ``max_consecutive_failures`` crashes in one streak the task is parked: it is
    not restarted, a ``give_up`` outcome is recorded on the same metric, and an
    error is logged. Siblings keep running; the ``CurieWorkerSupervisedTaskParked``
    alert is what surfaces the parked task. ``max_consecutive_failures <= 0``
    disables the give-up.

    For the first ``boot_grace_s`` after the supervisor starts, a crash caused by
    a dependency that is not ready yet (see ``is_dependency_not_ready``) logs a
    one-line warning with the retry delay instead of a traceback (#3079). Any
    other crash, and any crash after that window, logs the full traceback.

    ``factory`` is a thunk (e.g. a bound ``run`` method) so each restart gets a
    fresh coroutine; ``run()`` is re-entrant (group creation is BUSYGROUP-safe).
    Unknown task names map to catalog ``other`` so a test or new loop cannot
    crash the supervisor by emitting an undeclared operation.
    """
    consecutive_failures = 0
    booted = clock()
    while not shutdown.is_set():
        started = clock()
        try:
            await factory()
            return
        except Exception as exc:
            if shutdown.is_set():
                return
            if clock() - started >= failure_reset_s:
                consecutive_failures = 0
            consecutive_failures += 1
            if 0 < max_consecutive_failures <= consecutive_failures:
                logger.error(
                    "worker task %s crashed %d consecutive times; parked, not "
                    "restarting cause=%s: %s",
                    name,
                    consecutive_failures,
                    type(exc).__name__,
                    exc,
                    exc_info=exc,
                )
                _record_supervised(name, "give_up")
                return
            delay_s = _restart_delay_s(
                consecutive_failures,
                base_s=restart_backoff_s,
                max_s=max_restart_backoff_s,
            )
            if clock() - booted < boot_grace_s and is_dependency_not_ready(exc):
                logger.warning(
                    "worker task %s is waiting for a dependency that is not ready "
                    "yet; retrying in %.1fs (expected during startup) cause=%s: %s",
                    name,
                    delay_s,
                    type(exc).__name__,
                    " ".join(str(exc).split()),
                )
            else:
                logger.exception(
                    "worker task %s crashed; restarting in %.1fs (consecutive "
                    "failure %d) cause=%s: %s",
                    name,
                    delay_s,
                    consecutive_failures,
                    type(exc).__name__,
                    exc,
                )
            _record_supervised(name, "restart")
            try:
                await asyncio.wait_for(shutdown.wait(), timeout=delay_s)
            except TimeoutError:
                pass


class _SupervisePolicy(TypedDict):
    restart_backoff_s: float
    max_restart_backoff_s: float
    max_consecutive_failures: int
    failure_reset_s: float
    boot_grace_s: float


def _supervise_policy(config: WorkerConfig) -> _SupervisePolicy:
    """The configured restart bounds, applied identically to every supervised task."""

    return {
        "restart_backoff_s": config.supervise_restart_backoff_base_s,
        "max_restart_backoff_s": config.supervise_restart_backoff_max_s,
        "max_consecutive_failures": config.supervise_max_consecutive_failures,
        "failure_reset_s": config.supervise_failure_reset_s,
        "boot_grace_s": BOOT_GRACE_S,
    }


def _build_action_recorder(
    config: WorkerConfig, engine: AsyncEngine, client: ActionClient
) -> ActionRecorder:
    """The ledger client, wrapped to attribute connector digests where it can.

    @spec ACTION-EXECUTOR-12: only on the cluster tier with the executor
    enabled and its connector reads on (``WorkerConfig.executor_reads_connectors``:
    the connector reconciler, or the executor's own reads without it, #4800),
    which is exactly when the chart grants the worker ``get`` on Deployments,
    and an internal worker token to send attribution under. Otherwise the
    worker Role has no such ``get``, so the wrapper is not composed and every
    action records a null digest, as on the local tier.
    """

    if not config.executor_reads_connectors:
        return client
    if not config.internal_worker_token:
        # The API takes attribution only under the worker token; without one
        # every attributed completion would be refused and fail its turn.
        logger.warning("no internal worker token; actions record no connector digest")
        return client
    from .action_digest import DigestAttributingRecorder, agent_deployment_resolver
    from .connector_k8s import connector_deployments_api

    return DigestAttributingRecorder(
        client,
        deployments=connector_deployments_api(),
        namespace=config.connector_namespace,
        deployment_name=agent_deployment_resolver(
            engine, db_schema=config.db_schema, release=config.connector_release
        ),
    )


# The executor loop's timing (ACTION-EXECUTOR-17). The dispatch deadline bounds
# the one ``call`` and the grant's expiry. The lease is sized for the sandbox
# claim budget, the runner phases and the deadline, with headroom; the loop
# bounds each phase by what is left of it and refuses before dispatch when the
# rest cannot carry the call.
_ACTION_EXECUTOR_DISPATCH_DEADLINE_S = 60.0
_ACTION_EXECUTOR_INTERVAL_S = 5.0
_ACTION_EXECUTOR_LEASE_HEADROOM_S = 240
_ACTION_EXECUTOR_LEASE_MAX_S = 3600


def _build_action_executor(
    config: WorkerConfig,
    engine: AsyncEngine,
    *,
    substrate: SandboxSubstrate,
    runner: RunnerClient,
    killswitch: KillSwitch,
    binding: BindingResolver,
    client: httpx.AsyncClient,
    bundles: BundleReader,
    manifests: HttpManifestSource | None = None,
) -> ActionExecutorLoop | None:
    """The connector action executor loop, or None when it is switched off.

    @spec ACTION-EXECUTOR-1: off by default; with it off the worker claims
    nothing. The executor routes take only the internal worker token, so a
    worker without one cannot run it.

    Tiers. With the executor's connector reads on (the cluster tier, with the
    connector reconciler or, #4800, the executor's own reads while the
    reconcile loop stays off) the loop reads the connector Deployment, which
    the chart lets the worker ``get`` only with the executor enabled, and the
    in-force digest from the same API render the reconciler applies. An
    unreadable Deployment or a digest that does not match refuses
    ``connector_digest_unavailable`` before any sandbox claim. Without either
    (the local tier) there is no Deployment and
    no caller proxy: every restore refuses ``tool_not_grant_bound`` and every
    probe ``connector_digest_unavailable``, which is what the local tier proves
    (ACTION-EXECUTOR-7). No consumer, stream, thread lock or marker is touched.
    """

    if not config.action_executor_enabled:
        return None
    if not config.internal_worker_token:
        logger.warning("action executor enabled without an internal worker token; not started")
        return None
    from .action_digest import agent_deployment_resolver
    from .action_executor_binding import ExecutorBindings
    from .action_executor_loop import ExecutionApi

    deployments = None
    manifest_source = None
    if config.executor_reads_connectors:
        from .connector_k8s import connector_deployments_api

        if not config.connector_reconcile_enabled:
            logger.info(
                "action executor reads connector Deployments by name; connector reconcile loop off"
            )
        deployments = connector_deployments_api()
        manifest_source = (
            manifests
            if manifests is not None
            else HttpManifestSource(
                api_base_url=config.api_base_url,
                api_key=config.api_key,
                release=config.connector_release,
                namespace=config.connector_namespace,
                app_name=config.connector_app_name,
            )
        )
    bindings = ExecutorBindings(
        static_endpoints=config.connector_endpoints is not None,
        binding=binding,
        bundles=bundles,
        manifests=manifest_source,
        release=config.connector_release,
        namespace=config.connector_namespace,
        max_uncompressed_bytes=config.bundle_max_uncompressed_bytes,
        max_compression_ratio=config.bundle_max_compression_ratio,
        max_members=config.bundle_max_members,
    )
    lease_seconds = min(
        _ACTION_EXECUTOR_LEASE_MAX_S,
        int(substrate.claim_timeout_seconds) + _ACTION_EXECUTOR_LEASE_HEADROOM_S,
    )
    return ActionExecutorLoop(
        api=ExecutionApi(
            api_base_url=config.api_base_url,
            api_key=config.api_key,
            worker_token=config.internal_worker_token,
            client=client,
        ),
        substrate=substrate,
        runner=runner,
        killswitch=killswitch,
        deployments=deployments,
        namespace=config.connector_namespace,
        deployment_name=agent_deployment_resolver(
            engine, db_schema=config.db_schema, release=config.connector_release
        ),
        in_force_digest=bindings.in_force_digest,
        executor_boot=bindings.executor_boot,
        grant_signing_key=config.connector_caller_signing_key,
        lease_owner=config.consumer_name,
        lease_seconds=lease_seconds,
        dispatch_deadline_s=_ACTION_EXECUTOR_DISPATCH_DEADLINE_S,
        interval_seconds=_ACTION_EXECUTOR_INTERVAL_S,
        # @spec AUTOMATED-REMEDIATION-12 (E9): the chart's cap, also the API's.
        max_concurrent_sandboxes=config.action_executor_max_concurrent_sandboxes,
    )


def _build_connector_loop(
    config: WorkerConfig,
    engine: AsyncEngine,
    *,
    client: httpx.AsyncClient | None = None,
    manifests: HttpManifestSource | None = None,
) -> ConnectorReconcileLoop | None:
    """The connector reconcile loop, or None when it is switched off.

    Constructed here rather than inside the loop so a bad kubeconfig fails at
    boot, next to the flag that asked for it, instead of once per interval in a
    background task nobody is watching.
    """

    if not config.connector_reconcile_enabled:
        return None
    from .connector_k8s import KubernetesConnectorClient

    return ConnectorReconcileLoop(
        engine=engine,
        source=(
            manifests
            if manifests is not None
            else HttpManifestSource(
                api_base_url=config.api_base_url,
                api_key=config.api_key,
                release=config.connector_release,
                namespace=config.connector_namespace,
                app_name=config.connector_app_name,
            )
        ),
        client=KubernetesConnectorClient(),
        namespace=config.connector_namespace,
        db_schema=config.db_schema,
        interval_seconds=config.connector_reconcile_interval_s,
        probe_trigger=_build_probe_trigger(config, engine, client=client),
    )


def _build_probe_trigger(
    config: WorkerConfig,
    engine: AsyncEngine,
    *,
    client: httpx.AsyncClient | None,
) -> ProbeTrigger | None:
    """The capability probe trigger, or None when no executor could run a probe.

    @spec ACTION-EXECUTOR-13. The probe route takes only the internal worker
    token, and only an enabled executor claims what it creates, so without
    both the reconcile runs exactly as before.
    """

    if not (config.action_executor_enabled and config.internal_worker_token):
        return None
    return ProbeTrigger(
        requester=HttpProbeRequester(
            api_base_url=config.api_base_url,
            api_key=config.api_key,
            worker_token=config.internal_worker_token,
            client=client if client is not None else httpx.AsyncClient(),
        ),
        capabilities=DbCapabilityRows(engine, db_schema=config.db_schema),
        release=config.connector_release,
    )


def _build_e2e_reaper(
    config: WorkerConfig, work_items: WorkItemDispatchClient | None
) -> E2EReaperLoop | None:
    """The end to end namespace reaper (#3245), or None when it is disabled.

    It reads each agent's test cluster kubeconfig from the connector Secret,
    which only the reconciler's Role lets the worker list, and it reads run
    status through the WorkItem client, which needs the internal worker token.
    The chart refuses to render the first misconfiguration. Either one is
    logged rather than failing boot, because the rest of the worker is
    unaffected, and the loop still runs with a cluster source that raises the
    reason, without loading a kube config. Every pass then fails and
    ``curie.e2e.reaper.last_success`` stays 0, so CurieE2EReaperStalled fires
    instead of the reaper going silently missing.
    """

    if not config.e2e_reaper_enabled:
        return None
    from curie_e2e_connector.reaper import Scope

    scope = Scope(
        namespace_prefix=config.e2e_namespace_prefix,
        owner_label_key=config.e2e_owner_label_key,
        owner_label_value=config.e2e_owner_label_value,
    )
    if not config.connector_reconcile_enabled or work_items is None:
        reason = (
            "CURIE_E2E_CONNECTOR_ENABLED needs CURIE_CONNECTOR_RECONCILE for the "
            "connector Secret list grant"
            if not config.connector_reconcile_enabled
            else "it reads run status with the internal worker token, and none is configured"
        )
        logger.error(
            "e2e reaper cannot work: %s; end to end namespaces are left to their TTL "
            "with nothing deleting them, and every pass fails",
            reason,
        )

        def refuse_clusters() -> NoReturn:
            raise RuntimeError(f"e2e reaper is misconfigured: {reason}")

        async def refuse_status(_request_id: uuid.UUID) -> NoReturn:
            raise RuntimeError(f"e2e reaper is misconfigured: {reason}")

        return E2EReaperLoop(
            clusters=refuse_clusters,
            request_status=refuse_status,
            scope=scope,
            interval_s=config.e2e_reaper_interval_s,
        )
    from curie_e2e_connector.registry import RegistrySettings
    from kubernetes import client as k8s_client
    from kubernetes import config as k8s_config

    from .e2e_reaper import connector_secret_clusters, request_status_lookup

    # The same credential the connector reconciler loads (connector_k8s.py).
    try:
        k8s_config.load_incluster_config()  # type: ignore[no-untyped-call]
    except k8s_config.ConfigException:
        k8s_config.load_kube_config()  # type: ignore[no-untyped-call]
    core = k8s_client.CoreV1Api()
    return E2EReaperLoop(
        clusters=lambda: connector_secret_clusters(
            core,
            namespace=config.connector_namespace,
            release=config.connector_release,
            timeout=30,
            registry=RegistrySettings(
                prefix=config.e2e_registry,
                insecure=config.e2e_registry_insecure,
                token_hosts=tuple(
                    host.strip()
                    for host in config.e2e_registry_token_hosts.split(",")
                    if host.strip()
                ),
            ),
        ),
        request_status=request_status_lookup(work_items),
        scope=scope,
        interval_s=config.e2e_reaper_interval_s,
    )


def _build_remediation_cards(
    config: WorkerConfig,
    engine: AsyncEngine,
    sink: ReplySinkRouter,
    card_store: ApprovalCardStore,
) -> RemediationCardLoop | None:
    """The remediation approval card loop, behind the remediation switch.

    @spec AUTOMATED-REMEDIATION-15. Its own observed reply sink and the shared
    ``ApprovalCardStore``, as the publication loop delivers its cards.
    """

    if not config.remediation_enabled:
        return None
    return RemediationCardLoop(
        store=PostgresRemediationCardStore(
            engine, schema=config.db_schema, lease_owner=config.consumer_name
        ),
        replies=ObservedReplySink(sink),
        card_store=card_store,
    )


def _build_remediation_receipts(
    config: WorkerConfig, engine: AsyncEngine, sink: ReplySinkRouter
) -> RemediationReceiptLoop | None:
    """The remediation receipt loop, behind the remediation switch.

    @spec AUTOMATED-REMEDIATION-20. Its own observed reply sink, as the card
    loop has; it needs no card store, since a receipt carries no buttons.
    """

    if not config.remediation_enabled:
        return None
    return RemediationReceiptLoop(
        store=PostgresRemediationReceiptStore(
            engine, schema=config.db_schema, lease_owner=config.consumer_name
        ),
        replies=ObservedReplySink(sink),
    )


def _build_factory_steering(
    config: WorkerConfig,
    engine: AsyncEngine,
    redis_client: AsyncRedis,
    *,
    client: httpx.AsyncClient,
    sink: ReplySinkRouter,
) -> FactorySteeringClient:
    """The kernel's factory run steering client (#5414), always built.

    The mapped root read needs only the database engine, so every worker
    intercepts a factory run's Slack root and never lets it start ordinary
    chat. A worker without the internal worker token refuses such a turn
    locally with ``steering_unconfigured`` instead of asking the API.
    """

    return FactorySteeringClient(
        engine=engine,
        schema=config.db_schema,
        redis=redis_client,
        api_base_url=config.api_base_url,
        worker_token=config.internal_worker_token or None,
        client=client,
        intent_key=config.steering_sent_key,
        replies=ObservedReplySink(sink),
    )


# One read of what a public factory Slack message may show.
_FACTORY_SLACK_FACTS_TIMEOUT_S = 5.0


def _build_factory_slack_progress(
    config: WorkerConfig, engine: AsyncEngine, sink: ReplySinkRouter, client: httpx.AsyncClient
) -> FactorySlackProgressLoop | None:
    """The factory Slack progress loop (#5414), behind the factory Slack progress switch.

    Its own observed reply sink, as the remediation receipt loop has.
    """

    if not config.factory_slack_progress_enabled:
        return None

    async def shareable_facts(work_item_id: uuid.UUID) -> dict[str, Any]:
        """What the API verified a public message may show; empty when it could not."""

        if not config.internal_worker_token:
            return {}
        try:
            response = await client.get(
                f"{config.api_base_url.rstrip('/')}/v1/internal/factory-slack/publication/{work_item_id}",
                headers={"X-Curie-Worker-Token": config.internal_worker_token},
                follow_redirects=False,
                timeout=_FACTORY_SLACK_FACTS_TIMEOUT_S,
            )
            response.raise_for_status()
            facts = response.json()
        except (httpx.HTTPError, ValueError):
            return {}
        return facts if isinstance(facts, dict) else {}

    def pull_request_line(facts: dict[str, Any]) -> str:
        if not facts.get("url"):
            return ""
        line = f"PR #{facts['number']} {facts['url']}"
        if facts.get("checks") in {"pending", "success", "failure", "none"}:
            line += f" (checks: {facts['checks']} on {facts['head_sha'][:12]})"
        return line

    async def publication(work_item_id: uuid.UUID) -> str:
        return pull_request_line(await shareable_facts(work_item_id))

    async def stop_links(work_item_id: uuid.UUID) -> tuple[str, str]:
        facts = await shareable_facts(work_item_id)
        issue, pull = facts.get("issue_url"), facts.get("url")
        return issue if isinstance(issue, str) else "", pull if isinstance(pull, str) else ""

    async def issue_answer(path: str) -> dict[str, Any]:
        """What the API answered at ``path``, empty when it named nothing."""

        response = await client.get(
            f"{config.api_base_url.rstrip('/')}/v1/internal/factory-slack/issue/{path}",
            headers={"X-Curie-Worker-Token": config.internal_worker_token},
            follow_redirects=False,
            timeout=_FACTORY_SLACK_FACTS_TIMEOUT_S,
        )
        response.raise_for_status()
        facts = response.json()
        return facts if isinstance(facts, dict) else {}

    async def issue_facts(path: str) -> PublicIssueReference | None:
        """The issue facts the API answered at ``path``; None when it named none."""

        facts = await issue_answer(path)
        repository_path = facts.get("repository_path")
        issue_id = facts.get("issue_id")
        url = facts.get("issue_url")
        title = facts.get("title")
        if not isinstance(repository_path, str) or not repository_path:
            return None
        if not isinstance(issue_id, str) or not issue_id:
            return None
        if not isinstance(url, str) or not url:
            return None
        return PublicIssueReference(
            repository_path=repository_path,
            issue_id=issue_id,
            url=url,
            title=title if isinstance(title, str) else "",
        )

    async def issue_reference(work_item_id: uuid.UUID) -> PublicIssueReference | None:
        if not config.internal_worker_token:
            return None
        try:
            return await issue_facts(str(work_item_id))
        except (httpx.HTTPError, ValueError):
            return None

    async def titled_issue(work_item_id: uuid.UUID) -> PublicIssueReference | None:
        """The facts with a title the API verified as public; raises when it could not check."""

        return await issue_facts(f"{work_item_id}/title")

    async def root_issue(work_item_id: uuid.UUID) -> PublicIssueReference | None:
        """The facts a root shows now, with a title only where `titled_issue` has one."""

        return await titled_issue(work_item_id) or await issue_facts(str(work_item_id))

    async def asked_questions(
        work_item_id: uuid.UUID, request_id: uuid.UUID
    ) -> PublicQuestions | None:
        """The questions the API verified as public; raises when it could not check."""

        facts = await issue_answer(f"{work_item_id}/questions/{request_id}")
        url, questions = facts.get("issue_url"), facts.get("questions")
        if not isinstance(url, str) or not isinstance(questions, list):
            return None
        shown = tuple(question for question in questions if isinstance(question, str))
        return PublicQuestions(url, shown) if shown else None

    return FactorySlackProgressLoop(
        store=PostgresFactorySlackStore(
            engine,
            schema=config.db_schema,
            lease_owner=config.consumer_name,
            console_origin=config.console_origin,
            answers_in_thread=bool(config.internal_worker_token),
        ),
        public_store=PostgresFactorySlackStore(
            engine,
            schema=config.db_schema,
            lease_owner=config.consumer_name,
            public_role=True,
            publication=publication,
            issue_reference=issue_reference,
            stop_links=stop_links,
            titled_issue=titled_issue if config.internal_worker_token else None,
            root_issue=root_issue if config.internal_worker_token else None,
            asked_questions=asked_questions if config.internal_worker_token else None,
            answers_in_thread=bool(config.internal_worker_token),
        ),
        replies=ObservedReplySink(sink),
        interval_seconds=config.factory_slack_interval_s,
    )


def _publication_creator(
    config: WorkerConfig,
    env: Mapping[str, str],
    approval_client: ApprovalClient,
) -> ApprovalClient | None:
    """Return the kernel's publication creator on substrates that execute publication."""
    if config.publication_enabled and sandbox_substrate(env) in {"kubernetes", "docker"}:
        return approval_client
    return None


def _build_publication_loop(
    config: WorkerConfig,
    env: Mapping[str, str],
    engine: AsyncEngine,
    sink: ReplySinkRouter,
    http: httpx.AsyncClient,
    card_store: ApprovalCardStore,
) -> PublicationReconcileLoop | None:
    """Build the worker-owned publication lane for Kubernetes or local Docker."""

    if not config.publication_enabled:
        return None
    substrate = sandbox_substrate(env)
    namespace = config.publication_namespace
    runner_image = env.get("CURIE_RUNNER_IMAGE", "curie-runner")
    cluster: KubernetesPublicationCluster | DockerPublicationCluster
    resource_builder = None
    if substrate == "kubernetes":
        cluster = KubernetesPublicationCluster(namespace)
    elif substrate == "docker":
        docker_settings = DockerPublicationSettings(
            runner_image=runner_image,
            git_user_name=config.publication_git_user_name,
            git_user_email=config.publication_git_user_email,
            git_timeout_seconds=config.publication_git_command_timeout_seconds,
            ca_bundle_path=config.publication_ca_bundle_path,
            network=config.publication_docker_network or None,
        )
        docker_cluster = DockerPublicationCluster(docker_settings)
        cluster = docker_cluster
        resource_builder = docker_cluster.build_resources
    else:
        return None
    store = PostgresPublicationStore(
        engine,
        schema=config.db_schema,
        lease_owner=config.consumer_name,
        lease_seconds=config.publication_lease_seconds,
        result_max_attempts=config.publication_result_max_attempts,
        reconcile_max_attempts=config.publication_reconcile_max_attempts,
    )
    reconciler = PublicationReconciler(
        store=store,
        credentials=PublicationCredentialClient(
            api_base_url=config.api_base_url,
            worker_token=config.internal_worker_token,
            client=http,
        ),
        cluster=cluster,
        code_host=PublicationCodeHostClient(
            api_base_url=config.api_base_url,
            worker_token=config.internal_worker_token,
            client=http,
        ),
        lineage=PublicationLineageClient(
            api_base_url=config.api_base_url,
            worker_token=config.internal_worker_token,
            client=http,
        ),
        # Publication delivery runs outside the kernel, so it must decorate the
        # shared router independently. The reply observation depth suppresses
        # the HTTP adapter's nested instrumentation and keeps one logical
        # delivery at exactly one span/metric pair.
        replies=ObservedReplySink(sink),
        card_store=card_store,
        transcript=(
            PublicationTranscriptClient(
                api_base_url=config.api_base_url,
                api_key=config.api_key,
                client=http,
            )
            if config.api_key
            else None
        ),
        job_settings=PublicationJobSettings(
            namespace=namespace,
            runner_image=runner_image,
            image_pull_policy=config.publication_image_pull_policy,
            image_pull_secrets=config.publication_image_pull_secrets,
            priority_class_name=config.publication_priority_class_name,
            service_account_name=config.publication_service_account_name,
            owner_name=config.publication_owner_name,
            git_user_name=config.publication_git_user_name,
            git_user_email=config.publication_git_user_email,
            ca_bundle_path=config.publication_ca_bundle_path,
            active_deadline_seconds=(config.publication_job_active_deadline_seconds),
            git_timeout_seconds=config.publication_git_command_timeout_seconds,
            cpu_request=config.publication_cpu_request,
            cpu_limit=config.publication_cpu_limit,
            memory_request=config.publication_memory_request,
            memory_limit=config.publication_memory_limit,
            ephemeral_request=config.publication_ephemeral_request,
            ephemeral_limit=config.publication_ephemeral_limit,
        ),
        resource_builder=resource_builder,
    )
    return PublicationReconcileLoop(
        store=store,
        reconciler=reconciler,
        interval_seconds=config.publication_reconcile_interval_seconds,
    )


async def _run(config: WorkerConfig, env: Mapping[str, str]) -> None:
    """@spec PROTECTED-HOOK-SOURCE-2/10."""
    await assert_worker_schema(config)
    resources = WorkerResources()
    primary: BaseException | None = None
    try:
        rt = build(config, env, resources=resources)
        await _run_runtime(rt, config, resources)
    # retain the primary fault while guaranteed resource cleanup runs.
    except BaseException as error:  # noqa: BLE001
        primary = error
    finally:
        await resources.aclose(primary=primary)
    logging.getLogger("curie_worker").info("worker stopped")


async def _run_runtime(rt: Runtime, config: WorkerConfig, resources: WorkerResources) -> None:
    """@spec PROTECTED-HOOK-SOURCE-2."""

    if rt.attachment_broker is not None:
        await rt.attachment_broker.setup()
        await web.TCPSite(
            rt.attachment_broker, config.attachment_broker_host, config.attachment_broker_port
        ).start()

    loop = asyncio.get_running_loop()

    # A single shutdown flag governs every supervised task. The liveness
    # heartbeat runs on this same event loop, so a wedged loop stops touching the
    # file and the k8s exec probe restarts the pod (issue #71).
    shutdown = asyncio.Event()
    installed_signals: list[signal.Signals] = []

    def _stop() -> None:
        """@spec PROTECTED-HOOK-SOURCE-2."""
        rt.consumer.request_stop()
        rt.killswitch.request_stop()
        rt.eval_consumer.request_stop()
        if rt.deploy_notice_consumer is not None:
            rt.deploy_notice_consumer.request_stop()
        shutdown.set()

    def _remove_signals() -> None:
        """@spec PROTECTED-HOOK-SOURCE-2."""
        for sig in installed_signals:
            loop.remove_signal_handler(sig)

    resources.register_stop("shutdown", _stop)
    resources.register_stop("signal-handlers", _remove_signals)
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, _stop)
        installed_signals.append(sig)

    logging.getLogger("curie_worker").info("worker starting")
    # One-shot, before any consumer reads: rekey approval-card refs left under
    # the pre-#1723 thread key onto their approval id, so an approval that was
    # already pending when this worker rolled can still have its card settled
    # (#1751). It is deliberately NOT supervised or repeated -- it is a boot
    # migration that no-ops once the old key space is empty -- and it is
    # deliberately swallowed: a Valkey blip here must degrade to "those cards
    # stay live until TTL", never to a worker that will not start.
    # It is bounded because the heartbeat has not started yet -- see
    # _CARD_MIGRATION_BUDGET_S.
    async def _run_boot_card_migration() -> None:
        try:
            await asyncio.wait_for(
                rt.card_store.migrate_legacy_thread_keyed_refs(),
                timeout=_CARD_MIGRATION_BUDGET_S,
            )
        except TimeoutError:
            logger.warning(
                "legacy approval card migration exceeded its %.0fs boot budget and was "
                "cut short; any legacy ref it did not reach simply lapses with its TTL",
                _CARD_MIGRATION_BUDGET_S,
            )
        except Exception as exc:
            if is_dependency_not_ready(exc):
                logger.warning(
                    "legacy approval card migration skipped: a dependency is not ready "
                    "yet (expected during startup) cause=%s: %s",
                    type(exc).__name__,
                    " ".join(str(exc).split()),
                )
            else:
                logger.exception("legacy approval card migration failed; continuing boot")

    # One boot sweep before any consumer reads: a run this process's previous
    # incarnation owned is an orphan now (#3076). Swallowed like the migration.
    # Both one-shot boot tasks are independent and run concurrently so both
    # finish before any consumer reads while capping worst-case boot stall to a
    # single budget window instead of the sum of both.
    sweeper = rt.orphan_sweeper

    async def _run_boot_orphan_sweep(active_sweeper: WorkItemOrphanSweeper) -> None:
        try:
            await asyncio.wait_for(active_sweeper.sweep(), timeout=_ORPHAN_SWEEP_BUDGET_S)
        except TimeoutError:
            logger.warning("work-item orphan boot sweep exceeded its budget; the loop resumes it")
        except Exception as exc:
            if is_dependency_not_ready(exc):
                logger.warning(
                    "work-item orphan boot sweep deferred to its loop: a dependency "
                    "is not ready yet (expected during startup) cause=%s: %s",
                    type(exc).__name__,
                    " ".join(str(exc).split()),
                )
            else:
                logger.exception("work-item orphan boot sweep failed; continuing boot")

    if sweeper is not None:
        await asyncio.gather(_run_boot_card_migration(), _run_boot_orphan_sweep(sweeper))
    else:
        await _run_boot_card_migration()
    retention = getattr(rt, "stream_retention", None)
    policy = _supervise_policy(config)

    def launch(name: str, factory: Callable[[], Awaitable[None]]) -> asyncio.Task[None]:
        """@spec PROTECTED-HOOK-SOURCE-2."""
        task = asyncio.create_task(
            _supervise(name, factory, shutdown, **policy), name=f"curie-worker:{name}"
        )
        resources.register_task(name, task)
        return task

    tasks = [
        launch("runs", rt.consumer.run),
        launch("killswitch", rt.killswitch.run),
        launch("evals", rt.eval_consumer.run),
        launch(
            "heartbeat",
            lambda: run_heartbeat(config.heartbeat_file, config.heartbeat_interval_s, shutdown),
        ),
    ]
    tasks.append(
        launch(
            "approval-reference-retention",
            lambda: rt.card_store.run_retention(rt.approval_reference_reader, shutdown),
        )
    )
    if rt.deploy_notice_consumer is not None:
        tasks.append(launch("deploy-notices", rt.deploy_notice_consumer.run))
    if rt.connector_loop is not None:
        tasks.append(launch("connectors", lambda: rt.connector_loop.run_forever(shutdown)))  # type: ignore[union-attr]
    tool_observer = rt.factory_tool_observer
    if tool_observer is not None:
        tasks.append(launch("factory-tools", lambda: tool_observer.run_forever(shutdown)))
    if getattr(rt, "action_executor", None) is not None:
        tasks.append(launch("action-executor", lambda: rt.action_executor.run_forever(shutdown)))  # type: ignore[union-attr]
    if getattr(rt, "e2e_reaper", None) is not None:
        tasks.append(launch("e2e-reaper", lambda: rt.e2e_reaper.run_forever(shutdown)))  # type: ignore[union-attr]
    recovery_gc = getattr(rt, "workspace_recovery_gc", None)
    if recovery_gc is not None:
        interval_s = config.workspace_recovery_collect_interval_s
        tasks.append(
            launch(
                "workspace-recovery-gc",
                lambda: recovery_gc.run_forever(shutdown, interval_s=interval_s),
            )
        )
    candidates_gc = getattr(rt, "publication_candidates_gc", None)
    if candidates_gc is not None:
        candidates_interval_s = config.publication_candidates_collect_interval_s
        tasks.append(
            launch(
                "publication-candidates-gc",
                lambda: candidates_gc.run_forever(shutdown, interval_s=candidates_interval_s),
            )
        )
    if rt.cron_loop is not None:
        tasks.append(launch("cron", lambda: rt.cron_loop.run_forever(shutdown)))  # type: ignore[union-attr]
    if getattr(rt, "publication_loop", None) is not None:
        tasks.append(launch("publications", lambda: rt.publication_loop.run_forever(shutdown)))  # type: ignore[union-attr]
    if getattr(rt, "remediation_cards", None) is not None:
        tasks.append(
            launch("remediation-cards", lambda: rt.remediation_cards.run_forever(shutdown))  # type: ignore[union-attr]
        )
    if getattr(rt, "remediation_receipts", None) is not None:
        tasks.append(
            launch("remediation-receipts", lambda: rt.remediation_receipts.run_forever(shutdown))  # type: ignore[union-attr]
        )
    if getattr(rt, "approval_status", None) is not None:
        tasks.append(
            launch("approval-status", lambda: rt.approval_status.run_forever(shutdown))  # type: ignore[union-attr]
        )
    if getattr(rt, "factory_slack_progress", None) is not None:
        tasks.append(
            launch(
                "factory-slack-progress",
                lambda: rt.factory_slack_progress.run_forever(shutdown),  # type: ignore[union-attr]
            )
        )
    if getattr(rt, "factory_credit", None) is not None:
        tasks.append(
            launch(
                "factory-credit",
                lambda: rt.factory_credit.run_forever(shutdown),  # type: ignore[union-attr]
            )
        )
    if getattr(rt, "provider_probe", None) is not None:
        tasks.append(
            launch(
                "provider-probe",
                lambda: rt.provider_probe.run_forever(shutdown),  # type: ignore[union-attr]
            )
        )
    if sweeper is not None:
        tasks.append(launch("work-item-orphans", lambda: sweeper.run_forever(shutdown)))
    if retention is not None:
        tasks.append(launch("stream-retention", lambda: retention.run_forever(shutdown)))
    # Cancellation returns to the owner without an implicit, unbounded gather join.
    # Each supervisor still contains ordinary failures and preserves sibling isolation.
    await asyncio.wait(tasks)


def main(env: Mapping[str, str] | None = None) -> None:
    resolved = env if env is not None else os.environ
    telemetry = bootstrap_service_telemetry(
        "curie-worker",
        service_version=__version__,
        logger=logging.getLogger("curie_worker"),
        environ=resolved,
    )
    try:
        install_dead_letter_alerting()
        config = WorkerConfig()
        asyncio.run(_run(config, resolved))
    finally:
        telemetry.shutdown()


if __name__ == "__main__":
    main()
