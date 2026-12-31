"""FastAPI application factory and shared-resource lifespan.

The engine, sessionmaker, httpx client, and Langfuse client are created once at
startup and stored on app.state; dependencies (deps.py) read them per request.
"""

import asyncio
import logging
import os
import time
from collections.abc import AsyncIterator, Sequence
from contextlib import AsyncExitStack, asynccontextmanager, suppress
from functools import partial
from typing import Any

import httpx
import redis.asyncio as redis
from curie_channel_gateway.tls import gateway_http_mounts
from curie_internal.valkey import AsyncRedis
from curie_protected_hooks.source_policy_sql import SourceGate
from curie_telemetry import (
    TRACEPARENT_STREAM_FIELD,
    bootstrap_service_telemetry,
    canonicalize_traceparent,
    configure_service_logging,
    extract_trace_context,
    operation_span,
    record_metric,
)
from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import JSONResponse
from opentelemetry.trace import SpanKind, StatusCode
from sqlalchemy import literal, select
from starlette.routing import Match
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from . import __version__, custody_store, oidc, rollout_hold
from .approval_reminders import enqueue_reminder
from .channel_identities import start_static_slack_bootstrap
from .code_host_trust import code_host_verify
from .commitpoller import CommitPoller, GitHubBranchTip
from .config import get_settings
from .db import (
    MAIN_POOL_MAX_OVERFLOW,
    MAIN_POOL_SIZE,
    create_engine,
    create_liveness_engine,
    create_sessionmaker,
    create_source_gate_engine,
    create_voice_retention_engine,
)
from .db_pool_watch import PoolWatch
from .evalqueue import EvalQueue
from .expected_principal import ExpectedPrincipalMiddleware
from .factory_slack_voice import build_slack_voice, stop_pump
from .factory_voice_retention import purge_expired_drafts
from .forges.registry import forges_registry
from .github_app import credentials_for, log_credential_path
from .github_checks import GitHubStatusReporter
from .github_review_store import GitHubReviewReconciler
from .graveyardwatcher import GraveyardWatcher
from .identity.http_approval import http_expiry_owner, identity_runtime
from .identity.http_approval_answer import approved_resume_authority
from .identity.http_initializer import (
    configured_http_identity_runtime,
    load_provider_tls_context,
)
from .identity.http_invocation import HttpInvocationRuntime
from .identity.http_resume_publication import http_resume_owner
from .identity.http_transport import HttpIdentityClient
from .identity_fence import IdentityFenceMiddleware
from .k8s import build_lazy_pod_lister, build_lazy_pod_log_reader
from .killswitch import KillSwitch
from .langfuse import LangfuseClient, LangfuseUnavailableError
from .lineage_reconciler import start_lineage_reconciler, start_rule_settlement
from .models import Agent
from .personal_custody_reconciler import start_personal_custody_reconciler
from .protected_reconciler import ProtectedAdmissionReconciler
from .remediation_admission import reconcile_admissions
from .resumequeue import ResumeQueue
from .resumereconciler import ResumeReconciler
from .routers import (
    action_executions,
    actions,
    agent_access,
    agents,
    approval_recovery,
    approvals,
    attachment_access,
    bundles,
    channel_identities,
    channel_read,
    channel_turns,
    channels,
    cluster_message_replies,
    coding_instructions,
    config,
    connector_proof_keys,
    connector_proofs,
    console,
    control,
    coworker_team_backfill,
    coworker_teams,
    deploy_targets,
    deployments,
    directory,
    evals,
    factory_autonomy,
    factory_decisions,
    factory_facts,
    factory_slack,
    factory_status,
    forge_credential_health,
    gitflow_routing,
    github,
    github_reviews,
    hook_fire,
    hook_source_policy,
    hook_wake,
    hooks,
    identity,
    identity_admin,
    identity_approvals,
    identity_authority,
    identity_connect,
    identity_me,
    identity_operator,
    memory,
    memory_rules,
    observability,
    personal_enrollments,
    provider_installations,
    publication_candidates,
    publication_candidates_access,
    publication_code_host,
    publication_precheck,
    publication_ui_evidence,
    publications,
    remediation_nominations,
    remediation_policy,
    remediation_qualifications,
    remediation_receipts,
    runs,
    schedules,
    signals,
    state,
    teams,
    thread_attachments,
    turn_progress,
    work_item_issue,
    work_item_outcomes,
    work_items,
    workspace_recovery,
    workspace_recovery_access,
    workspaces,
)
from .schema_compat import assert_servable
from .slack_approvers import build_approver_set_selector
from .storage import build_bundle_store
from .sweeper import run_expiry_sweeper
from .threadreset import ThreadResetRequests
from .ui_evidence_reconciler import start_ui_evidence_reconciler
from .workitem_reconciler import WorkItemReconciler

_LOG = logging.getLogger("curie_api")


def _validate_forwarded_allow_ips() -> None:
    """Require socket peer identity for every console request budget."""
    if os.environ.get("FORWARDED_ALLOW_IPS", ""):
        raise RuntimeError("FORWARDED_ALLOW_IPS must be empty")


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    """@spec PROTECTED-HOOK-SOURCE-2/10."""
    _validate_forwarded_allow_ips()
    settings = get_settings()
    # Fail closed when this image cannot serve the live schema. Migrations are
    # applied by the upgrade Job / curie-migrate, never here (#2300).
    await assert_servable()
    engine = create_engine()
    app.state.engine = engine
    app.state.sessionmaker = create_sessionmaker(engine)
    # The pool watch (#5995) registers its pool listeners here, before any
    # startup task can check a connection out of the main pool, so every
    # holder is known to it. It needs the liveness pool, which opens no
    # connection until first use. Sampling starts at the end of startup.
    liveness_engine = create_liveness_engine()
    app.state.liveness_engine = liveness_engine
    app.state.liveness_sessionmaker = create_sessionmaker(liveness_engine)
    db_pool_watch = PoolWatch(
        engine,
        app.state.liveness_sessionmaker,
        MAIN_POOL_SIZE + MAIN_POOL_MAX_OVERFLOW,
        settings,
    )
    app.state.db_pool_watch = db_pool_watch
    # The factory's forge registry, built once from CURIE_FORGES (#4397), so a
    # config the registry refuses fails boot rather than the first factory pass.
    app.state.forges = forges_registry(settings)
    # The shared client reaches the code host, so it trusts the operator's
    # code host CA bundle as well as the public roots (#3831).
    http_client = httpx.AsyncClient(
        timeout=10.0,
        verify=code_host_verify(settings),
        mounts=gateway_http_mounts(settings.channel_gateway_url),
    )
    app.state.http_client = http_client
    app.state.langfuse = LangfuseClient(settings, http_client)
    store = build_bundle_store(settings)
    await store.ensure_bucket()
    app.state.bundle_store = store
    # Lazy: resolving the cluster/credentials is deferred to the first pod-log
    # read so an absent/expired credential does not surface as a boot-time ERROR
    # for a proxy most runs never touch.
    app.state.pod_log_reader = build_lazy_pod_log_reader(settings.kube_config_path)
    app.state.pod_lister = build_lazy_pod_lister(settings.kube_config_path)
    valkey: redis.Redis = AsyncRedis.from_url(
        settings.valkey_dsn(), **settings.valkey_client_options()
    )
    app.state.valkey = valkey
    credential_valkey = AsyncRedis.from_url(
        settings.valkey_dsn(), retry_reads=False, **settings.valkey_client_options()
    )
    app.state.credential_valkey = credential_valkey
    app.state.kill_switch = KillSwitch(valkey)
    app.state.thread_reset_requests = ThreadResetRequests(valkey)
    app.state.eval_queue = EvalQueue(valkey)
    from .deploy_notice import DeployNoticeQueue

    app.state.deploy_notice_queue = DeployNoticeQueue(
        valkey, settings.deploy_notice_stream_name(), app.state.sessionmaker
    )
    app.state.deploy_notice_reconciler_task = (
        asyncio.create_task(
            app.state.deploy_notice_queue.run_forever(settings.deploy_notice_reconciler_interval_s)
        )
        if settings.deploy_notice_reconciler_enabled
        else None
    )
    # resume_dead_letter_stream stays the narrower override that wins when set;
    # its fallback is now the unified graveyard name (which honors
    # CURIE_DEAD_LETTER_STREAM / CURIE_STREAM via the shared derivation, #668)
    # instead of letting ResumeQueue re-derive `<runs_stream>:dead` from the base
    # stream alone -- so the backstop scans the SAME graveyard the worker writes.
    app.state.resume_queue = ResumeQueue(
        valkey,
        stream=settings.runs_stream,
        dead_letter_stream=settings.resume_dead_letter_stream or settings.dead_letter_stream_name(),
        # @spec HTTP-APPROVAL-CONTINUITY-8/11: selected resumes are built and
        # authorized by the API owner; an approved row also needs the preserved
        # answering actor's fresh approver authority.
        approvals=http_resume_owner(app.state, approved=approved_resume_authority(app.state)),
    )
    # @spec HTTP-APPROVAL-CONTINUITY-10: the only writer that may expire a selected row.
    app.state.http_approval_expiry = http_expiry_owner(app.state)
    app.state.github_review_reconciler = GitHubReviewReconciler(
        app.state.sessionmaker,
        valkey,
        settings,
        http_client,
    )
    app.state.github_review_reconciler_task = (
        asyncio.create_task(app.state.github_review_reconciler.run_forever())
        if settings.github_review_ingress_enabled
        and settings.github_review_reconciler_interval_s > 0
        else None
    )
    # Authorization and freshness policy use authenticated gateway membership ports.
    app.state.approver_sets = build_approver_set_selector(http_client, settings)
    # Declarations reserve identities; only the gateway or dispatcher can later
    # attest provider availability. Bootstrap never reads a provider token.
    app.state.static_slack_bootstrap_task = await start_static_slack_bootstrap(
        app.state.sessionmaker, settings
    )
    app.state.github_reporter = GitHubStatusReporter(
        http_client,
        api_url=settings.github_api_url,
        token=settings.github_token,
        context=settings.eval_check_context,
    )
    # The resume reconciler (#411) backstops a failed inline resume enqueue by
    # periodically re-enqueuing owed wakes. It enqueues via resume_queue (which
    # uses the valkey client), so it is cancelled BEFORE valkey.aclose() below.
    reconciler = ResumeReconciler(
        app.state.sessionmaker,
        app.state.resume_queue,
        interval_seconds=settings.resume_reconciler_interval_seconds,
        grace_seconds=settings.resume_reconciler_grace_seconds,
        max_age_seconds=settings.resume_reconciler_max_age_seconds,
        batch_limit=settings.resume_reconciler_batch_limit,
        dead_letter_scan_limit=settings.resume_dead_letter_scan_limit,
        identity_runtime=identity_runtime(app.state),
    )
    app.state.resume_reconciler = reconciler
    work_item_reconciler = WorkItemReconciler(
        app.state.sessionmaker,
        valkey,
        settings,
    )
    app.state.work_item_reconciler = work_item_reconciler
    app.state.work_item_reconciler_task = (
        asyncio.create_task(work_item_reconciler.run_forever())
        if settings.work_item_reconciler_enabled
        else None
    )
    from . import factory_poll_intake

    app.state.factory_poll_intake_task = (
        asyncio.create_task(factory_poll_intake.run_forever(app.state.sessionmaker, settings))
        if settings.work_item_reconciler_enabled
        and settings.factory_enabled
        and settings.factory_intake == "poll"
        else None
    )
    app.state.work_item_status_comments_task = (
        asyncio.create_task(work_item_reconciler.run_status_comments_forever())
        if settings.work_item_reconciler_enabled
        else None
    )
    app.state.resume_reconciler_task = (
        asyncio.create_task(reconciler.run_forever())
        if settings.resume_reconciler_enabled
        else None
    )
    app.state.lineage_reconciler_task = start_lineage_reconciler(
        app.state.sessionmaker, settings, http_client, valkey
    )
    # ADR 0287 (#5796): runs whatever the reconciler switches say.
    app.state.rule_settlement_task = start_rule_settlement(app.state.sessionmaker, settings)
    app.state.ui_evidence_reconciler_task = start_ui_evidence_reconciler(
        app.state.sessionmaker, settings, http_client
    )
    # Personal grant custody (#5377): the Secret store exists only when a grant
    # namespace is configured, and its cleanup loop is independent of the factory.
    app.state.custody_store = custody_store.build_custody_secret_store(settings)
    app.state.personal_custody_reconciler_task = start_personal_custody_reconciler(
        app.state.sessionmaker, settings, app.state.custody_store
    )
    app.state.rollout_hold = rollout_hold.build_rollout_hold(settings)
    rollout_hold.install(app.state.rollout_hold)
    # The expiry sweeper (#412) flips lapsed pending approvals and resumes their
    # stranded sessions. It shares this lifecycle's resources (sessionmaker,
    # resume_queue); interval <= 0 disables it (no task started).
    sweeper_stop: asyncio.Event | None = None
    if settings.approval_sweep_interval_s > 0:
        sweeper_stop = asyncio.Event()
        app.state.sweeper_task = asyncio.create_task(
            run_expiry_sweeper(
                app.state.sessionmaker,
                app.state.resume_queue,
                settings.approval_sweep_interval_s,
                sweeper_stop,
                publication_patch_retention_seconds=(settings.publication_patch_retention_seconds),
                http_expiry=app.state.http_approval_expiry,
                identity_runtime=identity_runtime(app.state),
                reminder_enqueue=(
                    partial(enqueue_reminder, valkey, settings.runs_stream)
                    if settings.approval_reminders_enabled
                    else None
                ),
                remediation_admissions=(
                    partial(
                        reconcile_admissions,
                        store=app.state.bundle_store,
                        kill_switch=app.state.kill_switch,
                        identity_runtime=identity_runtime(app.state),
                    )
                    if settings.remediation_enabled and settings.action_executor_enabled
                    else None
                ),
            )
        )
    else:
        app.state.sweeper_task = None
    # The dead-letter graveyard watcher (#531): read-only reader on
    # <runs_stream>:dead that alerts on each new dead-letter. Interval <= 0
    # disables it. Read-only, so it needs no ordering vs valkey.aclose() beyond
    # being cancelled before it.
    if settings.dead_letter_watch_interval_s > 0:
        watcher = GraveyardWatcher(
            valkey,
            stream=settings.dead_letter_stream_name(),
            interval_seconds=settings.dead_letter_watch_interval_s,
        )
        app.state.graveyard_watcher = watcher
        app.state.graveyard_watcher_task = asyncio.create_task(watcher.run_forever())
    else:
        app.state.graveyard_watcher_task = None
    # Commit polling (#1239): the deploy path for a cluster that cannot receive
    # a GitHub webhook. Interval <= 0 disables it, which is the default -- an
    # install whose webhook works needs nothing here, and polling would only
    # add GitHub API calls. It reuses the credential resolver and the ordinary
    # process_push, so it cannot disagree with the webhook about what a push
    # means.
    if settings.commit_poll_interval_s > 0:
        poller = CommitPoller(
            session_factory=app.state.sessionmaker,
            store=app.state.bundle_store,
            settings=settings,
            eval_queue=app.state.eval_queue,
            notice_queue=app.state.deploy_notice_queue,
            tips=GitHubBranchTip(settings, credentials_for(settings)),
            interval_seconds=settings.commit_poll_interval_s,
        )
        app.state.commit_poller = poller
        app.state.commit_poller_task = asyncio.create_task(poller.run_forever())
    else:
        app.state.commit_poller_task = None
    telemetry = bootstrap_service_telemetry(
        "curie-api",
        service_version=__version__,
        logger=logging.getLogger("curie_api"),
        environ=os.environ,
        level=settings.log_level.upper(),
    )
    # Keep access and error records at INFO on the shared telemetry handlers.
    configure_service_logging(
        logging.getLogger("uvicorn"),
        service_name="curie-api",
        logger_provider=telemetry.logger_provider,
        level=logging.INFO,
    )
    app.state.telemetry = telemetry
    for limit in ("value", "namespace"):
        record_metric(
            "curie.history.persistence.failure",
            0,
            attributes={
                "service.name": "curie-api",
                "source": "state-api",
                "outcome": "capacity",
                "limit": limit,
            },
        )
    async with AsyncExitStack() as source_resources:
        source_resources.push_async_callback(liveness_engine.dispose)
        source_gate_engine = create_source_gate_engine()
        source_resources.push_async_callback(source_gate_engine.dispose)
        app.state.source_gate = SourceGate(source_gate_engine)
        # @spec PROTECTED-HOOK-LANE-4: one admission reconciler per process, inside
        # the source resource scope, stopped before Valkey and the engines close.
        protected_reconciler = ProtectedAdmissionReconciler(
            lambda: get_settings().protected_runtime_dir
        )
        app.state.protected_admission_reconciler = protected_reconciler
        protected_reconciler.start()
        from .github_factory_review import github_voice_runtime

        slack_voice = build_slack_voice(settings, app.state.sessionmaker, valkey, http_client)
        app.state.factory_slack_voice = slack_voice
        voice_task = asyncio.create_task(slack_voice.pump()) if slack_voice is not None else None
        voice_purge = asyncio.create_task(
            purge_expired_drafts(
                create_voice_retention_engine(), enabled=settings.factory_voice_enabled
            )
        )
        app.state.voice_retention_task = voice_purge
        # Feeds /ready and /health from the main pool's turnover (#5995).
        # Sampling starts last, right before the try, and stops first in its
        # finally: the main engine is disposed inside that finally, before
        # this exit stack unwinds, so an exit stack callback would stop it too
        # late.
        db_pool_watch.start()
        try:
            async with github_voice_runtime(settings, app.state.sessionmaker, http_client) as voice:
                app.state.github_voice = voice
                yield
        finally:
            await db_pool_watch.stop()
            await stop_pump(voice_task)
            voice_purge.cancel()
            with suppress(asyncio.CancelledError):
                await voice_purge
            await protected_reconciler.stop()
            notice_task = app.state.deploy_notice_reconciler_task
            if notice_task is not None:
                notice_task.cancel()
                try:
                    await notice_task
                except asyncio.CancelledError:
                    pass
            # Holds a session while it retries, so it stops before engine.dispose().
            bootstrap_task = getattr(app.state, "static_slack_bootstrap_task", None)
            if bootstrap_task is not None:
                bootstrap_task.cancel()
                try:
                    await bootstrap_task
                except asyncio.CancelledError:
                    pass
            review_task = getattr(app.state, "github_review_reconciler_task", None)
            if review_task is not None:
                review_task.cancel()
                try:
                    await review_task
                except asyncio.CancelledError:
                    pass
            # These background loops use Valkey and the database, so stop them
            # before closing either resource.
            intake_task = getattr(app.state, "factory_poll_intake_task", None)
            if intake_task is not None:
                intake_task.cancel()
                try:
                    await intake_task
                except asyncio.CancelledError:
                    pass
            status_task = getattr(app.state, "work_item_status_comments_task", None)
            if status_task is not None:
                status_task.cancel()
                try:
                    await status_task
                except asyncio.CancelledError:
                    pass
            work_item_task = getattr(app.state, "work_item_reconciler_task", None)
            if work_item_task is not None:
                work_item_task.cancel()
                try:
                    await work_item_task
                except asyncio.CancelledError:
                    pass
            await work_item_reconciler.aclose()
            custody_task = getattr(app.state, "personal_custody_reconciler_task", None)
            if custody_task is not None:
                custody_task.cancel()
                try:
                    await custody_task
                except asyncio.CancelledError:
                    pass
            rollout_hold.uninstall(app.state.rollout_hold)
            evidence_task = getattr(app.state, "ui_evidence_reconciler_task", None)
            if evidence_task is not None:
                evidence_task.cancel()
                try:
                    await evidence_task
                except asyncio.CancelledError:
                    pass
            for name in ("lineage_reconciler_task", "rule_settlement_task"):
                lineage_task = getattr(app.state, name, None)
                if lineage_task is not None:
                    lineage_task.cancel()
                    try:
                        await lineage_task
                    except asyncio.CancelledError:
                        pass
            task = getattr(app.state, "resume_reconciler_task", None)
            if task is not None:
                task.cancel()
                try:
                    await task
                except asyncio.CancelledError:
                    pass
            # Stop the sweeper BEFORE closing valkey/engine so an in-flight pass does
            # not race the closed clients. The wait-first loop wakes immediately on
            # stop.set(); wait_for already cancels on timeout, so suppressing
            # TimeoutError/CancelledError is the whole teardown.
            if sweeper_stop is not None:
                sweeper_stop.set()
                try:
                    await asyncio.wait_for(app.state.sweeper_task, 5.0)
                except (TimeoutError, asyncio.CancelledError):
                    pass
            # Read-only, so simply cancel it before closing valkey.
            watcher_task = getattr(app.state, "graveyard_watcher_task", None)
            if watcher_task is not None:
                watcher_task.cancel()
                try:
                    await watcher_task
                except asyncio.CancelledError:
                    pass
            # Cancelled before engine.dispose(): a poll pass mid-deploy holds a
            # session, and disposing the engine underneath it would raise on the
            # way out rather than shutting down cleanly.
            poller_task = getattr(app.state, "commit_poller_task", None)
            if poller_task is not None:
                poller_task.cancel()
                try:
                    await poller_task
                except asyncio.CancelledError:
                    pass
            try:
                await credential_valkey.aclose()
                await valkey.aclose()
                await http_client.aclose()
                await engine.dispose()
            finally:
                telemetry.shutdown()


def configure_logging(level: str | None = None) -> logging.Logger:
    """Give this service's loggers a level and a handler (#1270).

    `uvicorn curie_api.main:app` configures only the `uvicorn*` loggers and no
    root entry, so `curie_api.*` has an effective level of WARNING and no
    handler -- every INFO record in the service is dropped by the last-resort
    handler. That is production, not a local artifact: the Dockerfile runs bare
    uvicorn.

    Scoped to the `curie_api` logger rather than root, and `propagate` is off:
    configuring root would fight uvicorn's own dictConfig and anything the OTel
    wiring later attaches, and leaving propagation on would double-emit every
    record through whatever root ends up with.

    Idempotent. Tests construct many apps in one process, and a handler added
    per construction would multiply every line.
    """

    resolved = (level or get_settings().log_level).upper()
    return configure_service_logging(
        logging.getLogger("curie_api"),
        service_name="curie-api",
        level=resolved,
    )


class _RouteTrieNode:
    __slots__ = ("literal", "param", "exact", "prefix_wildcards")

    def __init__(self) -> None:
        self.literal: dict[str, _RouteTrieNode] = {}
        self.param: _RouteTrieNode | None = None
        self.exact: list[tuple[int, Any, bool]] = []
        self.prefix_wildcards: list[tuple[int, Any, bool]] = []


def _flatten_routes(routes: Sequence[Any]) -> list[tuple[Any, bool]]:
    """Unwrap ``_IncludedRouter`` entries while preserving declaration order.

    Returns ``(route, allow_partial)`` pairs: direct top-level routes record a
    ``Match.PARTIAL`` fallback template, whereas routes unwrapped from an
    ``_IncludedRouter`` only record ``Match.FULL`` (matching ``_route_template``).
    """

    flattened: list[tuple[Any, bool]] = []
    for route in routes:
        included = getattr(route, "original_router", None)
        if included is not None and not getattr(route, "path", None):
            for candidate in getattr(included, "routes", ()):
                flattened.append((candidate, False))
        else:
            flattened.append((route, True))
    return flattened


class _RouteTemplateIndex:
    """Segment-trie + static fast-path index mirroring ``_route_template``."""

    def __init__(self, routes: Sequence[Any]) -> None:
        self._indexed_len = len(routes)
        self._root = _RouteTrieNode()
        self._fallbacks: list[tuple[int, Any, bool]] = []
        self._static_full: dict[tuple[str, str], str] = {}
        static_candidates: list[tuple[str, Sequence[str]]] = []

        for idx, (route, allow_partial) in enumerate(_flatten_routes(routes)):
            path = getattr(route, "path", None)
            has_wrapper = getattr(route, "original_router", None) is not None
            if not isinstance(path, str) or not path.startswith("/") or has_wrapper:
                self._fallbacks.append((idx, route, allow_partial))
                continue
            segments = path.split("/")[1:]
            node = self._root
            is_prefix_wildcard = False
            for seg in segments:
                if ":path}" in seg:
                    node.prefix_wildcards.append((idx, route, allow_partial))
                    is_prefix_wildcard = True
                    break
                if "{" in seg:
                    if node.param is None:
                        node.param = _RouteTrieNode()
                    node = node.param
                else:
                    child = node.literal.get(seg)
                    if child is None:
                        child = _RouteTrieNode()
                        node.literal[seg] = child
                    node = child
            if not is_prefix_wildcard:
                node.exact.append((idx, route, allow_partial))
                if "{" not in path:
                    methods = getattr(route, "methods", None)
                    if methods:
                        static_candidates.append((path, tuple(methods)))

        if not self._fallbacks:
            for path, methods in static_candidates:
                for method in methods:
                    key = (method, path)
                    if key not in self._static_full:
                        self._static_full[key] = self._match_candidates(
                            {"type": "http", "method": method, "path": path}, path
                        )

    def matches_routes(self, routes: Sequence[Any]) -> bool:
        return len(routes) == self._indexed_len

    def resolve(self, scope: Scope) -> str:
        path = scope.get("path", "")
        method = scope.get("method", "")
        if not self._fallbacks:
            hit = self._static_full.get((method, path))
            if hit is not None:
                return hit
        return self._match_candidates(scope, path)

    def _match_candidates(self, scope: Scope, path: str) -> str:
        candidates: list[tuple[int, Any, bool]] = list(self._fallbacks)
        if path.startswith("/"):
            segments = path.split("/")[1:]
            nodes: list[_RouteTrieNode] = [self._root]
            for seg in segments:
                next_nodes: list[_RouteTrieNode] = []
                for node in nodes:
                    if node.prefix_wildcards:
                        candidates.extend(node.prefix_wildcards)
                    lit = node.literal.get(seg)
                    if lit is not None:
                        next_nodes.append(lit)
                    if node.param is not None:
                        next_nodes.append(node.param)
                nodes = next_nodes
                if not nodes:
                    break
            for node in nodes:
                if node.prefix_wildcards:
                    candidates.extend(node.prefix_wildcards)
                if node.exact:
                    candidates.extend(node.exact)
        if not candidates:
            return "unmatched"
        if len(candidates) > 1:
            candidates.sort(key=lambda item: item[0])
        return _match_route_entries(candidates, scope)


def _match_route_entries(entries: Sequence[tuple[int, Any, bool]], scope: Scope) -> str:
    partial: str | None = None
    for _idx, route, allow_partial in entries:
        match, _child_scope = route.matches(scope)
        if match is Match.FULL:
            path = getattr(route, "path", None)
            if path:
                return str(path)
            included = getattr(route, "original_router", None)
            for candidate in getattr(included, "routes", ()):
                candidate_match, _ = candidate.matches(scope)
                candidate_path = getattr(candidate, "path", None)
                if candidate_match is Match.FULL and candidate_path:
                    return str(candidate_path)
                if candidate_match is Match.PARTIAL and candidate_path:
                    partial = str(candidate_path)
        elif match is Match.PARTIAL and allow_partial:
            path = getattr(route, "path", None)
            if path:
                partial = str(path)
    return partial or "unmatched"


def _route_template(app: FastAPI, request: Request) -> str:
    """Resolve a bounded route template without using identifier-bearing paths."""

    return _match_route_entries([(i, r, True) for i, r in enumerate(app.routes)], request.scope)


_HTTP_METHOD_DOMAIN = frozenset({"GET", "POST", "PUT", "PATCH", "DELETE", "OPTIONS", "HEAD"})


def _metric_http_method(method: str) -> str:
    """Map arbitrary HTTP tokens onto the metric schema's finite domain."""

    normalized = method.upper()
    return normalized if normalized in _HTTP_METHOD_DOMAIN else "OTHER"


class HttpTelemetryMiddleware:
    def __init__(self, app: ASGIApp, *, application: FastAPI) -> None:
        self.app = app
        self.application = application
        self._route_index: _RouteTemplateIndex | None = None

    def _resolve_operation(self, scope: Scope) -> str:
        routes = self.application.routes
        index = self._route_index
        if index is None or not index.matches_routes(routes):
            index = _RouteTemplateIndex(routes)
            self._route_index = index
        return index.resolve(scope)

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return
        request = Request(scope)
        operation = self._resolve_operation(scope)
        inbound_traceparent = request.headers.get(TRACEPARENT_STREAM_FIELD)
        canonical_traceparent = canonicalize_traceparent(inbound_traceparent)
        parent = extract_trace_context(
            {TRACEPARENT_STREAM_FIELD: canonical_traceparent}
            if canonical_traceparent is not None
            else {}
        )
        diagnostic = (
            "trace.context.missing"
            if inbound_traceparent is None
            else "trace.context.malformed"
            if canonical_traceparent is None
            else None
        )
        active_attributes = {
            "service.name": "curie-api",
            "operation": operation,
            "role": "server",
            "source": _metric_http_method(request.method),
        }
        started = time.monotonic()
        status_code = 500
        record_metric("curie.http.server.active", 1, attributes=active_attributes)
        try:
            with operation_span(
                "http.server.request",
                kind=SpanKind.SERVER,
                parent=parent,
                attributes=active_attributes,
            ) as span:
                if diagnostic is not None:
                    span.add_event(diagnostic)

                async def observe_send(message: Message) -> None:
                    nonlocal status_code
                    if message["type"] == "http.response.start":
                        status_code = message["status"]
                        if status_code >= 500 and hasattr(span, "set_status"):
                            span.set_status(StatusCode.ERROR)
                        _LOG.info(
                            "http request completed method=%s route=%s status_class=%s",
                            _metric_http_method(request.method),
                            operation,
                            f"{status_code // 100}xx",
                        )
                    await send(message)

                await self.app(scope, receive, observe_send)
        finally:
            outcome = f"{status_code // 100}xx" if 100 <= status_code < 600 else "5xx"
            completed_attributes = {**active_attributes, "outcome": outcome}
            record_metric("curie.http.server.request", attributes=completed_attributes)
            record_metric(
                "curie.http.server.request.duration",
                time.monotonic() - started,
                attributes=completed_attributes,
            )
            record_metric("curie.http.server.active", -1, attributes=active_attributes)


# @spec HTTP-INVOCATION-EXECUTION-15
def create_app(
    *,
    http_identity_runtime: HttpInvocationRuntime | None = None,
    http_identity_client: HttpIdentityClient | None = None,
) -> FastAPI:
    if (
        (
            http_identity_runtime is not None
            and type(http_identity_runtime) is not HttpInvocationRuntime
        )
        or (
            http_identity_client is not None
            and type(http_identity_client) is not HttpIdentityClient
        )
        or (http_identity_client is not None and http_identity_runtime is None)
    ):
        raise ValueError("invalid_http_invocation_runtime") from None

    @asynccontextmanager
    async def initialized_lifespan(app: FastAPI) -> AsyncIterator[None]:
        """@spec HTTP-INVOCATION-EXECUTION-15."""
        client = http_identity_client
        if http_identity_runtime is not None and client is None:
            client = HttpIdentityClient(
                admission_wait_seconds=float(
                    get_settings().http_identity_admission_wait_seconds
                ),
            )
        app.state.http_identity_runtime = http_identity_runtime
        app.state.http_identity_client = client
        async with AsyncExitStack() as resources:
            if client is not None:
                await resources.enter_async_context(client)
            async with lifespan(app):
                yield

    configure_logging()
    # Which credential the platform will clone with (ADR-0092, #1262). One
    # line, no secret, and a warning when the App is set up only halfway.
    log_credential_path(get_settings())
    # And whether an enabled OIDC login admits everyone its IdP signs in.
    oidc.log_admission_policy(get_settings())
    # Curie owns the redacted, closed-vocabulary HTTP telemetry below. FastAPI's
    # native telemetry otherwise inserts a second server/operation span and
    # configures independent exporters around that boundary (#4410).
    app = FastAPI(
        title="Curie API",
        version="0.1.0",
        lifespan=initialized_lifespan,
        telemetry={
            "tracing": False,
            "metrics": False,
            "logs": False,
            "operation_spans": False,
            "auto_configure": False,
        },
    )

    @app.get(
        "/health",
        tags=["health"],
        responses={503: {"description": "Database pool is wedged"}},
    )
    async def health(request: Request) -> dict[str, str]:
        # In memory only: the pool watch decided this at its last tick (#5995).
        # An app served without its lifespan has no watch, which is healthy.
        watch = getattr(request.app.state, "db_pool_watch", None)
        failure = watch.liveness_failure() if watch is not None else None
        if failure is not None:
            raise HTTPException(status_code=503, detail=failure)
        return {"status": "ok"}

    @app.get(
        "/ready",
        tags=["health"],
        responses={503: {"description": "Database is unavailable or its pool is exhausted"}},
    )
    async def ready(request: Request) -> dict[str, str]:
        try:
            async with asyncio.timeout(2):
                async with request.app.state.liveness_sessionmaker() as session:
                    # Lightweight constant probe against the agents table: verifies
                    # connectivity and SELECT privilege without loading JSONB columns
                    # or channel relationships.
                    await session.execute(select(literal(1)).select_from(Agent).limit(1))
        except Exception:  # noqa: BLE001 - existing broad catch retained
            raise HTTPException(
                status_code=503,
                detail="Database is unavailable",
            ) from None
        watch = getattr(request.app.state, "db_pool_watch", None)
        failure = watch.readiness_failure() if watch is not None else None
        if failure is not None:
            raise HTTPException(status_code=503, detail=failure)
        return {"status": "ok"}

    app.include_router(config.router)
    app.include_router(connector_proof_keys.router)
    app.include_router(connector_proofs.router)
    app.include_router(connector_proofs.internal_router)
    app.include_router(console.router)
    app.include_router(agents.router)
    app.include_router(hook_source_policy.router)
    app.include_router(remediation_policy.router)
    app.include_router(remediation_nominations.router)
    app.include_router(remediation_qualifications.router)
    app.include_router(remediation_receipts.router)
    app.include_router(deployments.router)
    app.include_router(bundles.router)
    app.include_router(deploy_targets.router)
    app.include_router(github.router)
    app.include_router(github_reviews.router)
    app.include_router(gitflow_routing.router)
    app.include_router(observability.router)
    app.include_router(control.router)
    app.include_router(evals.router)
    app.include_router(runs.router)
    app.include_router(schedules.router)
    app.include_router(signals.router)
    app.include_router(hook_fire.router)
    app.include_router(hook_wake.admin_router)
    # Before `state.router`, so `_rules` never reaches the key/value namespace routes (#5801).
    app.include_router(state.rules_router)
    app.include_router(state.router)
    app.include_router(state.internal_router)
    app.include_router(state.released_router)
    app.include_router(thread_attachments.internal_router)
    app.include_router(memory.router)
    app.include_router(memory_rules.router)
    app.include_router(memory_rules.decision_router)
    # BEFORE approvals.router: GET /approvals/identity-report would otherwise
    # be matched by GET /approvals/{approval_id} and fail as a bad uuid.
    app.include_router(approval_recovery.router)
    app.include_router(approvals.router)
    app.include_router(actions.router)
    app.include_router(actions.undo_router)
    app.include_router(action_executions.probe_router)
    app.include_router(action_executions.router)
    app.include_router(action_executions.receipt_router)
    app.include_router(publication_precheck.router)
    app.include_router(publications.router)
    app.include_router(publications.internal_router)
    app.include_router(publication_code_host.router)
    app.include_router(publication_ui_evidence.router)
    app.include_router(work_item_issue.router)
    app.include_router(work_item_issue.internal_router)
    app.include_router(factory_slack.internal_router)
    app.include_router(attachment_access.router)
    app.include_router(attachment_access.internal_router)
    app.include_router(channel_read.router)
    app.include_router(channel_read.internal_router)
    app.include_router(work_items.router)
    app.include_router(factory_autonomy.router)
    app.include_router(coworker_teams.router)
    app.include_router(coworker_team_backfill.router)
    app.include_router(factory_decisions.router)
    app.include_router(factory_facts.router)
    app.include_router(factory_status.router)
    app.include_router(forge_credential_health.router)
    app.include_router(turn_progress.router)
    app.include_router(channel_turns.router)
    app.include_router(work_item_outcomes.router)
    app.include_router(cluster_message_replies.router)
    app.include_router(cluster_message_replies.internal_router)
    app.include_router(workspace_recovery.router)
    app.include_router(workspace_recovery_access.router)
    app.include_router(publication_candidates.router)
    app.include_router(publication_candidates_access.router)
    app.include_router(workspaces.router)
    app.include_router(channels.router)
    app.include_router(provider_installations.router)
    app.include_router(channel_identities.router)
    app.include_router(identity_admin.router)
    app.include_router(identity_operator.router)
    app.include_router(personal_enrollments.router)
    app.include_router(coding_instructions.router)
    app.include_router(identity_authority.router)
    app.include_router(identity_authority.grant_router)
    app.include_router(identity_authority.classification_router)
    app.include_router(identity_approvals.router)
    app.include_router(directory.router)
    app.include_router(identity_connect.router)
    app.include_router(identity_me.router)
    app.include_router(identity.router)
    app.include_router(teams.router)
    app.include_router(agent_access.router)
    app.include_router(hooks.router)
    app.include_router(hook_wake.router)

    # @spec IDENTITY-WRITER-LIFETIME-V1-8. Telemetry stays outside preparation.
    app.add_middleware(IdentityFenceMiddleware)
    # Outside the fence, inside telemetry: a console write whose cookie names
    # another identity than the page expects is refused before anything runs.
    app.add_middleware(ExpectedPrincipalMiddleware)

    app.add_middleware(HttpTelemetryMiddleware, application=app)

    @app.exception_handler(LangfuseUnavailableError)
    async def _langfuse_unavailable_handler(
        _request: Request, exc: LangfuseUnavailableError
    ) -> JSONResponse:
        return JSONResponse(status_code=503, content={"detail": str(exc)})

    return app


def create_configured_app() -> FastAPI:
    """The served app; operator HTTP identity only when configured.

    @spec HTTP-INVOCATION-EXECUTION-20: unconfigured startup calls create_app() exactly as
    before, and a configured directory either initializes completely or stops startup.
    """
    settings = get_settings()
    runtime = configured_http_identity_runtime(settings)
    if runtime is None or settings.http_identity_dir is None:
        return create_app()
    # The optional private trust anchor is the only one for provider lookups.
    tls = load_provider_tls_context(settings.http_identity_dir)
    if tls is None:
        return create_app(http_identity_runtime=runtime)
    return create_app(
        http_identity_runtime=runtime,
        http_identity_client=HttpIdentityClient(
            tls_context=tls,
            admission_wait_seconds=float(settings.http_identity_admission_wait_seconds),
        ),
    )


app = create_configured_app()
