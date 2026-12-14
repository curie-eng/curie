"""Harness for the kernel tests.

Real Valkey (compose stack) for stream, locks, and markers; the real G1
``SandboxSubstrate`` with a fake Kubernetes client whose sandboxes resolve to
``127.0.0.1`` so the real ``RunnerClient`` dials an in-process aiohttp fake
runner. The only mocked collaborators are the Slack sink and the model behind the
runner (the fake runner scripts NDJSON frames directly). Async setup is done
inside each test's ``asyncio.run`` body (the repo runs async tests without a
pytest-asyncio plugin), so the reusable pieces here are plain classes plus a few
sync fixtures.
"""

from __future__ import annotations

import asyncio
import contextlib
import os
import socket
import threading
import time
import uuid
from collections.abc import AsyncIterator, Callable, Mapping
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any, NoReturn

import aiohttp
import pytest
import redis
from aci_protocol import Final, HookRunRef, OutboundEvent, QueuedTurn, SessionStatus
from aiohttp import web
from aiohttp.test_utils import TestServer
from channel_protocol import OutboundMessage
from channel_protocol.reply import (
    NavAffordance,
    ReplyAck,
    ReplyEvent,
    ReplyPost,
    ReplyUpdate,
    SettledOutcome,
    TurnCompleted,
    TurnStatus,
)
from curie_test_support.valkey import (
    VALKEY_HOST as _VALKEY_HOST,
)
from curie_test_support.valkey import (
    VALKEY_PORT as _VALKEY_PORT,
)
from curie_test_support.valkey import (
    VALKEY_PW as _VALKEY_PW,
)
from curie_worker import consumer as consumer_module
from curie_worker.approval_cards import ApprovalCardStore
from curie_worker.config import WorkerConfig
from curie_worker.kernel.core import Kernel
from curie_worker.markers import Markers
from curie_worker.reply_sink import CLUSTER_MESSAGE_ADAPTER, TargetRoute
from curie_worker.run import _substrate_config
from curie_worker.runner_client import RunnerClient
from curie_worker.sandbox import (
    AffinityStore,
    QuotaRejection,
    SandboxSubstrate,
)
from curie_worker.sandbox.types import (
    ClaimView,
    DeliveredLimits,
    RecordedPod,
    SandboxClient,
    SandboxView,
)
from curie_worker.threadlock import ThreadLock
from redis.asyncio import Redis as AsyncRedis
from redis.asyncio.retry import Retry as AsyncRetry
from redis.backoff import NoBackoff
from redis.maint_notifications import MaintNotificationsConfig
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine

if TYPE_CHECKING:
    from curie_worker.sandbox.types import ToolDaemonMount

# ``sync_redis`` and ``names`` (the per-test-unique stream / group / key
# prefixes on the shared Valkey) live in ``tests/conftest.py``: they are used
# here AND by ``tests/test_delivery_lease.py``, which drives the lease store
# directly against the same real Valkey without a full kernel harness.

_DB_URL = os.environ.get(
    "TEST_DATABASE_URL",
    os.environ.get(
        "DATABASE_URL",
        "postgresql+asyncpg://postgres:postgres@localhost:25432/postgres",
    ),
)


@dataclass(frozen=True)
class HookRunSeed:
    """One exactly owned hook run row and its real Postgres recorder."""

    engine: AsyncEngine
    agent_id: uuid.UUID
    version_id: uuid.UUID
    run_id: uuid.UUID
    ref: HookRunRef

    def recorder(self) -> object:
        from curie_worker.hook_runs import HookRunRecorder

        return HookRunRecorder(self.engine, "curie")

    async def state(self) -> tuple[str | None, datetime | None] | None:
        async with self.engine.connect() as conn:
            row = (
                await conn.execute(
                    text("SELECT outcome, ended_at FROM curie.hook_runs WHERE id = :run_id"),
                    {"run_id": self.run_id},
                )
            ).one_or_none()
        return None if row is None else (row.outcome, row.ended_at)

    async def reason(self) -> str | None:
        async with self.engine.connect() as conn:
            row = (
                await conn.execute(
                    text("SELECT reason FROM curie.hook_runs WHERE id = :run_id"),
                    {"run_id": self.run_id},
                )
            ).one()
        return row.reason

    async def lease_expires_at(self) -> datetime | None:
        async with self.engine.connect() as conn:
            return (
                await conn.execute(
                    text("SELECT lease_expires_at FROM curie.hook_runs WHERE id = :run_id"),
                    {"run_id": self.run_id},
                )
            ).scalar_one()


@pytest.fixture
def make_hook_run() -> Callable[..., contextlib.AbstractAsyncContextManager[HookRunSeed]]:
    """Seed one migrated hook run and clean only rows owned by that seed."""

    @contextlib.asynccontextmanager
    async def seed(
        *, outcome: str | None = None, source: str = "schedule"
    ) -> AsyncIterator[HookRunSeed]:
        engine = create_async_engine(_DB_URL)
        token = uuid.uuid4().hex
        agent_id = uuid.uuid4()
        version_id = uuid.uuid4()
        run_id = uuid.uuid4()
        slot = datetime(2026, 9, 22, 3, 0, tzinfo=UTC)
        ref = HookRunRef(
            agent_id=str(agent_id),
            name=f"hook_{token}",
            slot_utc=slot.isoformat(),
        )
        try:
            async with engine.begin() as conn:
                await conn.execute(
                    text("INSERT INTO curie.agents (id, name) VALUES (:id, :name)"),
                    {"id": agent_id, "name": f"hook_agent_{token}"},
                )
                await conn.execute(
                    text(
                        "INSERT INTO curie.agent_versions "
                        "(id, agent_id, version_label, created_by) "
                        "VALUES (:id, :agent_id, :label, :created_by)"
                    ),
                    {
                        "id": version_id,
                        "agent_id": agent_id,
                        "label": f"hook_version_{token}",
                        "created_by": "kernel-test",
                    },
                )
                await conn.execute(
                    text(
                        "INSERT INTO curie.hook_runs "
                        "(id, agent_id, name, slot_utc, version_id, outcome, "
                        "source, started_at, ended_at) VALUES "
                        "(:id, :agent_id, :name, :slot_utc, :version_id, :outcome, "
                        ":source, now(), :ended_at)"
                    ),
                    {
                        "id": run_id,
                        "agent_id": agent_id,
                        "name": ref.name,
                        "slot_utc": slot,
                        "version_id": version_id,
                        "outcome": outcome,
                        "source": source,
                        "ended_at": datetime.now(UTC) if outcome is not None else None,
                    },
                )
            yield HookRunSeed(engine, agent_id, version_id, run_id, ref)
        finally:
            async with engine.begin() as conn:
                await conn.execute(
                    text("DELETE FROM curie.hook_runs WHERE id = :id"), {"id": run_id}
                )
                await conn.execute(
                    text("DELETE FROM curie.agent_versions WHERE id = :id"),
                    {"id": version_id},
                )
                await conn.execute(
                    text("DELETE FROM curie.agents WHERE id = :id"), {"id": agent_id}
                )
            await engine.dispose()

    return seed


@dataclass(frozen=True)
class ThreadResetKeys:
    """Per-test thread-reset request, in-flight and result keys."""

    requests: str
    inflight: str
    result_prefix: str


@pytest.fixture
def thread_reset_keys(names: dict[str, str], monkeypatch: pytest.MonkeyPatch) -> ThreadResetKeys:
    """Point the consumer's thread-reset keys at per-test keys (#3807).

    The production keys are fixed cross-service constants, so on the shared
    Valkey a concurrent test's consumer would drain, delete, or inject this
    test's reset requests. The test owns its keys instead; they live under the
    ``names`` prefix, whose teardown deletes them.
    """
    keys = ThreadResetKeys(
        requests=f"{names['prefix']}:thread-reset-requests",
        inflight=f"{names['prefix']}:thread-reset-inflight",
        result_prefix=f"{names['prefix']}:thread-reset-result:",
    )
    monkeypatch.setattr(consumer_module, "THREAD_RESET_SET", keys.requests)
    monkeypatch.setattr(consumer_module, "THREAD_RESET_INFLIGHT_SET", keys.inflight)
    monkeypatch.setattr(consumer_module, "THREAD_RESET_RESULT_PREFIX", keys.result_prefix)
    return keys


def make_config(names: dict[str, str], **overrides: object) -> WorkerConfig:
    base: dict[str, object] = {
        "valkey_host": _VALKEY_HOST,
        "valkey_port": _VALKEY_PORT,
        "valkey_password": _VALKEY_PW,
        "stream": names["stream"],
        "consumer_group": names["group"],
        "consumer_name": "test-consumer",
        "key_prefix": names["prefix"],
        "slack_edit_min_interval_s": 0.0,
        "max_attempts": 3,
        "retry_backoff_base_s": 0.001,
        "retry_backoff_max_s": 0.01,
        "lock_ttl_ms": 5000,
        "lock_acquire_timeout_s": 5.0,
        "reclaim_min_idle_ms": 50,
        "reclaim_interval_s": 0.05,
        "read_block_ms": 100,
    }
    base.update(overrides)
    return WorkerConfig(**base)


# --- Fake reply sink ----------------------------------------------------------


class FakeSink:
    """Records every neutral reply event the kernel emits.

    A ``ReplySink`` (EB-B2, ADR-0096 phase 2): ONE ``emit`` over the four
    channel-protocol events, with the target route as a kwarg rather than a wire
    field. The five Slack-shaped methods it replaced (``update``, ``set_status``,
    ``clear_status``, ``post``, ``update_message``) are gone.

    The Slack-shaped RECORDERS below survive on purpose, reconstructed from the
    neutral events: the wire changed, what the kernel is supposed to do did not,
    so the suite's existing assertions must keep asserting the same behavior
    across the seam swap instead of being rewritten (and quietly weakened)
    alongside it. Their tuple shapes are unchanged, with the address in the old
    ``channel`` slot and the opaque ``reply_ref`` in the old ``ts`` slot.

    ``events`` is the neutral log for tests that assert on the wire itself.
    """

    def __init__(self, *, reply_wire_version: str = "1.5") -> None:
        # 1.5 declares that this adapter models pending_approval_id. 1.4 is the
        # previous closed reply wire and must not receive the field.
        self.reply_wire_version = reply_wire_version
        # The neutral log: (event, route, best_effort_unreachable) per emit, in
        # emission order. This is the source of truth; everything below is a
        # projection of it.
        self.events: list[tuple[ReplyEvent, TargetRoute, bool]] = []
        # Event names whose emit must RAISE, so a test can drive the failure
        # window the completion outbox exists to survive (T-B12(a), T-B8).
        self.fail_events: set[str] = set()
        self.updates: list[tuple[str, str, str]] = []
        # Deliveries that CREATED a message because the turn carried no reply ref
        # (ADR-0079), as (address, minted_ref, text). Kept apart from ``updates``
        # so a test can assert the difference between posting and editing, which
        # is the whole behavior the placeholder-less path adds.
        self.text_posts: list[tuple[str, str, str]] = []
        # The navigation affordance (if any) carried by each reply.update,
        # parallel to ``updates``. The WIRE form (finding 16): ``NavPack`` is
        # worker-local and cannot cross into channel_protocol, so the kernel's
        # sink layer maps it to ``NavAffordance`` and the Slack adapter renders
        # the hub button from that. Recording the mapped value is what makes a
        # dropped mapping visible (T-B11) instead of silently losing navigation.
        self.update_navs: list[NavAffordance | None] = []
        # The per-turn reply endpoint threaded to each update (issue #19),
        # parallel to ``updates``.
        self.update_endpoints: list[str | None] = []
        self.status_sets: list[tuple[str, str, str]] = []
        self.status_clears: list[tuple[str, str]] = []
        # Sets and clears in ONE ordered log. The two lists above cannot express
        # ordering between a set and a clear, and ordering is the property #1312
        # turns on: both halves now run in this process, so "the caption was
        # raised before it was lowered" has to be assertable, including for a
        # turn that finishes almost instantly.
        self.status_calls: list[tuple[str, str, str]] = []
        # New messages posted by the kernel (the approval card, #246): the
        # channel-neutral OutboundMessage the kernel emits (ADR-0020) plus its
        # framing -- (channel, message, requested_by, thread_ts, endpoint) per
        # post. Block Kit rendering is the adapter's job (see test_slack_sink.py),
        # so this double records the intent, not blocks. The endpoint is the
        # transport the post is delivered through (#451): None means the worker's
        # default Slack transport.
        self.posts: list[tuple[str, OutboundMessage, str, str | None, str | None]] = []
        # In-place edits of an already-posted message (settling the approval
        # card: expired in #419, resolved in #1084):
        # (channel, ts, message, endpoint, settled) per update_message. Like
        # posts, the recorded value is the channel-neutral message; the adapter
        # renders the buttonless settled card below the seam. ``settled`` is the
        # semantic outcome and is what distinguishes the two forms.
        self.card_updates: list[
            tuple[str, str, OutboundMessage, str | None, SettledOutcome | None]
        ] = []
        # Terminal completions (EB-B6): the ``turn.completed`` events, in order.
        # Emitted at the durable terminal markers and NOWHERE else -- never in
        # the terminal ``finally``, which runs for every exception while the
        # stream entry stays pending for retry (T-B8).
        self.completions: list[TurnCompleted] = []
        # #708 test infra: endpoints whose HOST is dead (a CLI stub that exited).
        # A reply-delivery ``update`` to one models the pure-offline local loop --
        # no distinct default transport -- so it RAISES the same aiohttp transport
        # error ``_with_transport_fallback`` re-raises (#530), UNLESS the caller
        # opts into best-effort delivery (``best_effort_unreachable=True``), which
        # logs-and-returns. This is what proves the flag -- not luck -- is what
        # converts a resume turn's dead-letter into a terminal ACK.
        self.dead_endpoints: set[str] = set()
        # Reply deliveries that were swallowed best-effort (channel, ts, text).
        self.swallowed: list[tuple[str, str, str]] = []

    def accepts_pending_approval_id(self, kind: str, route: TargetRoute) -> bool:
        """Test doubles declare 1.5 unless a case pins the previous wire."""

        del kind, route
        return self.reply_wire_version == "1.5"

    def edits_in_place(self, kind: str, route: TargetRoute) -> bool:
        """Slack edits in place; HTTP and relay adapters buffer per delivery."""

        return kind == "slack" and route.adapter != CLUSTER_MESSAGE_ADAPTER

    async def emit(
        self,
        event: ReplyEvent,
        *,
        route: TargetRoute,
        best_effort_unreachable: bool = False,
    ) -> ReplyAck:
        endpoint = route.endpoint
        if endpoint is not None and endpoint in self.dead_endpoints:
            if best_effort_unreachable:
                self.swallowed.append(
                    (
                        event.target.address,
                        event.target.reply_ref or "",
                        getattr(event, "text", None) or "",
                    )
                )
                return ReplyAck(ref=None)
            raise aiohttp.ClientError(f"reply endpoint {endpoint!r} is unreachable")
        if event.event in self.fail_events:
            raise RuntimeError(f"injected {event.event} delivery failure")
        self.events.append((event, route, best_effort_unreachable))
        return self._record(event, endpoint)

    def _record(self, event: ReplyEvent, endpoint: str | None) -> ReplyAck:
        """Project one neutral event onto the Slack-shaped recorders."""
        target = event.target
        if isinstance(event, TurnStatus):
            # An empty status IS the clear (EB-B6(a)): the terminal ``finally``
            # lowers the shimmer as ``TurnStatus(status="")``, so set-vs-clear is
            # a property of the value, not of which method was called.
            if event.status:
                self.status_sets.append((target.address, target.conversation_id, event.status))
                self.status_calls.append(("set", target.conversation_id, event.status))
            else:
                self.status_clears.append((target.address, target.conversation_id))
                self.status_calls.append(("clear", target.conversation_id, ""))
            return ReplyAck(ref=None)
        if isinstance(event, ReplyUpdate):
            if event.message is not None:
                # Settling an already-posted platform message (the approval card:
                # expired in #419, resolved in #1084). ``settled`` is RECORDED,
                # not accepted and dropped: it carries the whole difference
                # between an expired card and a resolved one, so a fake that
                # swallowed it would let the resolve path regress to rendering an
                # expiry while every assertion in the suite stayed green.
                self.card_updates.append(
                    (
                        target.address,
                        target.reply_ref or "",
                        event.message,
                        endpoint,
                        event.settled,
                    )
                )
                return ReplyAck(ref=target.reply_ref)
            if target.reply_ref is None:
                # Mirror SlackReplyAdapter: with nothing to edit, the delivery posts
                # a NEW message and hands back its ref. A fake that returned None
                # here would let the kernel's adoption step regress to a no-op with
                # every assertion still green, because nothing else observes it.
                minted = f"minted-{len(self.text_posts) + 1}"
                self.text_posts.append((target.address, minted, event.text or ""))
                self.updates.append((target.address, minted, event.text or ""))
                self.update_navs.append(event.nav)
                self.update_endpoints.append(endpoint)
                return ReplyAck(ref=minted)
            self.updates.append((target.address, target.reply_ref, event.text or ""))
            self.update_navs.append(event.nav)
            self.update_endpoints.append(endpoint)
            return ReplyAck(ref=target.reply_ref)
        if isinstance(event, ReplyPost):
            self.posts.append(
                (
                    target.address,
                    event.message,
                    event.requested_by,
                    target.conversation_id,
                    endpoint,
                )
            )
            return ReplyAck(ref=f"posted-{len(self.posts)}")
        if isinstance(event, TurnCompleted):
            self.completions.append(event)
            return ReplyAck(ref=None)
        raise AssertionError(f"unmodelled reply event {event!r}")

    @property
    def last_text(self) -> str | None:
        return self.updates[-1][2] if self.updates else None

    @property
    def last_nav(self) -> NavAffordance | None:
        return self.update_navs[-1] if self.update_navs else None

    def routes_for(self, event_name: str) -> list[TargetRoute]:
        """Every route the kernel emitted a given event over, in order."""
        return [route for event, route, _ in self.events if event.event == event_name]


# --- Fake Kubernetes client (sandboxes resolve to 127.0.0.1) ------------------


@dataclass
class _FakeClaim:
    name: str
    sandbox_name: str
    labels: dict[str, str]
    ready: bool = True
    quota_rejection: QuotaRejection | None = None
    ready_reason: str | None = None
    ready_message: str | None = None


@dataclass
class _FakeSandbox:
    name: str
    operating_mode: str = "Running"
    # The sandbox-specific dial port, or None for the fleet-wide fallback.
    # ``None`` is what every existing test gets, and it makes the substrate use
    # ``SubstrateConfig.runner_port`` exactly as before (``substrate.py``:
    # ``port=bound.port if bound.port is not None else config.runner_port``).
    port: int | None = None


@dataclass
class FakeK8s:
    """In-memory agent-sandbox model whose sandboxes dial the local fake runner."""

    namespace: str = "test-ns"
    claims: dict[str, _FakeClaim] = field(default_factory=dict)
    sandboxes: dict[str, _FakeSandbox] = field(default_factory=dict)
    claim_envs: list[dict[str, str] | None] = field(default_factory=list)
    deleted_claims: list[str] = field(default_factory=list)
    bind_ready: bool = True
    quota_rejection: QuotaRejection | None = None
    quota_claim_capacity: int | None = None
    quota_headroom_results: list[bool | BaseException] = field(default_factory=list)
    quota_headroom_calls: list[tuple[QuotaRejection, float]] = field(default_factory=list)
    ready_reason: str | None = None
    ready_message: str | None = None
    unschedulable_message: str | None = None
    termination: Any | None = None
    termination_queries: list[str] = field(default_factory=list)
    # ADR 0269 (#5427): what pod_limits and claim_limits answer. Unobserved
    # by default, which never releases a resource gate.
    delivered: DeliveredLimits | None = None
    template_limits: DeliveredLimits = field(
        default_factory=lambda: DeliveredLimits(
            memory_bytes=None, ephemeral_storage_bytes=None, scratch_bytes={}, max_turns=None
        )
    )
    pod_limit_reads: list[str] = field(default_factory=list)
    template_reaps: list[tuple[set[str], datetime]] = field(default_factory=list)
    # OPT-IN per-sandbox runner ports, pre-started by the harness fixture (see
    # ``per_sandbox_runners``). Empty (the default) is the shared-runner world
    # every existing test lives in: every sandbox gets ``port=None`` and dials
    # the one fleet-wide runner.
    #
    # The pool cannot be created here: ``create_claim`` is sync -- the substrate
    # calls it through ``asyncio.to_thread`` -- so it can neither start an
    # aiohttp ``TestServer`` nor await one.
    runner_ports: list[int] = field(default_factory=list)
    # sandbox name -> the port it was handed, so a fan-out test can assert the
    # partitions resolved to DISTINCT runners rather than to one shared fake.
    assigned_ports: dict[str, int] = field(default_factory=dict)
    _next_port: int = 0
    # ``create_claim`` runs on a worker thread, and a fan-out test creates
    # several claims concurrently, so handing out the next port is a real race.
    _port_lock: threading.Lock = field(default_factory=threading.Lock)

    def _take_port(self, sandbox_name: str) -> int | None:
        """The next pooled port for a new sandbox, or None when unpooled."""
        with self._port_lock:
            if not self.runner_ports:
                return None
            if self._next_port >= len(self.runner_ports):
                # Refuse rather than wrap. Recycling a port would hand two
                # sandboxes ONE fake runner with ONE ``turn_active`` flag, which
                # is the exact false-pass this pool exists to eliminate.
                raise AssertionError(
                    f"per-sandbox runner pool exhausted after "
                    f"{len(self.runner_ports)} sandboxes; raise per_sandbox_runners"
                )
            port = self.runner_ports[self._next_port]
            self._next_port += 1
            self.assigned_ports[sandbox_name] = port
            return port

    def create_claim(
        self,
        name: str,
        *,
        pool: str,
        env: dict[str, str] | None = None,
        labels: dict[str, str] | None = None,
        deadline: float,
        runner_resources: dict[str, object] | None = None,
        agent_name: str | None = None,
        tool_daemon: ToolDaemonMount | None = None,
        executor_secret_names: frozenset[str] | None = None,
    ) -> None:
        assert deadline > 0 and tool_daemon is None
        self.claim_envs.append(env)
        sandbox_name = f"sbx-{name}"
        quota_rejection = self.quota_rejection
        if (
            quota_rejection is not None
            and self.quota_claim_capacity is not None
            and len(self.claims) < self.quota_claim_capacity
        ):
            quota_rejection = None
        self.claims[name] = _FakeClaim(
            name=name,
            sandbox_name=sandbox_name,
            labels={"curietech.ai/managed-by": "curie-sandbox-substrate", **(labels or {})},
            ready=self.bind_ready and quota_rejection is None,
            quota_rejection=quota_rejection,
            ready_reason=self.ready_reason,
            ready_message=self.ready_message,
        )
        self.sandboxes[sandbox_name] = _FakeSandbox(
            name=sandbox_name, port=self._take_port(sandbox_name)
        )

    def claim_resources(
        self,
        *,
        pool: str,
        runner_resources: dict[str, object] | None,
        agent_name: str | None,
        executor_secret_names: frozenset[str] | None,
    ) -> dict[str, str]:
        return {
            "pods": "1",
            "requests.cpu": "250m",
            "requests.memory": "256Mi",
            "limits.cpu": "1",
            "limits.memory": "1Gi",
        }

    def capacity_inventory(
        self,
        *,
        priority_class: str,
        known_claim_resources: Mapping[str, Mapping[str, str]],
        request_timeout_seconds: float,
    ) -> Any:
        from curie_worker.sandbox.types import CapacityInventory, CapacityPod

        del known_claim_resources
        # Matches SubstrateConfig.capacity_inventory_timeout_seconds default (5.0 s).
        assert 0 < request_timeout_seconds <= 5.0
        resources = self.claim_resources(
            pool="test-pool", runner_resources=None, agent_name=None, executor_secret_names=None
        )
        owners = {claim.sandbox_name: claim.name for claim in self.claims.values()}
        suspended = frozenset(
            owners[sandbox.name]
            for sandbox in self.sandboxes.values()
            if sandbox.operating_mode == "Suspended"
        )
        return CapacityInventory(
            claims=frozenset(self.claims),
            sandboxes={
                sandbox.name: owners.get(sandbox.name) for sandbox in self.sandboxes.values()
            },
            pods={
                sandbox.name: CapacityPod(claim_name=owners[sandbox.name], resources=resources)
                for sandbox in self.sandboxes.values()
                if owners[sandbox.name] not in suspended
            },
            claim_resources=dict.fromkeys(self.claims, resources),
            suspended_claims=suspended,
            observed_at=time.time(),
        )

    def read_quota(self, quota_name: str, *, request_timeout_seconds: float) -> Any:
        from curie_worker.sandbox.types import QuotaStatus

        assert 0 < request_timeout_seconds <= 1.0
        hard = {
            "pods": "2",
            "requests.cpu": "500m",
            "requests.memory": "512Mi",
            "limits.cpu": "2",
            "limits.memory": "2Gi",
        }
        return QuotaStatus(
            name=quota_name,
            namespace=self.namespace,
            spec_hard=hard,
            status_hard=hard,
            status_used=dict.fromkeys(hard, "0"),
        )

    def get_claim(self, name: str, *, request_timeout_seconds: float) -> ClaimView | None:
        assert request_timeout_seconds > 0
        claim = self.claims.get(name)
        if claim is None:
            return None
        return ClaimView(
            name=claim.name,
            ready=claim.ready,
            sandbox_name=claim.sandbox_name if claim.ready else None,
            # This suite never reaps; the claim is simply as new as it looks.
            created_at=datetime.now(UTC),
            quota_rejection=claim.quota_rejection,
            ready_reason=claim.ready_reason,
            ready_message=claim.ready_message,
        )

    def delete_claim(self, name: str, *, request_timeout_seconds: float) -> None:
        assert request_timeout_seconds > 0
        claim = self.claims.pop(name, None)
        if claim is not None:
            self.deleted_claims.append(name)
            self.sandboxes.pop(claim.sandbox_name, None)

    def list_claims(
        self, *, label_selector: str, request_timeout_seconds: float | None = None
    ) -> list[ClaimView]:
        # The owner inventory (#5378) bounds its read; any other caller omits it.
        assert request_timeout_seconds is None or request_timeout_seconds > 0
        key, _, value = label_selector.partition("=")
        out = []
        for claim in self.claims.values():
            if claim.labels.get(key) == value:
                view = self.get_claim(claim.name, request_timeout_seconds=1.0)
                assert view is not None
                out.append(view)
        return out

    def reap_claim_templates(self, *, keep: set[str], created_before: datetime) -> list[str]:
        self.template_reaps.append((set(keep), created_before))
        return []

    def get_sandbox(self, name: str, *, request_timeout_seconds: float) -> SandboxView | None:
        assert request_timeout_seconds > 0
        sandbox = self.sandboxes.get(name)
        if sandbox is None:
            return None
        # 127.0.0.1 so RunnerClient reaches the in-process fake runner.
        #
        # ``port=None`` keeps the fleet-wide fallback (every existing test: one
        # shared fake runner on ``SubstrateConfig.runner_port``). A per-sandbox
        # port is how a fan-out test gives each partition its OWN runner, so
        # each has its own ``turn_active`` flag and the kernel's liveness read
        # answers per thread instead of fleet-wide.
        return SandboxView(
            name=sandbox.name,
            ready=True,
            service_fqdn="127.0.0.1",
            operating_mode=sandbox.operating_mode,
            port=sandbox.port,
        )

    def quota_has_headroom(
        self,
        rejection: QuotaRejection,
        *,
        request_timeout_seconds: float,
    ) -> bool:
        assert 0 < request_timeout_seconds <= 1.0
        self.quota_headroom_calls.append((rejection, request_timeout_seconds))
        if not self.quota_headroom_results:
            return False
        result = self.quota_headroom_results.pop(0)
        if isinstance(result, BaseException):
            raise result
        return result

    def pod_unschedulable(self, name: str, *, request_timeout_seconds: float) -> str | None:
        assert request_timeout_seconds > 0
        return self.unschedulable_message

    def pod_termination(
        self,
        name: str,
        *,
        request_timeout_seconds: float,
        since: datetime,
        recorded: RecordedPod | None = None,
    ) -> Any | None:
        assert request_timeout_seconds > 0
        assert since.tzinfo is not None
        del recorded
        self.termination_queries.append(name)
        return self.termination

    def pod_limits(self, name: str, *, request_timeout_seconds: float) -> DeliveredLimits | None:
        assert request_timeout_seconds > 0
        self.pod_limit_reads.append(name)
        return self.delivered

    def claim_limits(
        self,
        *,
        pool: str,
        runner_resources: dict[str, object] | None,
        agent_name: str | None,
    ) -> DeliveredLimits:
        return self.template_limits

    # No Docker repository pool is configured in this suite, so the substrate
    # never reaches the tool-daemon seam (ADR 0217); any call is a test bug.
    def create_daemon_object(self, *args: object, **kwargs: object) -> NoReturn:
        raise AssertionError("no tool daemon is provisioned in this suite")

    def list_daemon_objects(self, *args: object, **kwargs: object) -> NoReturn:
        raise AssertionError("no tool daemon is listed in this suite")

    def delete_daemon_object(self, *args: object, **kwargs: object) -> NoReturn:
        raise AssertionError("no tool daemon is retired in this suite")

    def get_daemon_pod(self, *args: object, **kwargs: object) -> NoReturn:
        raise AssertionError("no tool daemon pod is read in this suite")

    def open_daemon_stream(self, *args: object, **kwargs: object) -> NoReturn:
        raise AssertionError("no tool daemon is pinged in this suite")

    def set_sandbox_mode(self, name: str, mode: str) -> None:
        self.sandboxes[name].operating_mode = mode


# --- Fake runner (aiohttp) ----------------------------------------------------


class FakeRunner:
    """A scriptable ACI runner over HTTP.

    ``turn_scripts`` is a FIFO of frame lists, one consumed per ``/v1/event``;
    when exhausted it falls back to ``default_script``. A script that omits a
    ``final`` and ends the stream models a mid-run drop (no terminal). ``hold``
    (an asyncio.Event set by the test or by ``/v1/interrupt``) makes a turn hang
    active after its prefix so steer/interrupt can be exercised against a live
    turn; ``tail`` frames flush on release. ``accept`` is a separate Event that
    gates after the POST is recorded in ``opened`` and before ``prepare``;
    ``/v1/interrupt`` must not set it, or a kill before prepare would release
    the gate and hide the race.
    """

    def __init__(self) -> None:
        self.app = web.Application()
        self.app.add_routes(
            [
                web.get("/status", self._status),
                web.get("/v1/status", self._status),
                web.post("/v1/event", self._event),
                web.post("/v1/turn-admit", self._turn_admit),
                web.post("/v1/steer", self._steer),
                web.post("/v1/interrupt", self._interrupt),
                web.post("/v1/timeout", self._timeout),
                web.post("/v1/requester-context", self._requester_context),
                web.post("/v1/memory-rules-context", self._memory_rules_context),
            ]
        )
        # Envelopes posted before a first turn (ADR 0278), in order.
        self.requester_contexts: list[dict[str, Any]] = []
        # When set, the requester context route answers this status and body
        # instead of acknowledging, as a refusing or older runner would.
        self.requester_context_answer: tuple[int, dict[str, Any]] | None = None
        # Learned rules envelopes posted before a first turn (#5798), in order.
        self.memory_rules_contexts: list[dict[str, Any]] = []
        # When set, the learned rules route answers this status and body.
        self.memory_rules_context_answer: tuple[int, dict[str, Any]] | None = None
        # Each context post in arrival order, with how many turns had opened.
        self.context_posts: list[tuple[str, int]] = []
        self.turn_active = False
        self.turn_epoch: str | None = None
        self._turn_lock = asyncio.Lock()
        self._admission_gate: asyncio.Event | None = None
        self._admission_granted = False
        self.admission_results: dict[str, str] = {}
        self.admit_response_gate: asyncio.Event | None = None
        self.turn_ready = False
        self.admission_timeout_s = 5.0
        self.history_durable = True
        self.side_effect_emitted = False
        self.session_status = "idle-awaiting-input"
        # When set, /status answers 500 so a test can drive the fail-closed
        # liveness read (an unreadable session must count as busy).
        self.status_fails = False
        self.supports_capacity_admission = True
        # The tool access values this runner advertises under ``tool_access``
        # (TOOL-ACCESS-4). None models a runner that predates the key.
        self.tool_access_enforced: list[str] | None = None
        # The value this runner advertises under ``channel_read`` (ADR 0100).
        # None omits the key, as a runner that predates it does; anything else
        # is sent as is, so a test can advertise ``False`` or ``"true"``.
        self.channel_read_enforced: object = None
        self.attachment_access_enforced: object = None
        # When set, /status answers 200 with no ``turn_active`` field.
        self.status_malformed = False
        self.status_delay_seconds = 0.0
        self.turn_scripts: list[list[OutboundEvent]] = []
        self.default_script: list[OutboundEvent] = [Final(text="ok", status=SessionStatus.DONE)]
        self.abort_after_frames = False
        self.opened: list[str] = []
        # Every /v1/event body as received, for asserting what the worker sent.
        self.event_bodies: list[dict[str, object]] = []
        self.request_epochs: list[tuple[str, str]] = []
        self.queried: list[str] = []
        self.admissions: list[tuple[str, bool]] = []
        self.steers: list[str] = []
        # Every accepted /v1/steer body as received.
        self.steer_bodies: list[dict[str, object]] = []
        self.interrupts: int = 0
        self.hold: object | None = None  # asyncio.Event when a turn should hang
        self.accept: asyncio.Event | None = None  # gate after opened, before prepare
        self.tail: list[OutboundEvent] = []
        self.event_fail_times: int = 0  # return 500 on the next N /v1/event calls
        # Match the real runner: every accepted turn carries an epoch and its
        # timeout callback succeeds. Tests for an older or malformed runner opt
        # into the missing epoch shape explicitly with None.
        self.timeout_status: int | None = 200
        self.timeout_delay_seconds = 0.0
        self.timeout_calls = 0
        # Handler entry means the runner has received the callback. It is not
        # causal confirmation to the worker until the HTTP 200 reaches it.
        self.timeout_handler_entered = asyncio.Event()
        # Per-route captured request headers (the ACI auth Bearer check reads
        # these): the most recent request's headers for each route, so a test can
        # assert the worker delivered its per-sandbox token as Authorization.
        self.event_headers: list[dict[str, str]] = []
        self.steer_headers: list[dict[str, str]] = []
        self.interrupt_headers: list[dict[str, str]] = []
        self.timeout_headers: list[dict[str, str]] = []
        self.status_headers: list[dict[str, str]] = []

    async def _requester_context(self, request: web.Request) -> web.Response:
        """Acknowledge like the real runner: the selection's digest, or none."""

        envelope = await request.json()
        self.requester_contexts.append(envelope)
        self.context_posts.append(("requester", len(self.opened)))
        if self.requester_context_answer is not None:
            status, body = self.requester_context_answer
            return web.json_response(body, status=status)
        return self._acknowledge(envelope)

    async def _memory_rules_context(self, request: web.Request) -> web.Response:
        """Acknowledge the learned rules like the real runner (#5798)."""

        envelope = await request.json()
        self.memory_rules_contexts.append(envelope)
        self.context_posts.append(("memory_rules", len(self.opened)))
        if self.memory_rules_context_answer is not None:
            status, body = self.memory_rules_context_answer
            return web.json_response(body, status=status)
        return self._acknowledge(envelope)

    @staticmethod
    def _acknowledge(envelope: dict[str, Any]) -> web.Response:
        selection = envelope.get("selection") or {}
        ack: dict[str, Any] = {
            "envelope_version": 1,
            "work_item_id": envelope["work_item_id"],
            "execution_request_id": envelope["execution_request_id"],
            "execution_fence": envelope["execution_fence"],
            "outcome": "applied" if selection.get("kind") == "selected" else "none",
        }
        if selection.get("kind") == "selected":
            ack["sha256"] = selection["sha256"]
        return web.json_response({"acknowledgment": ack})

    async def _status(self, request: web.Request) -> web.Response:
        self.status_headers.append(dict(request.headers))
        if self.status_delay_seconds > 0:
            await asyncio.sleep(self.status_delay_seconds)
        if self.status_fails:
            return web.json_response({"error": "boom"}, status=500)
        if self.status_malformed:
            # 200, but without the field the liveness read needs. A newer or
            # third-party runner could answer exactly this.
            return web.json_response({"status": "idle-awaiting-input"})
        body: dict[str, object] = {
            "status": self.session_status,
            "turn_active": self.turn_active,
            "history_durable": self.history_durable,
            "side_effect_emitted": self.side_effect_emitted,
        }
        if self.tool_access_enforced is not None:
            body["tool_access"] = list(self.tool_access_enforced)
        if self.attachment_access_enforced is not None:
            body["attachment_access"] = self.attachment_access_enforced
        if self.channel_read_enforced is not None:
            body["channel_read"] = self.channel_read_enforced
        if request.path == "/v1/status":
            body["turn_epoch"] = self.turn_epoch
            if self.supports_capacity_admission:
                body["capacity_admission"] = True
            queried_epoch = request.headers.get("X-Curie-Turn-Epoch")
            if queried_epoch is not None:
                body["capacity_admission_result"] = self.admission_results.get(
                    queried_epoch, "unknown"
                )
        return web.json_response(body)

    async def _event(self, request: web.Request) -> web.StreamResponse:
        self.event_headers.append(dict(request.headers))
        body = await request.json()
        self.opened.append(body["text"])
        self.event_bodies.append(body)
        epoch = uuid.uuid4().hex
        self.request_epochs.append((body["text"], epoch))
        if self.event_fail_times > 0:
            self.event_fail_times -= 1
            return web.json_response({"error": "transient runner failure"}, status=500)
        script = self.turn_scripts.pop(0) if self.turn_scripts else list(self.default_script)
        headers = {"Content-Type": "application/x-ndjson"}
        if self.timeout_status is not None:
            headers["X-Curie-Turn-Epoch"] = epoch
        resp = web.StreamResponse(status=200, headers=headers)
        if self.accept is not None:
            await self.accept.wait()
        await resp.prepare(request)
        # The real server sends headers before its session acquires the turn
        # lock. Private status must name the holder, not this queued request.
        async with self._turn_lock:
            self.turn_epoch = epoch
            self.turn_active = True
            admission_required = request.headers.get("X-Curie-Capacity-Admission") == "wait"
            self._admission_gate = asyncio.Event() if admission_required else None
            self._admission_granted = False
            if admission_required:
                self.admission_results[epoch] = "pending"
            self.turn_ready = not admission_required
            # Clear ownership even if a client disconnects while waiting for
            # admission or for the scripted turn to finish.
            try:
                if admission_required:
                    gate = self._admission_gate
                    assert gate is not None
                    try:
                        await asyncio.wait_for(gate.wait(), timeout=self.admission_timeout_s)
                    except TimeoutError:
                        pass
                    if not self._admission_granted:
                        self.admission_results[epoch] = "denied"
                        return resp
                    self.turn_ready = True
                self.queried.append(body["text"])
                for frame in script:
                    await resp.write((frame.model_dump_json() + "\n").encode("utf-8"))
                if self.abort_after_frames:
                    transport = request.transport
                    assert transport is not None
                    transport.close()
                    return resp
                if self.hold is not None:
                    await self.hold.wait()  # type: ignore[attr-defined]
                    for frame in self.tail:
                        await resp.write((frame.model_dump_json() + "\n").encode("utf-8"))
            finally:
                self.turn_ready = False
                self._admission_gate = None
                self.turn_epoch = None
                self.turn_active = False
        # Normal path only: on a dead transport this raises, and there is no
        # eof to send to a client that already went away.
        await resp.write_eof()
        return resp

    async def _steer(self, request: web.Request) -> web.Response:
        self.steer_headers.append(dict(request.headers))
        body = await request.json()
        if not self.turn_active or (self._admission_gate is not None and not self.turn_ready):
            return web.json_response({"error": "no active turn"}, status=409)
        self.steers.append(body["text"])
        self.steer_bodies.append(body)
        return web.json_response({"ok": True})

    async def _turn_admit(self, request: web.Request) -> web.Response:
        epoch = request.headers.get("X-Curie-Turn-Epoch")
        body = await request.json()
        gate = self._admission_gate
        if (
            gate is None
            or gate.is_set()
            or not self.turn_active
            or epoch != self.turn_epoch
            or type(body.get("allow")) is not bool
        ):
            return web.json_response({"error": "turn epoch is not pending"}, status=409)
        allowed = body["allow"]
        self._admission_granted = allowed
        assert epoch is not None
        self.admission_results[epoch] = "granted" if allowed else "denied"
        self.admissions.append((epoch, allowed))
        gate.set()
        if allowed and self.admit_response_gate is not None:
            await self.admit_response_gate.wait()
        return web.json_response({"ok": True})

    async def _interrupt(self, request: web.Request) -> web.Response:
        self.interrupt_headers.append(dict(request.headers))
        self.interrupts += 1
        if self.hold is not None:
            self.hold.set()  # type: ignore[attr-defined]
        # ``accept`` is the gate before prepare. Releasing it here would hide a
        # kill that lands after the POST is received and before the stream starts.
        return web.json_response({"ok": True})

    async def _timeout(self, request: web.Request) -> web.Response:
        self.timeout_headers.append(dict(request.headers))
        self.timeout_calls += 1
        self.timeout_handler_entered.set()
        if self.timeout_delay_seconds:
            await asyncio.sleep(self.timeout_delay_seconds)
        status = self.timeout_status if self.timeout_status is not None else 404
        if status == 200 and request.headers.get("X-Curie-Turn-Epoch") != self.turn_epoch:
            status = 409
        if status == 200:
            gate = self._admission_gate
            if gate is not None and not gate.is_set():
                gate.set()
            elif self.hold is not None:
                self.hold.set()  # type: ignore[attr-defined]
        return web.json_response({"ok": status == 200}, status=status)


# --- Delivery-lease test helpers (ADR-0131, #1971) -----------------------------
#
# Shared by ``test_delivery_ownership.py`` and ``test_long_turn_evidence.py``,
# which both drive real ``Consumer``/``Kernel`` pairs against the delivery
# lease. Living here rather than duplicated in each file keeps them from
# quietly diverging on the ``lease is None`` forwarding branch, which encodes
# the kernel's optional-lease call contract: a signature change to
# ``Kernel.process_event`` breaks both call sites identically.


class _ProcessEventSpy:
    """Wraps ``kernel.process_event``, recording each call and its lease.

    The lease is what the whole feature threads through the sacred handler, so
    recording it (rather than only counting calls) is what lets a test assert on
    the generation and the inherited deadline the kernel actually received. The
    ``lease is None`` branch forwards the ORIGINAL one-argument call so that,
    before the feature lands, these tests fail on a missing lease rather than on
    a ``TypeError`` from a keyword the signature does not have yet.
    """

    def __init__(self, kernel: Any) -> None:
        self._inner = kernel.process_event
        self.calls: list[tuple[str, Any]] = []
        kernel.process_event = self

    async def __call__(self, qevent: QueuedTurn, *, lease: Any = None) -> None:
        self.calls.append((qevent.event_id, lease))
        if lease is None:
            await self._inner(qevent)
        else:
            await self._inner(qevent, lease=lease)

    def leases_for(self, event_id: str) -> list[Any]:
        return [lease for eid, lease in self.calls if eid == event_id]

    def entries_for(self, event_id: str) -> int:
        return sum(1 for eid, _ in self.calls if eid == event_id)


def _failing_process_event(h: Any) -> list[str]:
    """Replace ``process_event`` with a raiser; returns the attempt log.

    The incident's shape exactly: the handler raised, the consumer logged and
    left the entry pending. Each appended id is one delivery that reached the
    kernel, which is what "the retry actually happened" means here.

    Shared by ``test_turn_not_started.py`` and ``test_delivery_ownership.py``,
    which both drive this same arrangement against the real ``Consumer``.
    """
    attempts: list[str] = []

    async def failing(qevent: QueuedTurn, *, lease: Any = None) -> None:
        attempts.append(qevent.event_id)
        raise RuntimeError("simulated handler failure")

    h.kernel.process_event = failing  # type: ignore[method-assign,assignment]
    return attempts


def _updates_for(h: Any, thread: str) -> list[str]:
    """Every reply.update text delivered to ONE thread, in order.

    ``sink.last_text`` and ``sink.updates`` are fleet-wide: two threads in one
    channel share both the address and the placeholder ref, and since #2433 a
    failed delivery edits its own placeholder with the not-started notice, so
    the last edit the sink saw belongs to whichever thread failed most
    recently rather than to the healthy one. A per-thread read therefore goes
    through the neutral event log, where the target carries the conversation
    id.

    Shared by ``test_turn_not_started.py`` and ``test_consumer_dead_letter.py``,
    which both assert on one thread's replies amid a fleet-wide sink.
    """
    return [
        event.text or ""
        for event, _route, _best in h.sink.events
        if isinstance(event, ReplyUpdate)
        and event.message is None
        and event.target.conversation_id == thread
    ]


async def _pending_rows(h: Any) -> dict[str, int]:
    """Every pending entry id -> its current ``times_delivered``."""
    rows = await h.async_redis.xpending_range(
        h.config.stream, h.config.consumer_group, min="-", max="+", count=50
    )
    return {row["message_id"]: int(row["times_delivered"]) for row in rows}


def _closed_port() -> int:
    """A loopback port nothing is listening on.

    Bind to port 0, read what the OS handed out, close it again. Used as the
    fleet-wide ``runner_port`` trap described in ``kernel_harness``: dialling it
    must fail, so a lost per-sandbox port is a loud test failure rather than a
    silent fall-back onto the one shared fake runner.
    """
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


@dataclass
class Harness:
    substrate: SandboxSubstrate
    kernel: Kernel
    sink: FakeSink
    runner: FakeRunner
    config: WorkerConfig
    async_redis: AsyncRedis
    fake_k8s: FakeK8s
    card_store: ApprovalCardStore
    killswitch: object | None = None
    # The opt-in per-sandbox fake runners, keyed by the port each is serving on,
    # so a test can map an asserted ``fake_k8s.assigned_ports`` value back to the
    # runner that answered for that sandbox. Empty unless ``per_sandbox_runners``
    # was passed; ``runner`` above stays the shared one either way. Appended LAST
    # and defaulted so the existing 9-positional construction below stays valid.
    runners: dict[int, FakeRunner] = field(default_factory=dict)


@pytest.fixture
def make_harness(
    names: dict[str, str], sync_redis: redis.Redis
) -> Callable[..., contextlib.AbstractAsyncContextManager[Harness]]:
    """A factory the tests call inside their asyncio.run body: ``make_harness()``.

    Closes over the per-test names and the sync Valkey client so tests need no
    conftest import (which importlib mode makes fragile). Optional kwargs:
    ``binding`` (a resolver injected into the kernel), ``actions`` (an action
    ledger recorder), ``with_killswitch``
    (build a real KillSwitch wired to the kernel) and ``sink`` (any ``ReplySink``
    -- a real ``ReplySinkRouter`` for the adapter-selection tests, T-B3/T-B4);
    ``sibling_limit_factory`` builds the kernel's sibling limit from the
    harness's own Valkey client and config, and ``progress_factory`` its
    deliberate progress store the same way, and ``sweep_factory`` its
    ``SweepCoverage`` (ADR-0160, #2878; omitted, the kernel has no sweep
    service and every cron turn runs exactly as before); the rest are config
    overrides.
    ``runner_total_timeout_s`` is an ordinary
    config override: it drives BOTH the ``WorkerConfig`` and the
    ``RunnerClient``'s streaming budget (mirroring ``run.py``), so a test that
    expires the stream mid-flight (#2011) passes a fractional value and the
    config's own ``runner_total_timeout_s <= delivery_budget_s`` validator still
    judges what the client actually does.

    ``per_sandbox_runners`` (default 0, meaning "unchanged") starts N ADDITIONAL
    fake runners, one per sandbox, and exposes them as ``Harness.runners``. Pass
    it when the test is about several threads running AT ONCE: with the shared
    single runner, every sandbox dials one fake with one ``turn_active`` flag, so
    the kernel reads every thread as busy and a fan-out test would "prove" that
    independent threads serialize."""

    def factory(**overrides: object) -> contextlib.AbstractAsyncContextManager[Harness]:
        return kernel_harness(names, sync_redis, **overrides)

    return factory


def purge_test_state(
    sync_redis: redis.Redis, names: dict[str, str], config: WorkerConfig
) -> None:
    """Start the test from a clean stream and consumer group (#6266).

    Whatever an earlier run left under this test's own names, such as a stream
    with a pending entry, its consumer group and consumers, its dead-letter
    stream and every key under its prefixes, is removed before the kernel is
    built. A run killed before its teardown leaves exactly that behind, and a
    consumer group that survived would hand its pending entries and consumers to
    the next kernel built on the same names.
    """

    stream = names["stream"]
    dead = config.dead_letter_stream_name()
    with contextlib.suppress(redis.ResponseError):
        sync_redis.xgroup_destroy(stream, names["group"])
    leftovers = {stream, dead}
    for prefix in (names["prefix"], names["sandbox_prefix"]):
        leftovers.update(sync_redis.scan_iter(match=f"{prefix}*"))
    sync_redis.delete(*leftovers)


@contextlib.asynccontextmanager
async def kernel_harness(
    names: dict[str, str],
    sync_redis: redis.Redis,
    *,
    binding: object | None = None,
    binding_factory: Callable[[WorkerConfig], object] | None = None,
    with_killswitch: bool = False,
    approvals: object | None = None,
    approval_reader: object | None = None,
    actions: object | None = None,
    publication_creator: object | None = None,
    workspace_factory: Callable[[SandboxSubstrate], object] | None = None,
    work_items: object | None = None,
    sink: object | None = None,
    runner_app: web.Application | None = None,
    claim_timeout_seconds: float = 3.0,
    substrate_env: Mapping[str, str] | None = None,
    sandbox_client: SandboxClient | None = None,
    per_sandbox_runners: int = 0,
    hook_runs: object | None = None,
    sibling_limit_factory: Callable[[AsyncRedis, WorkerConfig], object] | None = None,
    progress_factory: Callable[[AsyncRedis, WorkerConfig], object] | None = None,
    sweep_factory: Callable[[AsyncRedis, WorkerConfig], object] | None = None,
    identity_authority: object | None = None,
    pod_termination_wait_s: float = 0.0,
    attachment_access: object | None = None,
    recovery_factory: Callable[[object | None], object] | None = None,
    factory_steering: object | None = None,
    personal_execution_factory: Callable[[AsyncRedis, WorkerConfig], object] | None = None,
    **config_overrides: object,
) -> AsyncIterator[Harness]:
    """Assemble a live kernel. @spec HTTP-INVOCATION-EXECUTION-18."""
    config = make_config(names, **config_overrides)
    purge_test_state(sync_redis, names, config)
    if binding_factory is not None:
        assert binding is None
        binding = binding_factory(config)
    fake_runner = FakeRunner()
    # Most kernel tests use the deliberately tiny ACI fake above.  The coder
    # publication boundary test supplies the real runner app, still with its
    # model seam faked, so the worker consumes production ACI frames.
    server = TestServer(runner_app or fake_runner.app)
    await server.start_server()
    port = server.port
    assert port is not None

    # Opt-in per-sandbox runners. Started HERE, before any claim: the substrate
    # calls ``FakeK8s.create_claim`` synchronously on a worker thread, which can
    # neither start an aiohttp server nor await one.
    extra_servers: list[TestServer] = []
    runners: dict[int, FakeRunner] = {}
    for _ in range(per_sandbox_runners):
        extra_runner = FakeRunner()
        extra_server = TestServer(extra_runner.app)
        await extra_server.start_server()
        assert extra_server.port is not None
        extra_servers.append(extra_server)
        runners[extra_server.port] = extra_runner

    # The fleet-wide fallback port. With per-sandbox runners in play it is set to
    # a deliberately CLOSED port, and that is the negative control that keeps
    # this harness honest: if a future change stops honouring ``SandboxView.port``
    # (``substrate.py``'s ``port=bound.port if bound.port is not None else
    # config.runner_port``), every sandbox falls back to a dead port,
    # ``Kernel._turn_active`` fails CLOSED and reports every thread busy, and the
    # fan-out test fails LOUDLY -- instead of silently sharing one runner, one
    # ``turn_active`` flag, and passing for the wrong reason.
    fleet_port = _closed_port() if per_sandbox_runners else port

    fake_k8s = FakeK8s(runner_ports=list(runners))
    pressure_async_redis: AsyncRedis = AsyncRedis(
        host=_VALKEY_HOST,
        port=_VALKEY_PORT,
        password=_VALKEY_PW or None,
        decode_responses=True,
        socket_timeout=1.0,
        socket_connect_timeout=1.0,
        retry=AsyncRetry(NoBackoff(), 0),
        driver_info=None,
        maint_notifications_config=MaintNotificationsConfig(enabled=False),
    )
    substrate = SandboxSubstrate(
        sandbox_client if sandbox_client is not None else fake_k8s,  # type: ignore[arg-type]
        AffinityStore(
            sync_redis,
            pressure_client=pressure_async_redis,
            key_prefix=names["sandbox_prefix"],
        ),
        replace(
            _substrate_config({"CURIE_ROUTE_TTL_SECONDS": "60", **(substrate_env or {})}),
            namespace="test-ns",
            warm_pool="test-pool",
            runner_port=fleet_port,
            claim_timeout_seconds=claim_timeout_seconds,
            poll_interval_seconds=0.005,
            key_prefix=names["sandbox_prefix"],
        ),
    )
    async_redis: AsyncRedis = AsyncRedis(
        host=_VALKEY_HOST, port=_VALKEY_PORT, password=_VALKEY_PW or None, decode_responses=True
    )
    reply_sink = FakeSink() if sink is None else sink
    # One source of truth, exactly as production does it (``run.py`` builds the
    # real client with ``total_timeout_s=config.runner_total_timeout_s``):
    # ``runner_total_timeout_s`` flows through ``**config_overrides`` into the
    # ``WorkerConfig`` and the client is built from the resulting config. A
    # harness whose client budget could silently disagree with its own config
    # would slip past the config's ``runner_total_timeout_s <=
    # delivery_budget_s`` validator, which now couples the two.
    runner_client = RunnerClient(total_timeout_s=config.runner_total_timeout_s)
    card_store = ApprovalCardStore(async_redis, config)
    workspace = workspace_factory(substrate) if workspace_factory else None
    kernel = Kernel(
        substrate=substrate,
        runner=runner_client,
        sink=reply_sink,  # type: ignore[arg-type]
        lock=ThreadLock(
            async_redis,
            ttl_ms=config.lock_ttl_ms,
            acquire_timeout_s=config.lock_acquire_timeout_s,
            poll_interval_s=config.lock_poll_interval_s,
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
        binding=binding,  # type: ignore[arg-type]
        attachment_access=attachment_access,  # type: ignore[arg-type]
        approvals=approvals,  # type: ignore[arg-type]
        approval_reader=approval_reader,  # type: ignore[arg-type]
        actions=actions,  # type: ignore[arg-type]
        publication_creator=publication_creator,  # type: ignore[arg-type]
        workspace=workspace,  # type: ignore[arg-type]
        work_items=work_items,  # type: ignore[arg-type]
        card_store=card_store,
        route_ttl_seconds=substrate._config.route_ttl_seconds,
        suspended_route_ttl_seconds=substrate._config.suspended_route_ttl_seconds,
        **({"hook_runs": hook_runs} if hook_runs is not None else {}),
        **(
            {"sibling_limit": sibling_limit_factory(async_redis, config)}
            if sibling_limit_factory is not None
            else {}
        ),
        **(
            {"progress": progress_factory(async_redis, config)}
            if progress_factory is not None
            else {}
        ),
        **({"sweep": sweep_factory(async_redis, config)} if sweep_factory is not None else {}),
        **({"identity_authority": identity_authority} if identity_authority is not None else {}),
        # The terminal recovery capture (#5143) is built over the same workspace
        # coordinator the kernel releases through; omitted, the kernel has none.
        **({"recovery": recovery_factory(workspace)} if recovery_factory is not None else {}),
        # The factory Slack steering diversion (#5414); omitted, the kernel has
        # none and every Slack turn takes the ordinary path.
        **({"factory_steering": factory_steering} if factory_steering is not None else {}),
        # The personal execution authority (#5378), built from the harness's own
        # Valkey client and config; omitted, the kernel enforces nothing.
        **(
            {"personal_execution": personal_execution_factory(async_redis, config)}
            if personal_execution_factory is not None
            else {}
        ),
    )
    killswitch = None
    if with_killswitch:
        from curie_worker.killswitch import KillSwitch

        killswitch = KillSwitch(async_redis, on_kill=kernel.interrupt_agent)
        kernel.attach_killswitch(killswitch)
    from curie_worker.kernel import constants as kernel_constants

    _wait_existed = hasattr(kernel_constants, "POD_TERMINATION_WAIT_S")
    _wait_previous = getattr(kernel_constants, "POD_TERMINATION_WAIT_S", None)
    # raising=False equivalent: the attribute need not exist on a reverted source.
    kernel_constants.POD_TERMINATION_WAIT_S = pod_termination_wait_s
    try:
        yield Harness(
            substrate,
            kernel,
            reply_sink,  # type: ignore[arg-type]
            fake_runner,
            config,
            async_redis,
            fake_k8s,
            card_store,
            killswitch,
            runners,
        )
    finally:
        if _wait_existed:
            kernel_constants.POD_TERMINATION_WAIT_S = _wait_previous
        else:
            delattr(kernel_constants, "POD_TERMINATION_WAIT_S")
        with contextlib.suppress(Exception):
            await runner_client.close()
        with contextlib.suppress(Exception):
            await async_redis.aclose()
        with contextlib.suppress(Exception):
            await pressure_async_redis.aclose()
        with contextlib.suppress(Exception):
            await server.close()
        # Every per-sandbox server too: a missed close leaks an aiohttp site for
        # the rest of the pytest session and surfaces as unrelated flakes.
        for extra_server in extra_servers:
            with contextlib.suppress(Exception):
                await extra_server.close()
