"""The Valkey Streams consumer: read, dispatch to the kernel, ack, and recover.

Uses a consumer group on the dispatcher's stream so multiple worker replicas
share the load and every entry is delivered to exactly one consumer. New entries
are read with ``XREADGROUP ... >``; entries that a consumer took but never acked
(a crash mid-run) are reclaimed with ``XAUTOCLAIM`` after an idle timeout and
reprocessed. Reprocessing is safe because the kernel is idempotent (the done
marker) and the side-effect marker blocks auto-retry of a half-run action.

Entries are dispatched concurrently across threads (bounded by a semaphore); the
kernel serializes within a thread. A successfully handled entry is acked; an
entry that raises is left pending for the next reclaim.

Delivery is **bounded** (#505). Reclaim-and-retry is not infinite: an entry that
has already been delivered ``max_delivery`` times and still failed is moved to a
dead-letter stream (``<stream>:dead`` by default) with its original fields plus
``dl_*`` failure metadata, then acked off the group. Without that cap a
permanently-failing entry (the motivating case: a reply POST to a CLI stub URL
that was persisted into a durable approval and is now a dead port) is reclaimed
and re-dispatched forever, silently stalling the whole consumer group. An
unparseable entry takes the same route (``reason="unparseable"``) so poison is
observable instead of being silently acked into the void.

The graveyard itself is capped (approximate ``MAXLEN``, ``dead_letter_maxlen``):
the unparseable path fires per INBOUND entry, so an unbounded graveyard would
grow at full ingest rate on the Valkey the kernel's locks and markers live on.
Dead-letter rows are therefore best-effort -- bounded loss traded against a
platform-wide OOM.

The delivery count is read from Valkey's pending-entries list on every pass and
is NEVER tracked in a process-local dict: the PEL counter is durable, so a
restarted or replacement worker still sees the accumulated count and still caps.
A process-local counter would reset on restart and let a crash-looping worker
retry a poison entry forever -- the exact stall this cap exists to end.
"""

from __future__ import annotations

import asyncio
import hashlib
import logging
import time
from collections.abc import Awaitable, Callable
from contextlib import nullcontext
from datetime import UTC, datetime

from aci_protocol import STREAM_PAYLOAD_FIELD, QueuedTurn
from curie_internal.approval_reminder import APPROVAL_REMINDER_FIELD, ApprovalReminderV1
from curie_internal.turn_queue import from_stream_fields
from curie_telemetry import (
    TRACEPARENT_STREAM_FIELD,
    channel_event_id_scope,
    extract_trace_context,
    operation_span,
    record_metric,
)
from opentelemetry import trace
from opentelemetry.trace import SpanKind, StatusCode
from redis.asyncio import Redis
from redis.exceptions import RedisError

from . import capacity_wait as capacity_wait_module
from .boot_grace import BootGrace
from .capacity_wait import (
    REQUESTER_HANDOFF_REASON,
    WAIT_GENERATION_FIELD,
    WAIT_REPLY_REF_FIELD,
    WAIT_TERMINAL_ONLY_FIELD,
    CapacityWaitExpired,
    CapacityWaitRecord,
    CapacityWaitRefused,
    CapacityWaitRequested,
    CapacityWaitStore,
    RequesterHandoffWaitRequested,
    ThreadOrderWaitRequested,
    order_delivery_scope,
    wait_delivery_scope,
)
from .completion_health import observe_completion_outbox
from .config import WorkerConfig
from .consumer_liveness import ConsumerLivenessStore
from .delivery_lease import DeliveryLease, DeliveryLeaseStore, LeaseLostError
from .identity_authority import TurnAuthorityUnavailable
from .kernel.core import Kernel
from .kernel.routing import _thread_key_for
from .markers import Markers
from .progress import (
    ProgressStore,
    sweep_pending_progress,
    sweep_pending_progress_inboxes,
)
from .stream_consumer import DeliverySpec, ReadLoopSpec, StreamConsumer
from .upgrade_drain import UpgradeDrainGate
from .workitem_dispatch import received_execution_input

logger = logging.getLogger(__name__)

# Pause before retrying the blocking stream read after a transient transport
# error, so a briefly-unreachable Valkey does not spin the read loop hot.
_READ_ERROR_BACKOFF_S = 0.5

# XPENDING page size for the over-cap scan in ``_dead_letter_over_cap``.
# Deliberately NOT ``read_count``: that knob bounds how many entries the READ
# loop dispatches concurrently, whereas this scan dispatches nothing -- it is a
# pure metadata read that discards every under-cap row. Paging it at dispatch
# granularity costs one sequential round-trip per ``read_count`` entries, so a
# large backlog pages for no reason. A healthy tick is unaffected either way:
# the IDLE filter plus the empty-page early-out make it a single round-trip.
_CAP_SCAN_PAGE = 1000

# An operator-requested thread reset (#713): the API SADDs a thread_key here
# (`apps/api/src/curie_api/threadreset.py`) and the maintenance tick claims
# it to force-release that thread's sandbox. `curie local eval` /
# `curie cluster eval` SADDs each eval-owned conversation_id onto the same
# set (#1534) so the next turn's `_handle` (and the tick) release that
# case's sandbox instead of pinning quota until routeTtlSeconds. Frozen
# with the CLI copy in tests/vectors/thread-reset-set.json. Not a stream --
# a one-shot administrative signal has no ordering/redelivery/dead-letter
# needs, so a plain Valkey SET is enough.
THREAD_RESET_SET = "curie:thread-reset-requests"

# Claimed-but-not-yet-released thread-reset requests (#812). The drain MOVES a
# request off THREAD_RESET_SET into this set in one atomic server-side step
# (`_THREAD_RESET_CLAIM_LUA`, #855) -- the claim and the in-progress mark are the
# same operation, so no second replica/tick double-releases it AND that claim
# transition is never observable as a member missing from both sets. It is
# SREMoved only after `release_thread` actually completes. The API's
# `is_pending` reads the UNION of both sets, so the observable "reset still
# outstanding" signal the CLI polls on flips to done only when the sandbox is
# truly released -- not at claim time, and NOT at all if the release raises or
# times out (the key is left here, so the CLI reports the reset as unconfirmed
# rather than a false success). Mirrored verbatim in
# `apps/api/src/curie_api/threadreset.py`, the same cross-service-constant
# pattern as THREAD_RESET_SET itself.
#
# The marker itself carries no claim identity, though: if a second operator
# request for the same thread lands while an earlier release is still
# in-flight, both claims collapse onto this one SADDed key, and the earlier
# release's unconditional SREM on completion empties it (and the union) while
# the later release is still running. That duplicate-request gap predates
# this change and is adjacent to #734 -- not something the atomic claim step
# closes.
THREAD_RESET_INFLIGHT_SET = "curie:thread-reset-inflight"

# Outcome of a drained thread reset (#3699): ``THREAD_RESET_RESULT_PREFIX`` plus
# the thread key holds ``THREAD_RESET_RELEASED`` when ``release_thread`` found a
# route and ``THREAD_RESET_NO_ROUTE`` when the key matched none (so nothing was
# released). The API's ``GET .../reset`` reads it once the reset is no longer
# pending, which is how a caller learns that a hand-built key it queued freed
# nothing. Written before the in-progress marker is cleared, so a poll that
# reads "not pending" always finds it; it expires after
# ``_THREAD_RESET_RESULT_TTL_S`` and the API treats an absent result as unknown.
# The prefix is mirrored verbatim in ``apps/api/src/curie_api/threadreset.py`` and
# frozen in tests/vectors/thread-reset-set.json.
THREAD_RESET_RESULT_PREFIX = "curie:thread-reset-result:"
THREAD_RESET_RELEASED = "released"
THREAD_RESET_NO_ROUTE = "no-route"
_THREAD_RESET_RESULT_TTL_S = 3600

# Claim a thread-reset request and mark it in-progress as ONE atomic unit (#855).
# Valkey runs a script to completion with nothing interleaved, so the claim
# transition -- moving the key from the request set to the in-progress set --
# is never observable as absent from both: there is no window where the API's
# `is_pending` (the UNION of both) reads False for a live request. A
# client-side SPOP-then-SADD pair cannot offer that: the RTT between the two
# commands is a real gap in which the key belongs to neither set, and a poll
# landing in it reads "released" before `release_thread` has even been
# invoked (#812's exact user-visible failure). (This says nothing about a
# repeat request for a thread whose earlier release is still in flight --
# see the identity-less-marker note above THREAD_RESET_INFLIGHT_SET.)
# Returns the claimed member, or Lua `false` (Python ``None``) when the request
# set is empty -- the same bare-member reply shape SPOP itself has.
_THREAD_RESET_CLAIM_LUA = """
local claimed = redis.call('SPOP', KEYS[1])
if claimed then
  redis.call('SADD', KEYS[2], claimed)
end
return claimed
"""

# Per-tick time budget for draining THREAD_RESET_SET (#743, follow-up to
# #739). #739 bounded the courtesy interrupt to 5s per *request*, but the
# drain itself is a serial `while True` over the whole set, inline in
# `_maintenance_loop` alongside `_reclaim_once`/`reap_orphans` -- so N wedged
# resets in one tick still cost N x the per-request bound of no stream
# reclaim and no orphan reaping, just scaled by operator batch size instead
# of by the runner's timeout. Once this budget is spent, the drain stops for
# this tick; `SPOP` only removes what it actually pops, so anything still in
# the set is picked up on the next tick rather than blocking the rest of the
# maintenance work behind an arbitrarily large batch.
_THREAD_RESET_DRAIN_BUDGET_S = 30.0


async def refuse_unconfigured_reminder(_reminder: ApprovalReminderV1) -> None:
    """Fail closed for a lane that has no card delivery."""
    raise RuntimeError("approval reminder delivery is not configured")


class Consumer(StreamConsumer):
    """Runs the read loop and the periodic reclaim/reap maintenance loop."""

    def __init__(
        self,
        *,
        redis: Redis,
        kernel: Kernel,
        config: WorkerConfig,
        leases: DeliveryLeaseStore,
        reminders: Callable[[ApprovalReminderV1], Awaitable[None]],
        max_concurrency: int | None = None,
        drain: UpgradeDrainGate | None = None,
        boot_grace: BootGrace | None = None,
    ) -> None:
        # Capacity parking requires a real delivery fence, so every runs
        # consumer supplies the same lease store the production entry point uses.
        # Acquisition and renewal remain in the shared transport base.
        super().__init__(
            redis,
            leases=leases,
            on_lease_lost=self._interrupt_on_lease_lost,
            on_entry_vanished=self._notice_vanished_entry,
            on_over_cap_dead_lettered=self._notice_delivery_exhausted,
            drain=drain,
            liveness_store=ConsumerLivenessStore(redis),
        )
        # The base class narrows self._redis to the StreamBroker port (stream
        # verbs only, by design -- a second broker implementation need not
        # support anything else). The thread-reset drain (#713) needs a plain
        # Valkey SET (SADD/SPOP), which isn't part of that port's contract, so
        # it gets its own concretely-typed handle onto the same connection
        # rather than widening StreamBroker for one unrelated feature.
        self._valkey: Redis = redis
        self._kernel = kernel
        self._reminders = reminders
        self._config = config
        # The #3079 startup window for maintenance step failures. The Consumer
        # is built once at worker boot (run.py build()), and a supervisor
        # restart re-enters run() on this same instance, so the window is
        # anchored at boot and never reopened.
        self._boot_grace = boot_grace if boot_grace is not None else BootGrace.starting_now()
        self._waits = CapacityWaitStore(redis, config)
        # None, which the production entry point passes, sizes the lane from
        # CURIE_WORKER_MAX_CONCURRENCY; an explicit value is for tests.
        self._max_concurrency = (
            config.max_concurrency if max_concurrency is None else max_concurrency
        )
        self._sem = asyncio.Semaphore(self._max_concurrency)
        self._inflight: set[asyncio.Task[None]] = set()
        # The reclaim/dead-letter knobs the shared base machinery reads. Built
        # after self._config is stored; handler is the bound self._dispatch. The
        # over-cap reason and the success-log format string are load-bearing:
        # dead_letter_log MUST stay byte-identical to
        # dead_letter_alert._DEAD_LETTER_MESSAGE and logger MUST be this module's
        # logger, or the CRITICAL dead-letter alert silently stops firing.
        self._delivery = DeliverySpec(
            stream=config.stream,
            group=config.consumer_group,
            consumer=config.consumer_name,
            dead_letter_target=config.dead_letter_stream_name(),
            over_cap_reason="max-delivery-exceeded",
            max_delivery=config.max_delivery,
            dead_letter_maxlen=config.dead_letter_maxlen,
            reclaim_min_idle_ms=config.reclaim_min_idle_ms,
            dead_consumer_idle_ms=config.dead_consumer_idle_ms,
            heartbeat_ttl_ms=config.consumer_heartbeat_ttl_ms,
            capability_ttl_ms=config.consumer_capability_ttl_ms,
            read_count=config.read_count,
            cap_scan_page=_CAP_SCAN_PAGE,
            telemetry_source="worker",
            handler=self._dispatch,
            logger=logger,
            dead_letter_log="dead-lettered entry %s after %d deliveries (reason=%s) -> %s",
            dead_letter_fail_log="dead-lettering entry %s failed; left pending, not dispatched",
            lease_expired_idle_ms=config.lease_expired_idle_ms_value(),
        )

    async def ensure_group(self) -> None:
        """Create the consumer group (and the stream) if it does not exist.

        Created at ``$`` (the stream's current tail) so a first boot against a
        stream that already carries entries does NOT replay the whole backlog:
        a persistent Valkey that accumulated stale Slack mentions while no worker
        ran would otherwise storm every one of them into a live turn the moment
        the group is created. Only entries produced after the group exists are
        delivered; crash-recovery of in-flight entries is unaffected (it works
        off the pending list, not the group's start id). An existing group is
        left untouched.
        """
        await self._ensure_group(self._config.stream, self._config.consumer_group, start_id="$")

    async def run(self) -> None:
        await self.ensure_group()
        # The startup sweep covers the case redelivery can NEVER reach: a turn
        # whose stream entry was already acked owes no redelivery, so a
        # completion left owed by the crash that stopped the last process would
        # otherwise sit in the outbox forever.
        #
        # It runs CONCURRENTLY with consumption, never ahead of it. The backlog
        # it drains is exactly the one an outage left behind, and each record is
        # an HTTP attempt against an adapter that may still be down -- awaiting
        # it here made a healthy worker's ability to read turns at all wait on
        # the recovery of the thing that broke. Owed completions are recovered on
        # their own timeline; live traffic does not queue behind them.
        await self._run_consumer_generation(
            {
                "startup-completion-sweep": self._startup_completion_sweep,
                "read": self._read_loop,
                "maintenance": self._maintenance_loop,
                "capacity-wake": self._capacity_wake_loop,
                "capacity-notices": self._capacity_notice_loop,
                "prompt-reclaim": self._prompt_reclaim_loop,
            },
            may_complete=frozenset({"startup-completion-sweep"}),
        )

    def _generation_inflight_tasks(self) -> set[asyncio.Task[None]]:
        return set(self._inflight)

    def _reset_generation_resources(self) -> None:
        self._inflight.clear()
        self._sem = asyncio.Semaphore(self._max_concurrency)

    async def _startup_completion_sweep(self) -> None:
        try:
            await self._kernel.sweep_pending_completions()
        except Exception:
            logger.exception("startup completion sweep failed")

    # -- read loop ------------------------------------------------------------

    async def _read_loop(self) -> None:
        await self._consume(
            ReadLoopSpec(
                stream=self._config.stream,
                group=self._config.consumer_group,
                consumer=self._config.consumer_name,
                count=self._config.read_count,
                block_ms=self._config.read_block_ms,
                backoff_s=_READ_ERROR_BACKOFF_S,
                timeout_msg="stream read timed out (idle); retrying: %s",
                connection_msg="stream read failed transiently; retrying: %s",
                logger=logger,
            ),
            self._dispatch,
        )

    def _transfer_capacity(self) -> int | None:
        # Mirrors the semaphore rather than reading it: ``_dispatch`` adds to
        # ``_inflight_ids`` immediately after ``self._sem.acquire()`` and
        # ``_handle``'s finally discards it beside ``self._sem.release()``, so the
        # two move together and this is the free-slot count without touching
        # asyncio.Semaphore internals.
        return max(0, self._max_concurrency - len(self._inflight_ids))

    async def _dispatch(self, entry_id: str, fields: dict[str, str]) -> None:
        if entry_id in self._inflight_ids:
            return  # already being handled by this consumer
        # Acquire a capacity slot BEFORE spawning the handler so a burst larger
        # than max_concurrency exerts backpressure on the read loop instead of
        # claiming the whole backlog into this consumer's local queue (which would
        # starve other replicas and make a crash wait out the reclaim window).
        await self._sem.acquire()
        if self._should_stop():
            self._sem.release()
            return
        self._inflight_ids.add(entry_id)
        task = asyncio.create_task(self._handle(entry_id, fields))
        self._inflight.add(task)
        task.add_done_callback(self._inflight.discard)

    async def _send_wait_notice(self, record: CapacityWaitRecord) -> None:
        # @spec HTTP-INVOCATION-EXECUTION-18: no unverified courtesy or false delivery flag.
        if "curie_identity_context_v1" in record.fields:
            await self._waits.suppress_http_notices(record.event_id, record.generation)
            return
        token = await self._waits.claim_notice(record.event_id, record.generation)
        if token is None:
            return
        delivered = False
        reply_ref: str | None = None
        try:
            qevent = from_stream_fields(record.fields)
            if record.reply_ref is not None and qevent.reply_handle is not None:
                qevent = qevent.model_copy(
                    update={
                        "reply_handle": qevent.reply_handle.model_copy(
                            update={"placeholder": record.reply_ref}
                        )
                    }
                )
            async with asyncio.timeout(capacity_wait_module._NOTICE_SEND_TIMEOUT_S):
                ack = await self._kernel.notify_capacity_queued(
                    qevent,
                    wait_reply_ref=record.reply_ref,
                    wait_reason=record.wait_reason or capacity_wait_module.WAIT_REASON_ADMISSION,
                )
            reply_ref = ack.ref
            delivered = True
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.warning(
                "capacity wait notice failed for event %s",
                record.event_id,
                exc_info=True,
            )
        finally:
            # Cancellation of the notice loop must not skip this write. The
            # lock is what stops a wake from finishing the turn while the
            # queued edit is still in flight; leaving it behind, or leaving
            # notice_pending set, lets that edit land after the answer.
            finish = asyncio.create_task(
                self._waits.finish_notice(
                    record.event_id,
                    record.generation,
                    token,
                    delivered=delivered,
                    reply_ref=reply_ref,
                )
            )
            try:
                await asyncio.shield(finish)
            except asyncio.CancelledError:
                await finish
                raise

    async def _repair_wait_notices(self) -> None:
        for record in await self._waits.notices_due():
            await self._send_wait_notice(record)

    async def _repair_expiry_notices(self) -> None:
        for record in await self._waits.expiry_notices_due():
            if "curie_identity_context_v1" in record.fields:
                await self._waits.suppress_http_notices(record.event_id, record.generation)
                continue
            token = await self._waits.claim_expiry_notice(record.event_id, record.generation)
            if token is None:
                continue
            delivered = False
            reply_ref: str | None = None
            try:
                qevent = from_stream_fields(record.fields)
                if record.reply_ref is not None and qevent.reply_handle is not None:
                    qevent = qevent.model_copy(
                        update={
                            "reply_handle": qevent.reply_handle.model_copy(
                                update={"placeholder": record.reply_ref}
                            )
                        }
                    )
                async with asyncio.timeout(capacity_wait_module._NOTICE_SEND_TIMEOUT_S):
                    ack = await self._kernel.notify_capacity_expired(
                        qevent, cause=record.cause, wait_reply_ref=record.reply_ref
                    )
                delivered = True
                reply_ref = ack.ref
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.warning(
                    "capacity wait expiry notice failed for event %s",
                    record.event_id,
                    exc_info=True,
                )
            finally:
                finish = asyncio.create_task(
                    self._waits.finish_expiry_notice(
                        record.event_id,
                        record.generation,
                        token,
                        delivered=delivered,
                        reply_ref=reply_ref,
                    )
                )
                try:
                    await asyncio.shield(finish)
                except asyncio.CancelledError:
                    await finish
                    raise

    async def _expire_wait_delivery(
        self,
        entry_id: str,
        qevent: QueuedTurn,
        generation: int,
        lease: DeliveryLease,
    ) -> None:
        record = await self._waits.get(qevent.event_id)
        if record is not None and not record.grant_confirmed and record.grant_epoch is not None:
            result = await self._kernel.resolve_capacity_grant(qevent, record.grant_epoch)
            if result == "granted":
                confirmed = await self._waits.confirm_grant(
                    qevent.event_id, generation, lease, record.grant_epoch
                )
                # A confirmed start follows the ordinary bounded retry path.
                # This delivery stays pending for reclaim, never a no-start
                # expiry despite the lost grant response.
                if record.state == "active" or not confirmed:
                    return
            if result == "unknown":
                await self._waits.mark_grant_unknown(
                    qevent.event_id, generation, record.grant_epoch
                )
        if not await self._waits.flag_expiry(qevent.event_id, generation):
            return
        record = await self._waits.get(qevent.event_id)
        if record is None:
            return
        http_delivery = "curie_identity_context_v1" in record.fields
        notice_arguments = {"send_notice": False} if http_delivery else {}
        delivered, reply_ref = await self._kernel.expire_capacity_wait(
            qevent,
            lease=lease,
            cause=record.cause,
            grant_epoch=record.grant_epoch,
            wait_reply_ref=record.reply_ref,
            **notice_arguments,
        )
        if not await self._waits.mark_terminal(qevent.event_id, generation):
            return
        if http_delivery:
            await self._waits.suppress_http_notices(qevent.event_id, generation)
        if delivered:
            await self._waits.finish_expiry_notice(
                qevent.event_id,
                generation,
                None,
                delivered=True,
                reply_ref=reply_ref,
            )
        lease.raise_if_lost()
        await self._ack(entry_id)
        await self._settle_delivery_best_effort(entry_id)

    async def _handle(self, entry_id: str, fields: dict[str, str]) -> None:
        started = time.monotonic()
        parent = extract_trace_context(fields)
        parent_is_valid = trace.get_current_span(parent).get_span_context().is_valid
        malformed_carrier = TRACEPARENT_STREAM_FIELD in fields and not parent_is_valid
        metric_attributes = {
            "service.name": "curie-worker",
            "source": "worker",
        }
        process_outcome = "failure"
        try:
            with operation_span(
                "curie.queue.process",
                kind=SpanKind.CONSUMER,
                parent=parent,
                attributes=metric_attributes,
            ) as span:
                if malformed_carrier:
                    logger.warning("malformed stream trace context ignored; processing as a root")
                    span.add_event("trace.context.malformed", {"outcome": "failure"})
                elif TRACEPARENT_STREAM_FIELD not in fields:
                    span.add_event("trace.context.missing", {"outcome": "success"})

                # ADR-0131: hold delivery AUTHORITY for the whole body. Owning
                # the PEL row is necessary but not sufficient -- a peer replica
                # that took the row (a reclaim, an XAUTOCLAIM) is refused here
                # rather than allowed to run the same turn a second time. The
                # lifecycle (acquire, background heartbeat, release) lives in the
                # shared base so this lane and the eval lane cannot diverge.
                async with self._delivery_lease(entry_id, fields) as lease:
                    if lease is None:
                        # Another owner holds it. Return WITHOUT acking: the
                        # entry stays pending for whoever legitimately owns it.
                        # A refusal is a normal early return, never an exception
                        # -- an exception here would be caught by ``_consume``'s
                        # isolation guard and logged as a failure, which is a
                        # stack trace per entry for the routine case of losing a
                        # race.
                        return
                    try:
                        if APPROVAL_REMINDER_FIELD in fields:
                            if (
                                STREAM_PAYLOAD_FIELD in fields
                                or "curie_identity_context_v1" in fields
                            ):
                                raise ValueError("reminder entries cannot carry a turn")
                            raw_reminder = fields[APPROVAL_REMINDER_FIELD]
                            if not isinstance(raw_reminder, str) or len(raw_reminder) > 1024:
                                raise ValueError("invalid approval reminder size")
                            reminder = ApprovalReminderV1.model_validate_json(raw_reminder)
                        else:
                            reminder = None
                        # @spec HTTP-INVOCATION-EXECUTION-18: hash before any wire rewrite.
                        identity_arguments: dict[str, str] = {}
                        if "curie_identity_context_v1" in fields:
                            raw_payload = fields[STREAM_PAYLOAD_FIELD]
                            context = fields["curie_identity_context_v1"]
                            identity_arguments = {
                                "http_identity_context": context if type(context) is str else "",
                                "original_payload_sha256": hashlib.sha256(
                                    raw_payload.encode("utf-8"),
                                ).hexdigest(),
                                # @spec HTTP-APPROVAL-CONTINUITY-4: exact bytes for creation.
                                "original_payload": raw_payload,
                            }
                        if reminder is None:
                            qevent = from_stream_fields(fields)
                    except Exception as exc:
                        if hasattr(span, "set_status"):
                            span.set_status(StatusCode.ERROR)
                        span.add_event(
                            "queue.message.unparseable",
                            {"outcome": "failure", "error.class": type(exc).__name__},
                        )
                        record_metric(
                            "curie.queue.process",
                            attributes={**metric_attributes, "outcome": "failure"},
                        )
                        logger.exception("unparseable stream entry %s; dead-lettering", entry_id)
                        await self._dead_letter(
                            entry_id,
                            fields,
                            reason="unparseable",
                            delivery_count=await self._pending_delivery_count(entry_id),
                        )
                        return

                    if reminder is not None:
                        lease.raise_if_lost()
                        await self._reminders(reminder)
                        lease.raise_if_lost()
                        await self._ack(entry_id)
                        await self._settle_delivery_best_effort(entry_id)
                        process_outcome = "success"
                        return

                    # The ``curie.queue.process`` span opened before the parse,
                    # so the id is attached post-hoc. This mutates only THIS
                    # turn's own span, so it is safe ahead of the drain below.
                    if qevent.event_id:
                        span.set_attribute("event_id", qevent.event_id)

                    order_blocked = False
                    order_error: Exception | None = None
                    if self._kernel._can_park(qevent):
                        thread_key = _thread_key_for(qevent)

                        def identify_predecessor(candidate_fields: dict[str, str]) -> str | None:
                            try:
                                candidate = from_stream_fields(candidate_fields)
                                matches = (
                                    self._kernel._can_park(candidate)
                                    and _thread_key_for(candidate) == thread_key
                                )
                            except (KeyError, ValueError):
                                return None
                            return candidate.event_id if matches else None

                        try:
                            order_blocked = await self._waits.has_predecessor(
                                _thread_key_for(qevent),
                                qevent.event_id,
                                entry_id,
                                lease,
                                identify=identify_predecessor,
                            )
                            if order_blocked:
                                local_order = self._kernel._acquire_order_entry(thread_key)
                                try:
                                    async with local_order.lock:
                                        order_blocked = await self._waits.has_predecessor(
                                            thread_key,
                                            qevent.event_id,
                                            entry_id,
                                            lease,
                                            identify=identify_predecessor,
                                        )
                                finally:
                                    self._kernel._release_order_entry(thread_key, local_order)
                        except RedisError:
                            order_blocked = True
                        except (LeaseLostError, CapacityWaitRefused) as exc:
                            order_error = exc

                    raw_resume_claimed = False
                    redundant_resume = False
                    recovered_wait: CapacityWaitRecord | None = None
                    approval_resume = self._kernel._is_approval_resume(qevent.event_id)
                    if (
                        approval_resume
                        and WAIT_GENERATION_FIELD not in fields
                        and self._leases is not None
                    ):
                        raw_resume_claimed = await self._leases.claim_resume(
                            lease, qevent.event_id, consumer=self._spec.consumer
                        )
                        redundant_resume = not raw_resume_claimed
                        if raw_resume_claimed:
                            try:
                                resume_wait = await self._waits.prepare_resume(
                                    qevent.event_id, lease
                                )
                            except (CapacityWaitRefused, LeaseLostError) as exc:
                                logger.warning(
                                    "approval resume wait refused for event %s; "
                                    "keeping pending: %s",
                                    qevent.event_id,
                                    exc,
                                )
                                record_metric(
                                    "curie.queue.settle",
                                    attributes={**metric_attributes, "outcome": "pending"},
                                )
                                return
                            if resume_wait is not None:
                                redundant_resume = resume_wait.wake_entry != entry_id
                                if not redundant_resume:
                                    recovered_wait = resume_wait
                                    fields[WAIT_GENERATION_FIELD] = str(resume_wait.generation)
                                    if resume_wait.reply_ref is not None:
                                        fields[WAIT_REPLY_REF_FIELD] = resume_wait.reply_ref

                    wait_generation: int | None = None
                    if WAIT_GENERATION_FIELD in fields:
                        wait_generation = int(fields[WAIT_GENERATION_FIELD])
                        if WAIT_REPLY_REF_FIELD in fields and qevent.reply_handle is not None:
                            qevent = qevent.model_copy(
                                update={
                                    "reply_handle": qevent.reply_handle.model_copy(
                                        update={"placeholder": fields[WAIT_REPLY_REF_FIELD]}
                                    )
                                }
                            )
                        wait_state = await self._waits.check_delivery(
                            qevent.event_id, wait_generation
                        )
                        if wait_state == "pending":
                            # The earlier grant has no confirmed result. Leave
                            # this entry pending until its fixed wait deadline.
                            return
                        if WAIT_TERMINAL_ONLY_FIELD in fields and wait_state == "ready":
                            logger.warning(
                                "capacity terminal delivery was not due for event %s",
                                qevent.event_id,
                            )
                            return
                        if wait_state == "stale" or await Markers(
                            self._valkey, self._config
                        ).is_terminal(qevent.event_id):
                            if wait_state != "stale":
                                if not await self._waits.mark_terminal(
                                    qevent.event_id, wait_generation
                                ):
                                    return
                            await self._kernel._reemit_pending_completion(qevent.event_id)
                            lease.raise_if_lost()
                            await self._ack(entry_id)
                            await self._settle_delivery_best_effort(entry_id)
                            return
                        if wait_state == "expired":
                            await self._expire_wait_delivery(
                                entry_id, qevent, wait_generation, lease
                            )
                            return

                    if approval_resume:
                        # One live delivery or durable wait owns a resume. ACK
                        # copies while that winner retains the work; reclaiming
                        # a redundant entry would spend its delivery budget.
                        if redundant_resume or (
                            not raw_resume_claimed
                            and self._leases is not None
                            and not await self._leases.claim_resume(
                                lease, qevent.event_id, consumer=self._spec.consumer
                            )
                        ):
                            if wait_generation is not None:
                                record_metric(
                                    "curie.queue.settle",
                                    attributes={**metric_attributes, "outcome": "pending"},
                                )
                                return
                            logger.debug(
                                "approval resume %s already owned or waiting; ack duplicate %s",
                                qevent.event_id,
                                entry_id,
                            )
                            try:
                                lease.raise_if_lost()
                                await self._ack(entry_id)
                            except LeaseLostError:
                                logger.warning(
                                    "refusing to ack redundant approval resume entry %s: "
                                    "this owner lost the delivery lease",
                                    entry_id,
                                )
                                record_metric(
                                    "curie.queue.settle",
                                    attributes={**metric_attributes, "outcome": "pending"},
                                )
                                return
                            await self._settle_delivery_best_effort(entry_id)
                            process_outcome = "success"
                            span.add_event("queue.message.acked", {"outcome": "ack"})
                            record_metric(
                                "curie.queue.process",
                                attributes={**metric_attributes, "outcome": "success"},
                            )
                            record_metric(
                                "curie.queue.settle",
                                attributes={**metric_attributes, "outcome": "ack"},
                            )
                            return

                    age = self._message_age_seconds(qevent.received_at)
                    for name in (
                        "curie.queue.wait.duration",
                        "curie.queue.message.age",
                    ):
                        record_metric(
                            name,
                            age,
                            attributes={**metric_attributes, "outcome": "success"},
                        )
                    record_metric(
                        "curie.turn.accepted",
                        attributes={
                            "service.name": "curie-worker",
                            "source": "worker",
                            "outcome": "accepted",
                        },
                    )
                    # Eval (and operator reset-thread) SADDs onto THREAD_RESET_SET
                    # when a sandbox should be released. Drain those before this
                    # turn claims so a following eval case or cluster message does
                    # not wait for the maintenance tick with quota already full.
                    # A failed drain must not fail the turn; the next handle or
                    # maintenance tick retries the remaining requests (#1534).
                    try:
                        if await self._valkey.scard(THREAD_RESET_SET):
                            await self._drain_thread_reset_requests()
                    except Exception:
                        logger.exception(
                            "thread-reset drain before turn %s failed; continuing",
                            entry_id,
                        )
                    # Opened AFTER the thread-reset drain on purpose: the
                    # drain tears down OTHER threads (release_thread opens
                    # curie.runner.rpc, curie.thread.lock and
                    # curie.sandbox.release, the last via asyncio.to_thread,
                    # which COPIES this context). Opening the scope earlier
                    # would stamp another thread's teardown with this turn's
                    # event id -- silent wrong correlation. Do not move it up.
                    # Likewise, do not add teardown or maintenance work for a
                    # DIFFERENT thread inside this scope: it would be stamped
                    # with this turn's event id and land in this request's trace.
                    with channel_event_id_scope(qevent.event_id):
                        try:
                            with (
                                (
                                    order_delivery_scope(
                                        self._waits,
                                        qevent.event_id,
                                        _thread_key_for(qevent),
                                        lease,
                                    )
                                    if self._kernel._can_park(qevent)
                                    else nullcontext()
                                ),
                                (
                                    wait_delivery_scope(
                                        self._waits, qevent.event_id, wait_generation, lease
                                    )
                                    if wait_generation is not None
                                    else nullcontext()
                                ),
                            ):
                                if order_error is not None:
                                    raise order_error
                                if order_blocked:
                                    raise ThreadOrderWaitRequested()

                                if (
                                    recovered_wait is not None
                                    and recovered_wait.grant_epoch is not None
                                ):
                                    await self._kernel.resolve_capacity_grant(
                                        qevent, recovered_wait.grant_epoch
                                    )
                                with received_execution_input(qevent.event_id, qevent.text):
                                    await self._kernel.process_event(
                                        qevent,
                                        lease=lease,
                                        **identity_arguments,
                                    )
                                if self._kernel._can_park(
                                    qevent
                                ) and await self._kernel._markers.is_terminal(qevent.event_id):
                                    try:
                                        await self._waits.finish_order(
                                            _thread_key_for(qevent),
                                            qevent.event_id,
                                            lease,
                                            started=False,
                                        )
                                    except RedisError:
                                        logger.warning(
                                            "settled thread order cleanup unavailable for %s",
                                            qevent.event_id,
                                        )
                        except TurnAuthorityUnavailable:
                            logger.warning(
                                "Current invocation authority unavailable; keeping pending"
                            )
                            record_metric(
                                "curie.queue.settle",
                                attributes={**metric_attributes, "outcome": "pending"},
                            )
                            return
                        except CapacityWaitExpired:
                            if wait_generation is None:
                                raise
                            await self._expire_wait_delivery(
                                entry_id, qevent, wait_generation, lease
                            )
                            return
                        except CapacityWaitRequested as requested:
                            # ADR 0270 decision 3: a different requester's
                            # deferral waits outside the thread order, so the
                            # live turn's requester keeps steering it. Its
                            # order slot, registered before the kernel ran, is
                            # released first, and the record's sticky reason
                            # keeps every wake and re-park out of the order.
                            handoff = isinstance(requested, RequesterHandoffWaitRequested)
                            parkable = self._kernel._can_park(qevent)
                            try:
                                if handoff and parkable:
                                    await self._waits.finish_order(
                                        _thread_key_for(qevent),
                                        qevent.event_id,
                                        lease,
                                        started=True,
                                    )
                                record = await self._waits.park(
                                    entry_id,
                                    fields,
                                    qevent.event_id,
                                    lease,
                                    thread_key=(
                                        _thread_key_for(qevent)
                                        if parkable and not handoff
                                        else None
                                    ),
                                    wait_reason=requested.wait_reason,
                                    reason=REQUESTER_HANDOFF_REASON if handoff else "",
                                )
                            except Exception:
                                logger.exception(
                                    "capacity wait park failed for entry %s; left pending",
                                    entry_id,
                                )
                                return
                            await self._settle_delivery_best_effort(entry_id)
                            await self._send_wait_notice(record)
                            process_outcome = "queued"
                            record_metric(
                                "curie.queue.process",
                                attributes={**metric_attributes, "outcome": "queued"},
                            )
                            return
                        except Exception as exc:
                            # Leave the entry pending: the lease-expiry reclaim pass
                            # picks it up one lease TTL after this handler released
                            # its lease, with XAUTOCLAIM still the 15 minute backstop
                            # behind that (#2433).
                            if hasattr(span, "set_status"):
                                span.set_status(StatusCode.ERROR)
                            span.add_event(
                                "queue.processing.failed",
                                {"outcome": "failure", "error.class": type(exc).__name__},
                            )
                            record_metric(
                                "curie.queue.process",
                                attributes={**metric_attributes, "outcome": "failure"},
                            )
                            record_metric(
                                "curie.queue.settle",
                                attributes={**metric_attributes, "outcome": "pending"},
                            )
                            logger.exception(
                                "processing failed for entry %s; left pending", entry_id
                            )
                            # Best-effort, and belt and braces: the kernel method
                            # already swallows its own failures, but an exception
                            # escaping THIS branch is the #673 shape exactly, and a
                            # notice may never change the settlement outcome of a
                            # delivery. The return below stays unconditional.
                            try:
                                # This branch can run AFTER lease loss and sits ahead
                                # of the pre-ACK guard below, so terminality alone is
                                # not permission to edit. A replacement that holds the
                                # fence now owns this thread and will speak for it;
                                # talking over it is worse than saying nothing. On the
                                # leaseless sentinel this never raises, so a base-only
                                # consumer still notifies.
                                lease.raise_if_lost()
                                wait_record = await self._waits.get(qevent.event_id)
                                if wait_record is None:
                                    await self._kernel.notify_turn_not_started(qevent, lease=lease)
                            except LeaseLostError:
                                logger.warning(
                                    "skipping the not-started notice for entry %s: this "
                                    "owner lost the delivery lease, and the current owner "
                                    "speaks for the thread",
                                    entry_id,
                                )
                            except Exception:
                                logger.warning(
                                    "not-started notice failed for entry %s",
                                    entry_id,
                                    exc_info=True,
                                )
                            finally:
                                self._kernel.forget_delivery(qevent.event_id)
                            return
                        try:
                            # A stale owner may not ACK. Checked immediately before
                            # the ack, because the fence can move at any point during
                            # a long turn and the ack is the irreversible one: it
                            # takes the entry off the group, out from under the
                            # replacement that now owns it.
                            lease.raise_if_lost()
                        except LeaseLostError:
                            logger.warning(
                                "refusing to ack entry %s: this owner lost the delivery "
                                "lease mid-turn; leaving it pending for the current owner",
                                entry_id,
                            )
                            record_metric(
                                "curie.queue.process",
                                attributes={**metric_attributes, "outcome": "failure"},
                            )
                            record_metric(
                                "curie.queue.settle",
                                attributes={**metric_attributes, "outcome": "pending"},
                            )
                            return
                        if wait_generation is not None:
                            if not await self._waits.mark_terminal(
                                qevent.event_id, wait_generation
                            ):
                                return
                        await self._ack(entry_id)
                        # Terminal acknowledgement: remove the delivery state as well
                        # as the lease (the base's release drops only the lease). The
                        # state's one-day retention is the backstop for a crash
                        # between the ack and here, not the normal way it goes away --
                        # without this a dead-lettered-and-redelivered event id
                        # accumulates state keys until that TTL. Best-effort: the ack
                        # above already happened.
                        await self._settle_delivery_best_effort(entry_id)
                        process_outcome = "success"
                        span.add_event("queue.message.acked", {"outcome": "ack"})
                        record_metric(
                            "curie.queue.process",
                            attributes={**metric_attributes, "outcome": "success"},
                        )
                        record_metric(
                            "curie.queue.settle",
                            attributes={**metric_attributes, "outcome": "ack"},
                        )
                        return
        finally:
            record_metric(
                "curie.queue.process.duration",
                max(0.0, time.monotonic() - started),
                attributes={**metric_attributes, "outcome": process_outcome},
            )
            self._inflight_ids.discard(entry_id)
            self._sem.release()

    async def _interrupt_on_lease_lost(self, entry_id: str, fields: dict[str, str]) -> None:
        """Stop the live runner for a delivery whose fence has moved (ADR-0131).

        A capacity wake may have started no turn, or a later message may now
        own the thread. Its recorded epoch is the only runner turn this callback
        may stop.

        Every other delivery stops only what this lease acquisition opened or
        steered into, at the sandbox it recorded (ADR 0270 decision 3). One
        that opened or steered nothing (it lost its lease waiting on the order
        lock, the authority answer or a liveness probe) stops nothing, so it
        never ends another delivery's turn, another person's included.

        Every failure is logged and swallowed. Failing to interrupt must not mask
        the lease loss itself, which ``lease.lost`` has already recorded and which
        the pre-ack fence enforces on its own; and the replacement's preflight is
        the second, independent guard against a turn that keeps running here.
        """
        if APPROVAL_REMINDER_FIELD in fields:
            return
        try:
            # Read before any await: the loss task drops ``_notice_lease``.
            lease = self._held_leases.get(entry_id) or self._notice_lease.get(entry_id)
            if WAIT_GENERATION_FIELD in fields:
                qevent = from_stream_fields(fields)
                generation = int(fields[WAIT_GENERATION_FIELD])
                record = await self._waits.get(qevent.event_id)
                if record is None or record.generation != generation or record.grant_epoch is None:
                    return
                await self._kernel.resolve_capacity_grant(qevent, record.grant_epoch)
                return
            if lease is None:
                return
            await self._kernel.stop_owned_execution(lease.owner, "delivery lease lost")
        except Exception:
            logger.exception(
                "could not interrupt the runner for entry %s after its delivery "
                "lease was lost; the fence still refuses every terminal write",
                entry_id,
            )

    async def _notice_delivery_exhausted(self, entry_id: str, fields: dict[str, str]) -> None:
        """Tell the person when a turn is dead-lettered at its delivery cap (#5985).

        Silent where another path owns the person's answer: an approval
        reminder; a capacity-parked turn, whose wait reconcile sends its own
        terminal notice; and an approval resume, which may be a factory turn
        this replica cannot recognise, or a duplicate of a resume still running.
        """
        if APPROVAL_REMINDER_FIELD in fields or WAIT_GENERATION_FIELD in fields:
            return
        try:
            qevent = from_stream_fields(fields)
            if self._kernel._is_approval_resume(qevent.event_id):
                return
            if await self._waits.get(qevent.event_id) is not None:
                return
            await self._kernel.notify_delivery_exhausted(qevent)
        except Exception:
            logger.exception(
                "could not post the delivery-exhausted notice for entry %s",
                entry_id,
            )

    async def _notice_vanished_entry(self, entry_id: str, fields: dict[str, str]) -> None:
        """Post the not-started edit when the broker entry itself is gone."""
        if APPROVAL_REMINDER_FIELD in fields:
            return
        try:
            qevent = from_stream_fields(fields)
            lease = self._held_leases.get(entry_id) or self._notice_lease.get(entry_id)
            await self._kernel.notify_broker_entry_vanished(qevent, lease=lease)
        except Exception:
            logger.exception(
                "could not post the vanished-entry notice for entry %s",
                entry_id,
            )

    @staticmethod
    def _message_age_seconds(received_at: str) -> float:
        try:
            received = datetime.fromisoformat(received_at)
        except ValueError:
            return 0.0
        if received.tzinfo is None:
            received = received.replace(tzinfo=UTC)
        return max(0.0, (datetime.now(UTC) - received.astimezone(UTC)).total_seconds())

    async def _observe_queue_state(self) -> None:
        """Publish bounded queue gauges; observation failure never gates delivery."""

        try:
            pending_raw = await self._valkey.xpending(
                self._config.stream, self._config.consumer_group
            )
            pending = float(pending_raw.get("pending", 0))
            depth = float(await self._valkey.xlen(self._config.stream))
            lag = 0.0
            for group in await self._valkey.xinfo_groups(self._config.stream):
                name = group.get("name")
                if isinstance(name, bytes):
                    name = name.decode()
                if name == self._config.consumer_group:
                    lag = float(group.get("lag") or 0)
                    break
        except Exception as exc:  # noqa: BLE001 - existing broad catch retained
            logger.warning("queue telemetry observation failed (%s)", type(exc).__name__)
            return

        attributes = {
            "service.name": "curie-worker",
            "source": "worker",
            "outcome": "pending",
        }
        record_metric("curie.queue.pending", pending, attributes=attributes)
        record_metric("curie.queue.lag", lag, attributes=attributes)
        record_metric("curie.queue.depth", depth, attributes=attributes)

    async def _pending_delivery_count(self, entry_id: str) -> int:
        """This entry's CURRENT delivery count, read from the PEL.

        The unparseable path reaches here from the read loop OR from a reclaim:
        an entry can be delivered, have its worker crash before it ever parses,
        and be reclaimed -- so its count is 2+ by the time it is dead-lettered.
        Hardcoding 1 would fabricate the graveyard's ``dl_delivery_count``
        precisely during crash recovery, when the evidence matters most. Read
        from the PEL, never a process-local counter, for the same durability
        reason the cap does. Falls back to 1 only if the row has vanished (it was
        delivered to us at least once), which is the honest floor rather than a
        guess.
        """
        rows = await self._redis.xpending_range(
            self._config.stream,
            self._config.consumer_group,
            min=entry_id,
            max=entry_id,
            count=1,
        )
        return int(rows[0]["times_delivered"]) if rows else 1

    # -- maintenance loop -----------------------------------------------------

    async def _capacity_wake_loop(self) -> None:
        while not self._should_stop():
            try:
                if not await self._claims_paused():
                    await self._waits.wake_due()
                    await self._waits.reconcile_lost_wakes()
                await self._waits.prune()
            except Exception:
                logger.exception("capacity wait tick failed")
            await self._sleep_or_stop(min(5.0, self._config.reclaim_interval_s))

    async def _capacity_notice_loop(self) -> None:
        while not self._should_stop():
            try:
                await self._repair_wait_notices()
                await self._repair_expiry_notices()
            except Exception:
                logger.exception("capacity wait notice tick failed")
            await self._sleep_or_stop(min(5.0, self._config.reclaim_interval_s))

    async def _maintenance_loop(self) -> None:
        while not self._should_stop():
            # Each step runs in its own try (#5630): the steps are independent,
            # so a Kubernetes outage that fails the orphan reap must not stall
            # owed completion recovery or the thread-reset drain behind it.
            #
            # A reclaim is a NEW claim: it moves a peer's pending entry into
            # this consumer and dispatches it. During an upgrade drain
            # (#2010) that is exactly the theft the gate exists to stop --
            # a replacement pod coming up mid-roll would otherwise take the
            # delivery a still-draining replica is settling, see the
            # side-effect marker, and escalate work that was about to
            # complete. The rest of the tick is unaffected: reaping orphans
            # and sweeping owed completions create no claims and stay
            # useful while a drain is in progress.
            await self._maintenance_step("reclaim", self._reclaim_unless_paused)
            await self._maintenance_step("reap_orphans", self._kernel.reap_orphans)
            await self._maintenance_step(
                "sweep_pending_completions", self._kernel.sweep_pending_completions
            )
            await self._maintenance_step("progress_sweep", self._sweep_pending_progress)
            await self._maintenance_step(
                "progress_inbox_drain", self._drain_pending_progress_inboxes
            )
            await self._maintenance_step(
                "thread_reset_drain", self._drain_thread_reset_requests
            )
            # Queue inventory is operational sampling, not message settlement.
            # Keep its three Valkey reads on the bounded maintenance cadence so
            # a slow telemetry read cannot retain a per-message concurrency slot
            # after the message is already acked (or deliberately left pending).
            # It still runs when an unrelated maintenance action fails; the
            # observer contains and logs its own failures.
            await self._observe_queue_state()
            await self._observe_completion_outbox()
            await self._observe_capacity_waits()
            await self._sleep_or_stop(self._config.reclaim_interval_s)

    async def _reclaim_unless_paused(self) -> None:
        if not await self._claims_paused():
            await self._reclaim_once()

    async def _maintenance_step(self, name: str, step: Callable[[], Awaitable[object]]) -> None:
        """Run one maintenance step, logging its failure without skipping the rest.

        Inside the boot window a failure caused by a dependency that is not
        ready yet, such as the object-store bucket a post-install Job creates
        after the worker starts, is expected (#3079) and logs a one-line
        warning; any other failure, or any failure after the window, logs the
        traceback.
        """
        try:
            await step()
        except Exception as exc:
            if self._boot_grace.excuses(exc):
                logger.warning(
                    "maintenance step %s deferred: a dependency is not ready yet "
                    "(expected during startup) cause=%s: %s",
                    name,
                    type(exc).__name__,
                    " ".join(str(exc).split()),
                    extra={"maintenance_step": name},
                )
            else:
                logger.exception("maintenance tick failed", extra={"maintenance_step": name})

    async def _sweep_pending_progress(self) -> None:
        """Sweep the progress outbox (ADR 0130) with no deliverer.

        Nothing delivers progress yet, so the pass only quarantines, drops and
        dead-letters (worker README, "Deliberate progress"). Like the
        completion sweep it creates no claim, so it also runs during an upgrade
        drain. Its failure is logged here rather than raised, so a progress
        store fault cannot starve the thread-reset drain behind it.
        """
        try:
            await sweep_pending_progress(ProgressStore(self._valkey, self._config))
        except Exception:
            logger.exception("progress outbox sweep failed")

    async def _drain_pending_progress_inboxes(self) -> None:
        """Recover accepted ADR-0130 commands left by a stopped live pump."""

        try:
            await sweep_pending_progress_inboxes(ProgressStore(self._valkey, self._config))
        except Exception:
            logger.exception("progress inbox drain failed")

    async def _observe_capacity_waits(self) -> None:
        try:
            counts = await self._waits.snapshot()
            for state, count in counts.items():
                record_metric(
                    "curie.capacity.wait",
                    count,
                    attributes={
                        "service.name": "curie-worker",
                        "source": "worker",
                        "state": state,
                    },
                )
        except Exception:
            logger.warning("capacity wait observation failed", exc_info=True)

    async def _observe_completion_outbox(self) -> None:
        """Publish completion-outbox gauges; observation never settles records."""

        markers = Markers(self._valkey, self._config)
        await observe_completion_outbox(markers, self._valkey, self._config)

    @staticmethod
    def _record_thread_reset_outcome(outcome: str) -> None:
        """Count one drained thread reset by outcome (#3699): ``released``,
        ``no-route`` (the key matched no route, so nothing was freed) or
        ``failed`` (the release raised). An operator alerts on ``no-route``."""

        record_metric(
            "curie.sandbox.lifecycle",
            attributes={
                "service.name": "curie-worker",
                "operation": "thread-reset",
                "outcome": outcome,
            },
        )

    async def _drain_thread_reset_requests(self) -> None:
        """Force-release any thread whose sandbox an operator requested reset
        for (#713). ``THREAD_RESET_SET`` mirrors
        ``apps/api/src/curie_api/threadreset.py``'s constant verbatim (same
        cross-service-constant pattern the kill switch already uses, since
        the API and worker are separate deployables that do not import each
        other's package).

        ``SPOP`` (not ``SMEMBERS``) so a request is CLAIMED and removed from
        the request set atomically -- a concurrent tick (this worker's own next
        iteration, or a second replica) can never double-process it or run
        ``release_thread`` for the same key twice.

        But the claim must not itself be the "reset done" signal (#812, was #806
        incomplete): the API's ``is_pending`` -- which the CLI's ``reset-thread``
        poll gates its "sandbox released" report on -- must stay True until the
        release ACTUALLY lands, not flip the instant the request is SPOPped
        (before, and independent of whether, ``release_thread`` succeeds; #777
        widened that release to several seconds). So a claimed request is moved
        into ``THREAD_RESET_INFLIGHT_SET`` (which ``is_pending`` also reads) for
        the duration of the release, and cleared from it only on SUCCESS.

        The claim and that in-progress mark are ONE server-side step
        (``_THREAD_RESET_CLAIM_LUA``, #855), not an ``SPOP`` followed by a
        separate ``SADD`` -- see that constant's comment for why the two-round-trip
        version would reopen #812's failure at RTT scale.

        A release that lands records its outcome (``released`` when a route
        existed, ``no-route`` when the key matched none) under
        ``THREAD_RESET_RESULT_PREFIX`` before the in-progress marker is cleared,
        warns when nothing was released, and counts the outcome on
        ``curie.sandbox.lifecycle`` (#3699). The API reads the record back so the
        caller learns that a wrong key freed nothing.

        A release that raises or times out is logged and LEFT in the in-progress
        set: ``is_pending`` therefore stays True and the CLI reports the reset as
        unconfirmed rather than a false success (scenario B). It is deliberately
        NOT re-added to the request set -- re-claiming a permanently-failing
        release every tick would hot-loop the drain -- so, as before, a release
        that fails needs a fresh operator request to retry (acceptable for a
        manual action, unlike the queue's bounded-retry delivery guarantee). One
        failed release does not block the rest of the batch.

        The loop is also bounded by ``_THREAD_RESET_DRAIN_BUDGET_S`` (#743): a
        large operator-populated batch of wedged resets stops draining once
        the budget is spent, rather than serially paying every request's
        release bound inline in this tick. Members not yet popped simply stay
        in ``THREAD_RESET_SET`` and are drained on a later tick -- safe
        because the atomic claim never removes a member from the request set
        without this loop taking ownership of it, and marking it in-progress,
        in the same step."""
        start = time.monotonic()
        while True:
            # Claim the request AND mark it in-progress in one atomic step, so
            # `is_pending` (the union of the request and in-progress sets) stays
            # True across the whole claim rather than briefly reading False in
            # the gap between two round trips (#812, #855).
            raw = await self._valkey.eval(
                _THREAD_RESET_CLAIM_LUA,
                2,
                THREAD_RESET_SET,
                THREAD_RESET_INFLIGHT_SET,
            )
            if raw is None:
                return
            # The script returns the SPOP reply verbatim, and SPOP with no count
            # always returns a single bare member, never the set-of-members shape
            # its overload allows with an explicit count -- narrow away that
            # shape for the type checker rather than the client's imprecise
            # overload.
            assert isinstance(raw, (str, bytes)), f"unexpected claim shape: {raw!r}"
            thread_key = raw.decode("utf-8") if isinstance(raw, bytes) else raw
            try:
                released = await self._kernel.release_thread(thread_key)
            except Exception:
                # Release failed/timed out: leave the key in the in-progress set
                # so `is_pending` stays True and the CLI does not report a false
                # "released" (#812). Not re-queued -- a fresh request re-drives it.
                # No result is recorded: the caller must see an unconfirmed reset,
                # not a recorded outcome.
                logger.exception("thread reset failed for %s", thread_key)
                self._record_thread_reset_outcome("failed")
            else:
                # Record the outcome BEFORE clearing the in-progress marker, so a
                # poll that reads "not pending" always finds it (#3699). `released`
                # is True iff a route existed for the key.
                await self._valkey.set(
                    f"{THREAD_RESET_RESULT_PREFIX}{thread_key}",
                    THREAD_RESET_RELEASED if released else THREAD_RESET_NO_ROUTE,
                    ex=_THREAD_RESET_RESULT_TTL_S,
                )
                # Release landed: clear the in-progress marker so `is_pending`
                # flips to done -- only now, after the teardown actually
                # completed.
                await self._valkey.srem(THREAD_RESET_INFLIGHT_SET, thread_key)
                if released:
                    logger.info("thread reset: released sandbox for %s", thread_key)
                else:
                    # A key that matches no route frees nothing. A hand-built key
                    # that left out a named bot's identity segment lands here, and
                    # the sandbox it meant to free stays claimed.
                    logger.warning(
                        "thread reset: no route matched %s; nothing was released",
                        thread_key,
                    )
                self._record_thread_reset_outcome(
                    THREAD_RESET_RELEASED if released else THREAD_RESET_NO_ROUTE
                )
            if time.monotonic() - start >= _THREAD_RESET_DRAIN_BUDGET_S:
                logger.warning(
                    "thread reset drain: per-tick budget (%.0fs) spent; "
                    "deferring any remaining requests to the next maintenance tick",
                    _THREAD_RESET_DRAIN_BUDGET_S,
                )
                return
