"""Durable Valkey-backed retry queue for inbound Slack deliveries during admission outages."""

from __future__ import annotations

import json
import logging
import math
import threading
import time
import uuid
import weakref
from collections.abc import Callable, Mapping
from dataclasses import asdict, dataclass, replace
from typing import TYPE_CHECKING, Any, Literal, TypedDict

import redis

from .config import DispatcherConfig

if TYPE_CHECKING:
    from redis import Redis

RetryMode = Literal["selected", "event", "action"]
RetryOutcome = Literal["delivered", "refused", "busy", "unavailable"]

_LEASE_SECONDS = 30.0
_CLAIM_BATCH_SIZE = 4
_MAX_BATCHES_PER_PASS = 16
_MAX_EXPONENT = 10
_TTL_MARGIN_SECONDS = 300
_IDLE_POLL_SECONDS = 5.0

_ENQUEUE_LUA = """
local item_key = KEYS[1]
local due_key = KEYS[2]
local lease_key = KEYS[3]
local payload = ARGV[1]
local ttl_s = tonumber(ARGV[2])
local next_at = tonumber(ARGV[3])
local member = ARGV[4]
if redis.call("EXISTS", item_key) == 1 then
    return 0
end
redis.call("DEL", lease_key)
redis.call("SET", item_key, payload, "EX", ttl_s)
redis.call("ZADD", due_key, next_at, member)
return 1
"""

_CLAIM_DUE_LUA = """
local due_key = KEYS[1]
local item_prefix = ARGV[1]
local lease_prefix = ARGV[2]
local now = tonumber(ARGV[3])
local lease_until = tonumber(ARGV[4])
local limit = tonumber(ARGV[5])
local lease_token = ARGV[6]
local lease_ttl_s = tonumber(ARGV[7])
local members = redis.call("ZRANGEBYSCORE", due_key, "-inf", now, "LIMIT", 0, limit)
local result = {}
for _, member in ipairs(members) do
    local item_key = item_prefix .. member
    local lease_key = lease_prefix .. member
    local raw = redis.call("GET", item_key)
    if raw then
        redis.call("ZADD", due_key, lease_until, member)
        local ttl = redis.call("TTL", item_key)
        if ttl > 0 then
            redis.call("SET", lease_key, lease_token, "EX", ttl)
        else
            redis.call("SET", lease_key, lease_token, "EX", lease_ttl_s)
        end
        result[#result + 1] = member
        result[#result + 1] = raw
    else
        redis.call("ZREM", due_key, member)
        redis.call("DEL", lease_key)
    end
end
return result
"""

_EXTEND_LEASE_LUA = """
local item_key = KEYS[1]
local due_key = KEYS[2]
local lease_key = KEYS[3]
local lease_token = ARGV[1]
local lease_until = tonumber(ARGV[2])
local member = ARGV[3]
if redis.call("GET", lease_key) ~= lease_token then
    return 0
end
if redis.call("EXISTS", item_key) == 0 then
    return 0
end
redis.call("ZADD", due_key, lease_until, member)
return 1
"""

_RESCHEDULE_LUA = """
local item_key = KEYS[1]
local due_key = KEYS[2]
local lease_key = KEYS[3]
local payload = ARGV[1]
local next_at = tonumber(ARGV[2])
local member = ARGV[3]
local ttl_s = tonumber(ARGV[4])
local lease_token = ARGV[5]
if redis.call("GET", lease_key) ~= lease_token then
    return 0
end
if redis.call("EXISTS", item_key) == 0 then
    return 0
end
if redis.call("TTL", item_key) > 0 then
    redis.call("SET", item_key, payload, "KEEPTTL")
else
    redis.call("SET", item_key, payload, "EX", ttl_s)
end
redis.call("ZADD", due_key, next_at, member)
redis.call("DEL", lease_key)
return 1
"""

_COMPLETE_LUA = """
local item_key = KEYS[1]
local due_key = KEYS[2]
local lease_key = KEYS[3]
local member = ARGV[1]
local lease_token = ARGV[2]
if lease_token ~= "" and redis.call("GET", lease_key) ~= lease_token then
    return 0
end
redis.call("ZREM", due_key, member)
redis.call("DEL", item_key)
redis.call("DEL", lease_key)
return 1
"""


def _decode_str(value: Any) -> str:
    if isinstance(value, bytes):
        return value.decode("utf-8")
    return str(value)


class SlackBotIdentity(TypedDict, total=False):
    bot_user_id: str
    api_app_id: str
    slack_identity: str


def slack_bot_identity(
    *,
    body: Mapping[str, Any],
    bot_user_id: object = None,
    slack_identity: str | None = None,
) -> SlackBotIdentity:
    """Extract non-body Slack bot identity fields for safe operational logging."""
    extra: SlackBotIdentity = {}
    resolved_bot_user: str | None = (
        bot_user_id if isinstance(bot_user_id, str) and bot_user_id else None
    )
    if resolved_bot_user is None:
        authorizations = body.get("authorizations")
        if isinstance(authorizations, list) and authorizations:
            first = authorizations[0]
            if isinstance(first, Mapping):
                candidate = first.get("user_id")
                if isinstance(candidate, str) and candidate:
                    resolved_bot_user = candidate
    if resolved_bot_user is not None:
        extra["bot_user_id"] = resolved_bot_user
    api_app_id = body.get("api_app_id")
    if isinstance(api_app_id, str) and api_app_id:
        extra["api_app_id"] = api_app_id
    if slack_identity:
        extra["slack_identity"] = slack_identity
    return extra


@dataclass(frozen=True)
class PendingRetryRecord:
    """JSON-serializable retry state persisted in Valkey without secrets."""

    mode: RetryMode
    slack_identity: str
    lane: str
    delivery_id: str
    event_id: str
    channel: str
    bot_user_id: str | None
    api_app_id: str | None
    bot_id: str | None
    authorized_team_id: str | None
    body: dict[str, Any]
    event: dict[str, Any] | None
    placeholder: str | None
    placeholder_attempted: bool
    may_have_queued: bool
    resolved_dm_text: str | None
    created_at: float
    expires_at: float
    attempts: int = 0

    def to_json(self) -> str:
        return json.dumps(asdict(self), separators=(",", ":"), ensure_ascii=False)

    @classmethod
    def from_json(cls, raw: str | bytes) -> PendingRetryRecord:
        data = json.loads(_decode_str(raw))
        return cls(
            mode=data["mode"],
            slack_identity=data["slack_identity"],
            lane=data["lane"],
            delivery_id=data["delivery_id"],
            event_id=data["event_id"],
            channel=data["channel"],
            bot_user_id=data.get("bot_user_id"),
            api_app_id=data.get("api_app_id"),
            bot_id=data.get("bot_id"),
            authorized_team_id=data.get("authorized_team_id"),
            body=data["body"],
            event=data.get("event"),
            placeholder=data.get("placeholder"),
            placeholder_attempted=bool(data.get("placeholder_attempted", False)),
            may_have_queued=bool(data.get("may_have_queued", True)),
            resolved_dm_text=data.get("resolved_dm_text"),
            created_at=float(data["created_at"]),
            expires_at=float(data["expires_at"]),
            attempts=int(data.get("attempts", 0)),
        )


@dataclass(frozen=True)
class ClaimedRetryRecord:
    """A leased retry record paired with its per-claim fencing token."""

    record: PendingRetryRecord
    lease_token: str
    lease_until: float


class DeliveryRetryStore:
    """Valkey persistence for inbound Slack deliveries waiting on admission recovery."""

    def __init__(self, redis_client: Redis, *, prefix: str) -> None:
        self._redis = redis_client
        self._prefix = prefix

    @property
    def prefix(self) -> str:
        return self._prefix

    def due_key(self, slack_identity: str) -> str:
        return f"{self._prefix}due:{slack_identity}"

    def item_prefix(self) -> str:
        return f"{self._prefix}item:"

    def item_key(self, delivery_id: str) -> str:
        return f"{self.item_prefix()}{delivery_id}"

    def lease_prefix(self) -> str:
        return f"{self._prefix}lease:"

    def lease_key(self, delivery_id: str) -> str:
        return f"{self.lease_prefix()}{delivery_id}"

    def is_queued(self, slack_identity: str, delivery_id: str) -> bool:
        return (
            self._redis.exists(self.item_key(delivery_id)) == 1
            and self._redis.zscore(self.due_key(slack_identity), delivery_id) is not None
        )

    def enqueue(
        self,
        record: PendingRetryRecord,
        *,
        next_attempt_at: float,
        ttl_s: int,
    ) -> bool:
        acquired = self._redis.eval(
            _ENQUEUE_LUA,
            3,
            self.item_key(record.delivery_id),
            self.due_key(record.slack_identity),
            self.lease_key(record.delivery_id),
            record.to_json(),
            str(max(1, ttl_s)),
            repr(next_attempt_at),
            record.delivery_id,
        )
        return int(acquired) == 1

    def claim_due(
        self,
        slack_identity: str,
        *,
        now: float,
        lease_until: float,
        limit: int = _CLAIM_BATCH_SIZE,
    ) -> list[ClaimedRetryRecord]:
        lease_token = uuid.uuid4().hex
        lease_ttl_s = max(60, math.ceil(max(1.0, lease_until - now)) + _TTL_MARGIN_SECONDS)
        raw_pairs = self._redis.eval(
            _CLAIM_DUE_LUA,
            1,
            self.due_key(slack_identity),
            self.item_prefix(),
            self.lease_prefix(),
            repr(now),
            repr(lease_until),
            str(limit),
            lease_token,
            str(lease_ttl_s),
        )
        if not isinstance(raw_pairs, list):
            return []
        claimed: list[ClaimedRetryRecord] = []
        for idx in range(0, len(raw_pairs), 2):
            raw_json = raw_pairs[idx + 1]
            try:
                record = PendingRetryRecord.from_json(raw_json)
            except (KeyError, TypeError, ValueError):
                member = _decode_str(raw_pairs[idx])
                self.complete(slack_identity, member, lease_token=lease_token)
                continue
            claimed.append(
                ClaimedRetryRecord(
                    record=record,
                    lease_token=lease_token,
                    lease_until=lease_until,
                )
            )
        return claimed

    def extend_lease(
        self,
        slack_identity: str,
        delivery_id: str,
        *,
        lease_token: str,
        lease_until: float,
    ) -> bool:
        extended = self._redis.eval(
            _EXTEND_LEASE_LUA,
            3,
            self.item_key(delivery_id),
            self.due_key(slack_identity),
            self.lease_key(delivery_id),
            lease_token,
            repr(lease_until),
            delivery_id,
        )
        return int(extended) == 1

    def reschedule(
        self,
        record: PendingRetryRecord,
        *,
        next_attempt_at: float,
        ttl_s: int,
        lease_token: str,
    ) -> bool:
        updated = self._redis.eval(
            _RESCHEDULE_LUA,
            3,
            self.item_key(record.delivery_id),
            self.due_key(record.slack_identity),
            self.lease_key(record.delivery_id),
            record.to_json(),
            repr(next_attempt_at),
            record.delivery_id,
            str(max(1, ttl_s)),
            lease_token,
        )
        return int(updated) == 1

    def complete(
        self, slack_identity: str, delivery_id: str, *, lease_token: str = ""
    ) -> bool:
        removed = self._redis.eval(
            _COMPLETE_LUA,
            3,
            self.item_key(delivery_id),
            self.due_key(slack_identity),
            self.lease_key(delivery_id),
            delivery_id,
            lease_token,
        )
        return int(removed) == 1

    def has_pending(self, slack_identities: tuple[str, ...]) -> bool:
        for identity in slack_identities:
            if self._redis.zcard(self.due_key(identity)) > 0:
                return True
        return False

    def next_due_at(self, slack_identities: tuple[str, ...]) -> float | None:
        earliest: float | None = None
        for identity in slack_identities:
            rows = self._redis.zrange(self.due_key(identity), 0, 0, withscores=True)
            if not rows:
                continue
            score = float(rows[0][1])
            if earliest is None or score < earliest:
                earliest = score
        return earliest


@dataclass(frozen=True)
class RetryAttemptResult:
    outcome: RetryOutcome
    may_have_queued: bool = False
    placeholder: str | None = None
    placeholder_attempted: bool = False


@dataclass(frozen=True)
class _RegisteredIdentity:
    retry_selected: Callable[[PendingRetryRecord], RetryAttemptResult] | None
    give_up_selected: Callable[[PendingRetryRecord], None] | None
    retry_legacy: Callable[[PendingRetryRecord], RetryAttemptResult]
    give_up_legacy: Callable[[PendingRetryRecord], None] | None = None


_active_workers_lock = threading.Lock()
_active_workers: weakref.WeakSet[DeliveryRetryWorker] = weakref.WeakSet()


def stop_delivery_retry_workers(*, prefix: str | None = None, timeout: float = 2.0) -> None:
    """Stop active delivery retry workers (optionally filtered by Valkey key prefix)."""
    with _active_workers_lock:
        workers = list(_active_workers)
    for worker in workers:
        if prefix is None or worker.prefix == prefix:
            worker.stop(timeout=timeout)


class DeliveryRetryWorker:
    """Schedules and executes persisted inbound delivery retries against Valkey."""

    def __init__(
        self,
        *,
        redis_client: Redis,
        config: DispatcherConfig,
        logger: logging.Logger | None = None,
        clock: Callable[[], float] = time.time,
        auto_start_on_enqueue: bool = True,
    ) -> None:
        self._store = DeliveryRetryStore(redis_client, prefix=config.delivery_retry_prefix)
        self._config = config
        self._log = logger or logging.getLogger(__name__)
        self._clock = clock
        self._auto_start_on_enqueue = auto_start_on_enqueue
        self._identities_lock = threading.Lock()
        self._identities: dict[str, _RegisteredIdentity] = {}
        self._stop = threading.Event()
        self._wake = threading.Event()
        self._idle_cv = threading.Condition()
        self._processing = False
        self._thread_lock = threading.Lock()
        self._thread: threading.Thread | None = None
        self._current_lease = threading.local()
        with _active_workers_lock:
            _active_workers.add(self)

    def current_lease_token(self, delivery_id: str) -> str | None:
        entry = getattr(self._current_lease, "entry", None)
        if isinstance(entry, tuple) and len(entry) == 2 and entry[0] == delivery_id:
            return str(entry[1])
        return None

    @property
    def prefix(self) -> str:
        return self._store.prefix

    @property
    def store(self) -> DeliveryRetryStore:
        return self._store

    def register_identity(
        self,
        slack_identity: str,
        *,
        retry_selected: Callable[[PendingRetryRecord], RetryAttemptResult] | None,
        give_up_selected: Callable[[PendingRetryRecord], None] | None,
        retry_legacy: Callable[[PendingRetryRecord], RetryAttemptResult],
        give_up_legacy: Callable[[PendingRetryRecord], None] | None = None,
    ) -> None:
        with self._identities_lock:
            self._identities[slack_identity] = _RegisteredIdentity(
                retry_selected=retry_selected,
                give_up_selected=give_up_selected,
                retry_legacy=retry_legacy,
                give_up_legacy=give_up_legacy,
            )

    def start(self) -> None:
        """Start the persistent retry background loop (used on process startup)."""
        with self._thread_lock:
            self._auto_start_on_enqueue = False
            self._wake.set()
            self._ensure_thread_locked()

    def _ensure_thread(self) -> None:
        with self._thread_lock:
            self._ensure_thread_locked()

    def _ensure_thread_locked(self) -> None:
        if self._stop.is_set():
            return
        if self._thread is not None and self._thread.is_alive():
            return
        thread = threading.Thread(
            target=self._loop,
            name="curie-slack-delivery-retry",
            daemon=True,
        )
        self._thread = thread
        thread.start()

    def stop(self, timeout: float = 2.0) -> None:
        self._stop.set()
        self._wake.set()
        with self._thread_lock:
            thread = self._thread
        if thread is not None and thread is not threading.current_thread() and thread.is_alive():
            thread.join(timeout=timeout)
        with self._idle_cv:
            self._idle_cv.notify_all()

    def is_queued(self, slack_identity: str, delivery_id: str) -> bool:
        try:
            return self._store.is_queued(slack_identity, delivery_id)
        except redis.RedisError as exc:
            self._log.warning("delivery retry queue check failed error=%s", type(exc).__name__)
            return False

    def enqueue(self, record: PendingRetryRecord) -> bool:
        now = record.created_at
        next_at = min(record.expires_at, now + self._delay_for(0))
        ttl_s = max(60, math.ceil(self._config.delivery_retry_window_s) + _TTL_MARGIN_SECONDS)
        acquired = self._store.enqueue(record, next_attempt_at=next_at, ttl_s=ttl_s)
        if acquired:
            with self._thread_lock:
                self._wake.set()
                if self._auto_start_on_enqueue and not self._stop.is_set():
                    self._ensure_thread_locked()
        return acquired

    def _delay_for(self, attempts: int) -> float:
        low = self._config.delivery_retry_initial_s
        high = max(low, self._config.delivery_retry_max_s)
        raw = float(low * (2 ** min(attempts, _MAX_EXPONENT)))
        return float(min(high, max(low, raw)))

    def _identity_names(self) -> tuple[str, ...]:
        with self._identities_lock:
            return tuple(self._identities)

    def _handler_for(self, slack_identity: str) -> _RegisteredIdentity | None:
        with self._identities_lock:
            return self._identities.get(slack_identity)

    def process_due(self) -> int:
        processed = 0
        identities = self._identity_names()
        if not identities:
            return 0
        lease_s = min(_LEASE_SECONDS, max(5.0, self._config.delivery_retry_window_s))
        for slack_identity in identities:
            if self._stop.is_set():
                break
            for _batch in range(_MAX_BATCHES_PER_PASS):
                if self._stop.is_set():
                    break
                now = self._clock()
                due = self._store.claim_due(
                    slack_identity,
                    now=now,
                    lease_until=now + lease_s,
                    limit=_CLAIM_BATCH_SIZE,
                )
                if not due:
                    break
                for idx, claimed in enumerate(due):
                    if self._stop.is_set():
                        break
                    if idx > 0:
                        renew_now = self._clock()
                        if not self._store.extend_lease(
                            claimed.record.slack_identity,
                            claimed.record.delivery_id,
                            lease_token=claimed.lease_token,
                            lease_until=renew_now + lease_s,
                        ):
                            continue
                    processed += 1
                    self._process_one(claimed)
                if len(due) < _CLAIM_BATCH_SIZE:
                    break
        return processed

    def _process_one(self, claimed: ClaimedRetryRecord) -> None:
        record = claimed.record
        handler = self._handler_for(record.slack_identity)
        if handler is None:
            return
        if self._clock() >= record.expires_at:
            if self._store.complete(
                record.slack_identity,
                record.delivery_id,
                lease_token=claimed.lease_token,
            ):
                self._give_up(record, handler)
            return

        try:
            if record.mode == "selected":
                if handler.retry_selected is None:
                    self._store.complete(
                        record.slack_identity,
                        record.delivery_id,
                        lease_token=claimed.lease_token,
                    )
                    return
                attempt_result = handler.retry_selected(record)
            else:
                self._current_lease.entry = (record.delivery_id, claimed.lease_token)
                try:
                    attempt_result = handler.retry_legacy(record)
                finally:
                    self._current_lease.entry = None
        except Exception as exc:  # noqa: BLE001 - failed attempt must reach reschedule or give-up
            self._log.warning(
                "delivery retry attempt failed for %r: channel=%r slack_identity=%r error=%s",
                record.delivery_id,
                record.channel,
                record.slack_identity,
                type(exc).__name__,
            )
            attempt_result = RetryAttemptResult(outcome="unavailable")

        may_have_queued = record.may_have_queued or attempt_result.may_have_queued
        updated = replace(
            record,
            attempts=record.attempts + 1,
            may_have_queued=may_have_queued,
            placeholder=(
                attempt_result.placeholder
                if attempt_result.placeholder is not None
                else record.placeholder
            ),
            placeholder_attempted=(
                record.placeholder_attempted or attempt_result.placeholder_attempted
            ),
        )
        if attempt_result.outcome in {"delivered", "refused", "busy"}:
            if not self._store.complete(
                record.slack_identity,
                record.delivery_id,
                lease_token=claimed.lease_token,
            ):
                self._log.warning(
                    "delivery retry lease lost for %r before completion: "
                    "channel=%r slack_identity=%r",
                    record.delivery_id,
                    record.channel,
                    record.slack_identity,
                )
            return

        now = self._clock()
        if now >= record.expires_at:
            if self._store.complete(
                record.slack_identity,
                record.delivery_id,
                lease_token=claimed.lease_token,
            ):
                self._give_up(updated, handler)
            return

        delay = self._delay_for(updated.attempts)
        next_at = min(record.expires_at, now + delay)
        ttl_s = max(60, math.ceil(self._config.delivery_retry_window_s) + _TTL_MARGIN_SECONDS)
        if not self._store.reschedule(
            updated,
            next_attempt_at=next_at,
            ttl_s=ttl_s,
            lease_token=claimed.lease_token,
        ):
            self._log.warning(
                "delivery retry lease lost for %r before reschedule: "
                "channel=%r slack_identity=%r",
                record.delivery_id,
                record.channel,
                record.slack_identity,
            )

    def _give_up(self, record: PendingRetryRecord, handler: _RegisteredIdentity) -> None:
        bot_id_parts = []
        if record.bot_user_id:
            bot_id_parts.append(f"bot_user_id={record.bot_user_id!r}")
        if record.api_app_id:
            bot_id_parts.append(f"api_app_id={record.api_app_id!r}")
        bot_id_parts.append(f"slack_identity={record.slack_identity!r}")
        bot_desc = " ".join(bot_id_parts)
        self._log.warning(
            "gave up retrying inbound slack delivery %r after admission outage: "
            "lane=%r channel=%r %s attempts=%d",
            record.delivery_id,
            record.lane,
            record.channel,
            bot_desc,
            record.attempts,
        )
        if record.mode == "selected":
            if handler.give_up_selected is not None:
                handler.give_up_selected(record)
        elif handler.give_up_legacy is not None:
            handler.give_up_legacy(record)

    def wait_until_empty(self, timeout: float = 5.0) -> bool:
        """Wait until all queued deliveries for registered identities have finished."""
        deadline = time.monotonic() + timeout
        with self._idle_cv:
            while not self._stop.is_set():
                identities = self._identity_names()
                try:
                    empty = not self._processing and not self._store.has_pending(identities)
                except redis.RedisError:
                    empty = False
                if empty:
                    return True
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    return False
                self._idle_cv.wait(timeout=min(remaining, 0.05))
        return False

    def _loop(self) -> None:
        while not self._stop.is_set():
            self._wake.clear()
            with self._idle_cv:
                self._processing = True
            next_due: float | None = None
            identities: tuple[str, ...] = ()
            try:
                self.process_due()
                identities = self._identity_names()
                next_due = self._store.next_due_at(identities)
            except redis.RedisError as exc:
                self._log.warning(
                    "delivery retry worker Valkey pass failed error=%s", type(exc).__name__
                )
                next_due = self._clock() + min(1.0, self._config.delivery_retry_initial_s)
            except Exception as exc:  # noqa: BLE001 - background worker must stay alive
                self._log.warning(
                    "delivery retry worker pass failed error=%s", type(exc).__name__
                )
                next_due = self._clock() + min(1.0, self._config.delivery_retry_initial_s)
            finally:
                with self._idle_cv:
                    self._processing = False
                    self._idle_cv.notify_all()

            if self._stop.is_set():
                break
            if self._auto_start_on_enqueue and next_due is None:
                with self._thread_lock:
                    if not self._wake.is_set() and not self._store.has_pending(identities):
                        self._thread = None
                        return
                continue
            now = self._clock()
            if next_due is None:
                wait_s = _IDLE_POLL_SECONDS
            else:
                wait_s = max(0.005, min(_IDLE_POLL_SECONDS, next_due - now))
            if self._wake.wait(timeout=wait_s):
                continue
            if self._stop.is_set():
                break
        with self._thread_lock:
            self._thread = None
