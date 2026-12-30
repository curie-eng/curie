"""Release a CI round whose fix turn was dead-lettered (#6545).

``factory_ci.gate`` reads no checks while a round has its fix turn. The worker
moves a turn that used up its deliveries to the graveyard (ADR 0039), and that
row is the only evidence used here that the turn can no longer run. Elapsed time
never is: a slow, queued or running turn has no such row.

The round's enqueue marker holds the stream entry id of its turn. One script
compares it with the id the row names, checks that the entry has left the
consumer group, counts the loss and clears the round. A repeated row, a second
API replica or a crash between two passes therefore releases a turn once, and a
row for an earlier turn never releases the one queued after it. The turn keeps
its event id when it is queued again, so the worker's own markers apply to it as
to any redelivery (ADR 0013), and it still opens no turn while its conversation
has a live one (ADR 0079).

The graveyard is bounded and can lose rows. A loss that is never seen here ends
at the execution deadline.
"""

from __future__ import annotations

import json
import logging

import redis.asyncio as redis
from aci_protocol import STREAM_PAYLOAD_FIELD
from channel_protocol.work_item_events import WorkItemEventId, parse_work_item_event_id

from . import factory_ci
from .graveyardwatcher import text

logger = logging.getLogger(__name__)

# ``broker-entry-vanished`` is not a loss: the owner that wrote it may still run.
_LOST_REASONS = frozenset({"max-delivery-exceeded", "unparseable"})
_PAGE = 200
_PAGES_PER_PASS = 5

# The worker writes the graveyard row before it acks the entry, so a row can exist
# while the entry is still pending. Only a settled entry can never run again.
_RELEASE_LOST_TURN = """
if redis.call('GET', KEYS[2]) ~= ARGV[1] then return 0 end
local pending = redis.pcall('XPENDING', KEYS[4], ARGV[2], ARGV[1], ARGV[1], 1)
if pending.err then
  -- Without the group no worker can hold the entry.
  if not string.find(pending.err, 'NOGROUP', 1, true) then return pending end
elseif #pending > 0 then
  return -1
end
local ttl = redis.call('PTTL', KEYS[2])
local lost = redis.call('INCR', KEYS[3])
if ttl > 0 then redis.call('PEXPIRE', KEYS[3], ttl) end
redis.call('DEL', KEYS[1])
if lost < tonumber(ARGV[3]) then
  redis.call('DEL', KEYS[2])
else
  -- Keeps a reconciler that resumes late from queueing one turn too many.
  redis.call('SET', KEYS[2], ARGV[4], 'KEEPTTL')
end
return 1
"""


def _lost_ci_turn(fields: dict[str, str]) -> tuple[WorkItemEventId, str] | None:
    """The CI fix turn and stream entry a graveyard row names, or None for any other row."""

    entry_id = fields.get("dl_original_id")
    if fields.get("dl_reason") not in _LOST_REASONS or not entry_id:
        return None
    try:
        payload = json.loads(fields.get(STREAM_PAYLOAD_FIELD, ""))
    except (ValueError, RecursionError):
        return None
    event_id = payload.get("event_id") if isinstance(payload, dict) else None
    parsed = parse_work_item_event_id(event_id) if isinstance(event_id, str) else None
    return (parsed, entry_id) if parsed is not None and parsed.kind == "ci" else None


class LostCiTurns:
    """Reads the graveyard from its start once, then only what was added since."""

    def __init__(
        self, valkey: redis.Redis, *, stream: str, group: str, dead_letter_stream: str
    ) -> None:
        self._valkey = valkey
        self._stream = stream
        self._group = group
        self._dead_letter_stream = dead_letter_stream
        self._cursor = "0-0"
        # Turns whose row was read before the worker acked their entry.
        self._unsettled: list[tuple[WorkItemEventId, str]] = []

    async def release(self) -> None:
        """Release each round whose fix turn the graveyard proves lost."""

        # A script that raises leaves the list and the cursor as they were.
        for turn in list(self._unsettled):
            if await self._release_turn(*turn):
                self._unsettled.remove(turn)
        for _ in range(_PAGES_PER_PASS):
            rows = await self._valkey.xrange(
                self._dead_letter_stream, min=f"({self._cursor}", count=_PAGE
            )
            for row_id, raw in rows or []:
                fields = {text(key): text(value) for key, value in (raw or {}).items()}
                lost = _lost_ci_turn(fields)
                if lost is not None and not await self._release_turn(*lost):
                    self._unsettled.append(lost)
                self._cursor = text(row_id)
            if len(rows or []) < _PAGE:
                return

    async def _release_turn(self, turn: WorkItemEventId, entry_id: str) -> bool:
        """Release the round if ``entry_id`` holds it; False while the entry is pending."""

        assert turn.number is not None
        released = await self._valkey.eval(
            _RELEASE_LOST_TURN,
            4,
            factory_ci.ci_key(turn.request_id, turn.number),
            factory_ci.enqueue_marker(turn.request_id, turn.number),
            factory_ci.lost_turns_key(turn.request_id, turn.number),
            self._stream,
            entry_id,
            self._group,
            factory_ci.CI_FIX_TURNS_PER_ROUND,
            factory_ci.ROUND_SPENT,
        )
        if released == 1:
            logger.warning(
                "CI fix turn of round %s for work item request %s was dead-lettered; "
                "reading the checks again",
                turn.number,
                turn.request_id,
            )
        return bool(released != -1)
