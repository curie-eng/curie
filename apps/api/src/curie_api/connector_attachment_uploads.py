"""Resolve attachment upload digests against the current worker-owned turn."""

from __future__ import annotations

import json
from uuid import UUID

from curie_connector_auth import ProofRefused
from curie_internal.keyspace import done_key, sandbox_route_key, watched_turns_key
from fastapi import HTTPException
from redis.asyncio import Redis
from redis.exceptions import RedisError
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession

from . import thread_attachments
from .attachment_access import catalog
from .attachment_access.authority import Authority, validate
from .config import get_settings

_LIVE_TURN = """
if redis.call('HGET', KEYS[1], ARGV[1]) ~= ARGV[2]
   or redis.call('GET', KEYS[2]) ~= ARGV[3]
   or redis.call('EXISTS', KEYS[3]) ~= 0 then return 0 end
local raw_route = redis.call('GET', KEYS[4])
if not raw_route then return 0 end
local route = cjson.decode(raw_route)
return route.state == 'live' and route.claim_name == ARGV[1] and 1 or 0
"""


async def require_verified_attachment(
    valkey: Redis, session: AsyncSession, *, agent_id: UUID, claim: str | None, digest: str
) -> None:
    if claim is None:
        raise ProofRefused("binding_mismatch")
    settings = get_settings()
    watches = watched_turns_key(settings.worker_key_prefix)
    try:
        raw = await valkey.hget(watches, claim)
        if raw is None:
            raise ProofRefused("binding_mismatch")
        watch = json.loads(raw)
        thread = watch["thread_key"]
        event = watch["event_id"]
        keys = (
            watches,
            watch["lease_key"],
            done_key(settings.worker_key_prefix, event),
            sandbox_route_key(settings.attachment_sandbox_key_prefix, thread),
        )
        args = (claim, raw, watch["owner"])
        if not await valkey.eval(_LIVE_TURN, len(keys), *keys, *args):
            raise ProofRefused("binding_mismatch")
        if settings.attachment_access_enabled:
            authority = Authority(valkey)
            live_hash = await valkey.get(authority.key("active", f"{agent_id}:{thread}"))
            if live_hash is None:
                raise ProofRefused("binding_mismatch")
            if isinstance(live_hash, bytes):
                live_hash = live_hash.decode()
            state = await authority.read_hash(live_hash)
            turn = await validate(session, authority, state)
            if turn.event_id != event:
                raise ProofRefused("binding_mismatch")
            rows = await catalog.live_rows(session, agent_id, thread)
            state = await authority.read_hash(live_hash)
            await validate(session, authority, state)
            events = {event, state["current_event_id"]}
            matched = any(row.event_id in events and row.sha256 == digest for row in rows)
        else:
            matched = await thread_attachments.matches_turn_digest(
                session, agent_id=agent_id, thread=thread, event=event, digest=digest
            )

        if not matched:
            raise ProofRefused("binding_mismatch")
        if not await valkey.eval(_LIVE_TURN, len(keys), *keys, *args):
            raise ProofRefused("binding_mismatch")
    except HTTPException as exc:
        raise ProofRefused(
            "authority_unavailable" if exc.status_code >= 500 else "binding_mismatch"
        ) from None
    except (RedisError, SQLAlchemyError, KeyError, TypeError, ValueError):
        raise ProofRefused("authority_unavailable") from None
