"""Postgres-backed tests for Target 8: consolidated BindingResolver per-turn queries."""

from __future__ import annotations

import asyncio
import json
import os
import uuid
from typing import Any

from curie_api.resumequeue import resume_event_id
from curie_runner.approval import summarize_tool_call
from curie_test_support.postgres import pg_connect_or_skip
from curie_worker.binding import ApprovalResumeFacts, BindingResolver
from curie_worker.config import WorkerConfig
from sqlalchemy import event, text
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine

_DB_URL = os.environ.get(
    "TEST_DATABASE_URL", "postgresql+asyncpg://postgres:postgres@localhost:25432/postgres"
)
_SCHEMA = os.environ.get("TEST_DB_SCHEMA", "curie")


def _resolver(engine: AsyncEngine) -> BindingResolver:
    return BindingResolver(engine, WorkerConfig(db_schema=_SCHEMA))


def test_agent_turn_settings_for_uses_single_select_and_falls_back_on_error() -> None:
    """Target 8: agent_turn_settings_for reads runner_resources and memory_writes in 1 SELECT."""

    async def go() -> None:
        engine = create_async_engine(_DB_URL)
        agent_id = uuid.uuid4()
        resources = {"cpu": "2", "memory": "4Gi"}
        queries: list[str] = []

        def _count(_conn: Any, _cursor: Any, statement: str, *_args: Any) -> None:
            queries.append(statement)

        try:
            await pg_connect_or_skip(engine)
            async with engine.begin() as conn:
                await conn.execute(
                    text(
                        f"INSERT INTO {_SCHEMA}.agents (id, name, runner_resources, memory_writes) "
                        "VALUES (:id, :name, CAST(:res AS jsonb), :mw)"
                    ),
                    {
                        "id": agent_id,
                        "name": f"perf-agent-{agent_id.hex[:8]}",
                        "res": json.dumps(resources),
                        "mw": True,
                    },
                )

            resolver = _resolver(engine)
            event.listen(engine.sync_engine, "before_cursor_execute", _count)
            try:
                got_resources, got_writes = await resolver.agent_turn_settings_for(agent_id)
                assert got_resources == resources
                assert got_writes is True
                assert len(queries) == 1, f"expected 1 SELECT, saw {len(queries)}: {queries}"

                # Missing agent returns (None, False) in 1 SELECT.
                queries.clear()
                assert await resolver.agent_turn_settings_for(uuid.uuid4()) == (None, False)
                assert len(queries) == 1
            finally:
                event.remove(engine.sync_engine, "before_cursor_execute", _count)

            # Fallback when the combined SELECT fails (e.g. pre-0068 schema without memory_writes):
            # degrades memory_writes to False while preserving runner_resources_for.
            class _MissingMemoryWritesEngine:
                def connect(self) -> Any:
                    raise RuntimeError("column memory_writes does not exist")

            degraded = BindingResolver(
                _MissingMemoryWritesEngine(),  # type: ignore[arg-type]
                WorkerConfig(db_schema=_SCHEMA),
            )
            fallback_calls: list[uuid.UUID] = []

            async def _fake_runner_resources(aid: uuid.UUID) -> dict[str, Any] | None:
                fallback_calls.append(aid)
                return resources

            degraded.runner_resources_for = _fake_runner_resources  # type: ignore[method-assign]
            assert await degraded.agent_turn_settings_for(agent_id) == (resources, False)
            assert fallback_calls == [agent_id]
        finally:
            try:
                async with engine.begin() as conn:
                    await conn.execute(
                        text(f"DELETE FROM {_SCHEMA}.agents WHERE id = :id"),
                        {"id": agent_id},
                    )
            except (SQLAlchemyError, OSError):
                pass
            await engine.dispose()

    asyncio.run(go())


def test_approval_resume_facts_uses_single_select_and_matches_individual_methods() -> None:
    """Target 8: approval_resume_facts reads all 4 resume fields in 1 SELECT (0 for non-resume)."""

    async def go() -> None:
        engine = create_async_engine(_DB_URL)
        agent_id = uuid.uuid4()
        other_agent_id = uuid.uuid4()
        seeded_ids: list[uuid.UUID] = []
        queries: list[str] = []

        def _count(_conn: Any, _cursor: Any, statement: str, *_args: Any) -> None:
            queries.append(statement)

        try:
            await pg_connect_or_skip(engine)
            async with engine.begin() as conn:
                for aid in (agent_id, other_agent_id):
                    await conn.execute(
                        text(f"INSERT INTO {_SCHEMA}.agents (id, name) VALUES (:id, :name)"),
                        {"id": aid, "name": f"perf-appr-{aid.hex[:8]}"},
                    )

                cases: list[tuple[str, dict[str, Any]]] = [
                    (
                        "approved-permission",
                        {
                            "status": "approved",
                            "summary": summarize_tool_call("mcp__github__create_issue", {"a": 1}),
                            "agent_id": agent_id,
                            "gate_kind": "permission",
                            "granted_tool": "mcp__github__create_issue",
                            "granted_arguments": {"repo": "acme-corp/acme-bot", "title": "fix"},
                        },
                    ),
                    (
                        "approved-policy-grantable",
                        {
                            "status": "approved",
                            "summary": "deploy to staging",
                            "agent_id": agent_id,
                            "gate_kind": "policy",
                            "granted_tool": "mcp__deploy__release",
                            "granted_arguments": None,
                        },
                    ),
                    (
                        "approved-policy-no-grant",
                        {
                            "status": "approved",
                            "summary": "approve plan",
                            "agent_id": agent_id,
                            "gate_kind": "policy",
                            "granted_tool": None,
                            "granted_arguments": None,
                        },
                    ),
                    (
                        "approved-legacy-null-gate-kind",
                        {
                            "status": "approved",
                            "summary": summarize_tool_call("bash", {"cmd": "ls"}),
                            "agent_id": agent_id,
                            "gate_kind": None,
                            "granted_tool": None,
                            "granted_arguments": None,
                        },
                    ),
                    (
                        "rejected",
                        {
                            "status": "rejected",
                            "summary": summarize_tool_call("bash", {"cmd": "rm"}),
                            "agent_id": agent_id,
                            "gate_kind": "permission",
                            "granted_tool": "bash",
                            "granted_arguments": {"cmd": "rm"},
                        },
                    ),
                    (
                        "expired",
                        {
                            "status": "expired",
                            "summary": "timed out",
                            "agent_id": agent_id,
                            "gate_kind": "policy",
                            "granted_tool": None,
                            "granted_arguments": None,
                        },
                    ),
                ]
                case_ids: list[tuple[str, uuid.UUID]] = []
                for label, row in cases:
                    aid = uuid.uuid4()
                    seeded_ids.append(aid)
                    case_ids.append((label, aid))
                    await conn.execute(
                        text(
                            f"INSERT INTO {_SCHEMA}.approvals "
                            "(id, conversation_id, author, reply_kind, reply_channel, "
                            "reply_placeholder, dedupe_key, status, summary, agent_id, "
                            "gate_kind, granted_tool, granted_arguments) "
                            "VALUES (:id, :conv, :author, 'slack', 'C0EXAMPLE1', 'p-1', "
                            ":dedupe_key, :status, :summary, :agent_id, "
                            ":gate_kind, :granted_tool, CAST(:granted_arguments AS jsonb))"
                        ),
                        {
                            "id": aid,
                            "conv": f"conv-{aid.hex[:8]}",
                            "author": "U_TEST",
                            "dedupe_key": uuid.uuid4().hex,
                            "status": row["status"],
                            "summary": row["summary"],
                            "agent_id": row["agent_id"],
                            "gate_kind": row["gate_kind"],
                            "granted_tool": row["granted_tool"],
                            "granted_arguments": (
                                None
                                if row["granted_arguments"] is None
                                else json.dumps(row["granted_arguments"])
                            ),
                        },
                    )

            resolver = _resolver(engine)
            event.listen(engine.sync_engine, "before_cursor_execute", _count)
            try:
                # Non-resume event id fast-returns None with 0 DB round-trips.
                queries.clear()
                assert await resolver.approval_resume_facts("ordinary-event-1", agent_id) is None
                assert queries == []

                for label, appr_id in case_ids:
                    ev = resume_event_id(appr_id)
                    for target_agent in (agent_id, other_agent_id):
                        queries.clear()
                        facts = await resolver.approval_resume_facts(ev, target_agent)
                        assert len(queries) == 1, f"{label}: expected 1 SELECT, saw {len(queries)}"
                        expected = ApprovalResumeFacts(
                            grant_tool=await resolver.approval_grant_tool(ev, target_agent),
                            grant_arguments=await resolver.approval_grant_arguments(
                                ev, target_agent
                            ),
                            resumed_kind=await resolver.approval_resumed_kind(ev, target_agent),
                            decision=await resolver.approval_decision(ev, target_agent),
                        )
                        assert facts == expected, f"mismatch for {label} agent={target_agent}"
            finally:
                event.remove(engine.sync_engine, "before_cursor_execute", _count)
        finally:
            try:
                async with engine.begin() as conn:
                    for aid in seeded_ids:
                        await conn.execute(
                            text(f"DELETE FROM {_SCHEMA}.approvals WHERE id = :id"),
                            {"id": aid},
                        )
                    for aid in (agent_id, other_agent_id):
                        await conn.execute(
                            text(f"DELETE FROM {_SCHEMA}.agents WHERE id = :id"),
                            {"id": aid},
                        )
            except (SQLAlchemyError, OSError):
                pass
            await engine.dispose()

    asyncio.run(go())
