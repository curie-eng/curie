"""The marked comment of a ticket held for its environment (ADR 0308, #4451).

`workitem_dispatch` decides a hold and creates nothing; the trigger label stays
and the next label pass judges the ticket again. This module only tells the
ticket: one marked comment while it waits, edited once it was admitted.

The poll cursor key ``admission-hold:<issue>`` remembers that a hold comment may
stand. It is committed before the comment is written and dropped after the
comment was edited, so a restart or a failed edit is made good by a later pass.
Nothing reads it to decide whether a ticket starts.
"""

from __future__ import annotations

import asyncio
import logging

from sqlalchemy import select
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from .config import Settings
from .forges.errors import ForgeError, NotFound
from .forges.ports import Tracker
from .forges.types import ReplyTarget, TrackerIssueRef
from .github_factory import (
    ADMISSION_HOLD,
    AdmissionHeld,
    add_cursor_key,
    drop_cursor_key,
    lock_issue,
    work_item_for,
)
from .models import FactoryPollCursor, WorkItem

logger = logging.getLogger(__name__)

# Clearing runs in the pass that also starts work, so slow edits wait for the next.
CLEAR_DEADLINE_SECONDS = 15.0
CLEAR_CONCURRENCY = 5

HOLD_MARKER = "curie-factory-admission-hold"
# Fixed text: never an amount, the provider, the agent or the account.
HOLD_BODY = (
    "This ticket is waiting because the model account is low on credit. "
    "Please add credits. The run will start by itself after that."
)
# For an installation where no pass looks at the ticket again: a new label event
# is the only thing that starts it. Curie reads the credit every five minutes.
HOLD_BODY_RELABEL = (
    "This ticket is waiting because the model account is low on credit. "
    "Please add credits and wait about 5 minutes. Then please remove the factory "
    "label from this ticket and add it back to start the run."
)
CLEARED_BODY = (
    "This ticket is no longer waiting for model credit. The factory has accepted it."
)


def label_pass_runs(settings: Settings) -> bool:
    """Whether a poll or the missed label reconciler judges a held ticket again."""

    return settings.factory_intake == "poll" or settings.factory_reconcile_interval_s > 0


async def post_hold(
    session: AsyncSession, held: AdmissionHeld, *, starts_by_itself: bool = True
) -> None:
    """Say on the ticket that it waits. An unchanged comment is not written again.

    ``starts_by_itself`` is False when no label pass runs (`label_pass_runs`).
    ``session`` must have ended the transaction that raised ``held``. A failed
    write is only logged: the ticket is held either way and the next pass
    writes the comment again.
    """

    issue = held.issue
    await add_cursor_key(
        session,
        f"{ADMISSION_HOLD}{issue.issue_id}",
        kind=issue.kind,
        host=issue.host,
        scope_id=issue.scope_id,
        scope_path=held.scope_path,
    )
    await session.commit()
    await lock_issue(session, issue)
    try:
        if await work_item_for(session, issue) is not None:
            # Another path admitted it meanwhile: it is no longer waiting.
            return
        await held.tracker.marked_comments.upsert_marked(
            ReplyTarget.on_issue(issue),
            HOLD_MARKER,
            HOLD_BODY if starts_by_itself else HOLD_BODY_RELABEL,
        )
    except ForgeError as exc:
        logger.warning(
            "factory hold comment on %s#%s not written: %s",
            held.scope_path,
            issue.issue_id,
            type(exc).__name__,
        )
    finally:
        await session.rollback()


async def clear_holds(
    sessionmaker: async_sessionmaker[AsyncSession],
    tracker: Tracker,
    *,
    scope_id: str,
    scope_path: str,
) -> None:
    """Edit the hold comment of every held ticket that has a WorkItem now.

    A failed edit keeps its key for the next pass and never affects the
    admission, which already stands.
    """

    scope = {"kind": tracker.kind, "host": tracker.host, "scope_id": scope_id}
    async with sessionmaker() as session:
        row = await session.get(FactoryPollCursor, tuple(scope.values()))
        etags = row.etags if row is not None and isinstance(row.etags, dict) else {}
        held = [
            key.removeprefix(ADMISSION_HOLD) for key in etags if key.startswith(ADMISSION_HOLD)
        ]
        if not held:
            return
        admitted = list(
            await session.scalars(
                select(WorkItem.tracker_issue_id).where(
                    WorkItem.tracker_kind == tracker.kind,
                    WorkItem.tracker_host == tracker.host,
                    WorkItem.tracker_scope_id == scope_id,
                    WorkItem.tracker_issue_id.in_(held),
                )
            )
        )
    if not admitted:
        return
    limit = asyncio.Semaphore(CLEAR_CONCURRENCY)

    async def clear(number: str) -> None:
        async with limit:
            try:
                await _clear(tracker, TrackerIssueRef(issue_id=number, **scope))
                async with sessionmaker() as session:
                    await drop_cursor_key(session, f"{ADMISSION_HOLD}{number}", **scope)
                    await session.commit()
            except (ForgeError, SQLAlchemyError) as exc:
                # One ticket's failure must not end the pass for the others.
                logger.info(
                    "factory hold comment on %s#%s not cleared yet: %s",
                    scope_path,
                    number,
                    type(exc).__name__,
                )

    try:
        async with asyncio.timeout(CLEAR_DEADLINE_SECONDS), asyncio.TaskGroup() as group:
            for number in admitted:
                group.create_task(clear(number))
    except TimeoutError:
        logger.info("factory hold comments on %s not all cleared yet", scope_path)


async def _clear(tracker: Tracker, issue: TrackerIssueRef) -> None:
    target = ReplyTarget.on_issue(issue)
    try:
        found = await tracker.marked_comments.find_marked(target, HOLD_MARKER)
    except NotFound:
        # The issue is gone, so no comment stands.
        return
    if found is not None:
        await tracker.marked_comments.upsert_marked(target, HOLD_MARKER, CLEARED_BODY)
