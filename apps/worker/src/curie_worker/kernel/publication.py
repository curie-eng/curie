from __future__ import annotations

import asyncio
import uuid
from typing import TYPE_CHECKING

import aiohttp
from aci_protocol import (
    Event,
    PublicationContext,
    QueuedTurn,
    SessionStatus,
)
from channel_protocol.reply import (
    NavAffordance,
)
from plugin_format import PLATFORM_PUBLISH_TOOL_NAME

from ..approvals import (
    ApprovalBackendError,
    PullRequestNotAdopted,
)
from ..reply_sink import (
    TargetRoute,
)
from ..runner_client import (
    RunnerError,
    RunnerWorkspaceSnapshot,
)
from ..sandbox.types import (
    SandboxHandle,
)
from ..workitem_dispatch import (
    WorkItemConflict,
    WorkItemRun,
    WorkItemTransportError,
    parse_work_item_event_id,
)

if TYPE_CHECKING:
    from .core import Kernel

from . import (
    attachment_access,
    channel_read,
    claim,
    clock,
    constants,
    delivery,
    failures,
    memory,
    routing,
)
from .log import logger


def _is_publish_provenance(gate_kind: str | None, granted_tool: str | None) -> bool:
    """Require both trusted runner-held publication provenance fields."""

    return (gate_kind, granted_tool) == constants._PUBLISH_PROVENANCE


def _read_only_no_change_tools(tools_called: frozenset[str], saw_side_effect: bool) -> bool:
    """Telemetry must not turn a no-change answer into an unpublished retry."""

    return not saw_side_effect and all(
        failures._is_context_tool(tool)
        or tool in {constants._PROGRESS_TOOL_NAME, constants._RUN_HANDOFF_TOOL_NAME}
        for tool in tools_called
    )


def _publication_approval_summary(snapshot: RunnerWorkspaceSnapshot) -> str:
    """Build approval text from validated facts, labeling requester prose."""

    visible_paths = list(snapshot.changed_paths[:20])
    path_list = ", ".join(visible_paths)
    if len(snapshot.changed_paths) > len(visible_paths):
        path_list += f", and {len(snapshot.changed_paths) - len(visible_paths)} more"
    workflow_note = " GitHub workflow files are not publishable and none are included."
    requester_title = " ".join(snapshot.publication_title.split())[:256]
    normalized_body = " ".join(snapshot.publication_body.split())
    requester_body = normalized_body[:500]
    if len(normalized_body) > len(requester_body):
        requester_body += (
            f" [description truncated; {len(normalized_body)} characters will be published]"
        )
    summary = (
        f"Publish {snapshot.repo_full_name} from {snapshot.base_sha[:12]} with "
        f"{len(snapshot.changed_paths)} changed path(s): {path_list}."
        f"{workflow_note} Requester-provided title: {requester_title}."
    )
    if requester_body:
        summary += f" Requester-provided description: {requester_body}"
    return summary


async def _bind_publication_context(
    self: Kernel,
    event: Event,
    *,
    queued_event_id: str,
    workspace_deployment_id: uuid.UUID | None,
    handle: SandboxHandle,
    run: WorkItemRun | None,
    remaining_s: float | None,
) -> tuple[Event, float | None]:
    """Bind fresh API authority immediately before a covered factory turn."""

    parsed = parse_work_item_event_id(queued_event_id)
    factory_execute = parsed is not None and parsed.kind in {"execute", "ci"}
    factory_resume = (
        self._is_approval_resume(queued_event_id)
        and run is not None
        and run.event_id == queued_event_id
    )
    if handle.workspace_repo is None or not (factory_execute or factory_resume):
        return event, remaining_s
    if (
        workspace_deployment_id is None
        or run is None
        or run.event_id != queued_event_id
        or not run.started
        or run.finished
        or run.runtime_epoch is None
        or self._publication_creator is None
    ):
        raise RunnerError("publication context requires current execution authority")
    started = clock.time.monotonic()
    timeout_s = 10.0 if remaining_s is None else min(10.0, remaining_s)
    try:
        async with asyncio.timeout(timeout_s):
            context = await self._publication_creator.get_publication_precheck_context(
                deployment_id=workspace_deployment_id,
                work_item_id=run.work_item_id,
                execution_request_id=run.request_id,
                runtime_epoch=run.runtime_epoch,
                queued_event_id=queued_event_id,
            )
    except (ApprovalBackendError, TimeoutError):
        raise RunnerError("publication context is unavailable") from None
    if run.finished:
        raise RunnerError("publication execution authority ended before turn start")
    if context is not None and (
        not isinstance(context, PublicationContext)
        or context.deployment_id != workspace_deployment_id
        or context.work_item_id != run.work_item_id
        or context.execution_request_id != run.request_id
        or context.runtime_epoch != run.runtime_epoch
        or context.queued_event_id != queued_event_id
    ):
        raise RunnerError("publication context identity was refused")
    conflict = run.conflict_workspace
    if conflict is not None:
        if (
            context is None
            or context.expected_head != conflict.head_sha
            or handle.workspace_materialized_head != conflict.base_sha
        ):
            raise RunnerError("publication context no longer matches the conflict workspace")
        # Metadata comparison snapshots the checkout at the PR head. A conflict
        # successor can only propose a patch against its admitted base tip.
        context = None
    if context is not None:
        # The worker may self-dial localhost while the sandbox reaches the
        # API through its bridge network. The API signs the authority, not
        # the transport URL; deliver the same route on the runner's base.
        base = self._config.runner_facing_api_base_url.rstrip("/")
        context = context.model_copy(update={"precheck_url": f"{base}/publications/precheck"})
    constants._PUBLICATION_CONTEXT.set(context)
    remaining_s = run.bound_remaining_s(
        None if remaining_s is None else remaining_s - (clock.time.monotonic() - started)
    )
    return event.model_copy(update={"publication_context": context}), remaining_s


async def _continuation_refused(
    self: Kernel, run: WorkItemRun, asked: bool, decision_pending: bool
) -> str | None:
    """Why an unpublished turn must not be re-prompted, else None.

    ``decision_pending`` when a ``propose_repair_scope`` call answered
    ``decision_pending`` (ADR 0299): the runner heard the policy stop itself,
    so no request view is read and none can turn it into a re-prompt. Else the
    request status when it is readable and not running, or ``questions_asked``
    when the API recorded this request's question round as posted (ADR 0286
    decision 2, #5785) or a factory decision this request asked (ADR 0299).
    ``asked`` is an ``ask_questions`` call whose result was not an error; when
    the API cannot confirm its round either way (the read failed, or an older
    API omits the field) the turn is not re-prompted either, since the round
    may be posted. A refused or failed ask or scope call, or any other
    unreadable request, is re-prompted, as before.
    """

    if decision_pending:
        return "decision_pending"
    if self._work_items is None:
        return None
    try:
        async with asyncio.timeout(constants._REQUEST_STATUS_READ_TIMEOUT_S):
            view = await self._work_items.get_request(run.request_id)
    except (WorkItemConflict, WorkItemTransportError, TimeoutError):
        return "questions_unconfirmed" if asked else None
    if view.status != "running":
        return view.status
    if view.questions_posted:
        return "questions_asked"
    if view.questions_posted is None and asked:
        return "questions_unconfirmed"
    return None


async def _authorized_answer_started(self: Kernel, run: WorkItemRun) -> bool:
    """Whether an authorized answer comment started this request (#6456)."""

    if self._work_items is None:
        return False
    try:
        async with asyncio.timeout(constants._REQUEST_STATUS_READ_TIMEOUT_S):
            view = await self._work_items.get_request(run.request_id)
    except (WorkItemConflict, WorkItemTransportError, TimeoutError):
        return False
    return view.answer_started is True


async def _request_not_running(self: Kernel, run: WorkItemRun) -> str | None:
    """The request status when it is readable and not running, else None."""

    if self._work_items is None:
        return None
    try:
        async with asyncio.timeout(constants._REQUEST_STATUS_READ_TIMEOUT_S):
            view = await self._work_items.get_request(run.request_id)
    except (WorkItemConflict, WorkItemTransportError, TimeoutError):
        return None
    return None if view.status == "running" else view.status


async def _continue_unpublished(
    self: Kernel,
    qevent: QueuedTurn,
    route: TargetRoute,
    handle: SandboxHandle,
    outcome: failures.TurnOutcome,
    nav: NavAffordance | None,
    agent_id: uuid.UUID | None,
    inferred: str | None,
    *,
    workspace_deployment_id: uuid.UUID | None,
    remaining_s: float | None,
    memory_grant: memory.TurnMemoryGrant | None = None,
    channel_read_grant: channel_read.TurnChannelReadGrant | None = None,
    attachment_turn: attachment_access.AttachmentAccessTurn | None = None,
) -> failures.TurnOutcome:
    """Re-prompt an unpublished factory turn once, preserving settled no-change replies.

    Merge tool evidence from both turns. Keep the first reply when the
    continuation is empty, or ahead of a continuation that declines changes on
    a recorded pull request or an authorized-answer-started run. A continuation
    that cannot start is a runner failure, not an early stop (#3128).
    """

    parsed = parse_work_item_event_id(qevent.event_id)
    if parsed is None or parsed.kind != "execute":
        return outcome
    run = self._work_item_runs.get(parsed.request_id)
    if run is None or run.event_id != qevent.event_id or not run.started or run.finished:
        return outcome
    if run.conflict_workspace is not None:
        return outcome
    if (
        not outcome.terminal_ok
        or outcome.steered
        or outcome.continued
        or outcome.status not in (SessionStatus.DONE, SessionStatus.IDLE_AWAITING_INPUT)
        or PLATFORM_PUBLISH_TOOL_NAME in outcome.tools_called
    ):
        return outcome
    has_recorded_pr = bool(run.recorded_pr_url and run.recorded_pr_url.strip())
    no_change_prefix = "No changes needed:"
    read_only = _read_only_no_change_tools(outcome.tools_called, outcome.saw_side_effect)
    no_change_reply = read_only and outcome.assistant_text.strip().startswith(no_change_prefix)
    answer_started: bool | None = None
    if no_change_reply and not has_recorded_pr:
        answer_started = await self._authorized_answer_started(run)
    if no_change_reply and (has_recorded_pr or answer_started):
        return outcome
    left = run.bound_remaining_s(remaining_s)
    if left is not None and left <= constants._MIN_ATTEMPT_BUDGET_S:
        return outcome
    # #4191: the request status is the authority for a requested cancel; a
    # cancelled request is not re-prompted. ADR 0286 decision 2: neither is a
    # request whose question round the API recorded as posted, since asking
    # ends it. A refused or failed ask posted nothing and still continues.
    status = await self._continuation_refused(
        run, outcome.questions_ask_succeeded, outcome.decision_pending
    )
    if status is not None:
        logger.info("work-item continuation skipped for %s: request %s", qevent.event_id, status)
        return outcome
    early = failures._unpublished_cause(outcome.tools_called) == "early_stop"
    prompt = constants._EARLY_STOP_PROMPT if early else constants._UNPUBLISHED_PROMPT
    logger.info(
        "work-item continuation for %s (%s)",
        qevent.event_id,
        "early_stop" if early else "unpublished",
    )
    event = self._to_event(qevent).model_copy(update={"text": prompt})
    turn = None
    try:
        try:
            try:
                event, left = await self._bind_publication_context(
                    event,
                    queued_event_id=qevent.event_id,
                    workspace_deployment_id=workspace_deployment_id,
                    handle=handle,
                    run=run,
                    remaining_s=left,
                )
                # ADR 0270 decision 3: a continuation on a principal-bearing
                # route is capped at the requester window like any turn start.
                left, window_bound = self._bound_requester_turn(handle, left)
                if event.tool_access is not None:
                    # @spec WORKER-TOOL-ACCESS-2: the continuation opens a turn too.
                    await self._require_tool_access(handle, event.tool_access, left)
                # ADR-0188: the continuation opens a turn too, with its own
                # credential, minted from the budget its stream is bound from.
                event = self._with_memory_token(event, qevent, memory_grant, left)
                # ADR 0100: and its own channel read open, as this attempt's owner, on
                # the same logical turn (the queued event id is unchanged).
                if channel_read_grant is not None:
                    event = await self._with_channel_read(
                        event, handle, left, grant=channel_read_grant, qevent=qevent
                    )
                # ADR 0270 decision 3: immediately before the runner start.
                left, rebound = self._bound_requester_turn(handle, left)
                window_bound = window_bound or rebound
                if attachment_turn is None:
                    # #5378: the continuation opens a turn too.
                    await claim._authorize_turn_start(handle)
                    turn = await self._runner.start_turn(
                        handle.base_url, event, token=handle.token or None, remaining_s=left
                    )
                else:
                    # A continuation is another runner open for this logical opener.
                    # Serialize admission with normal starts/steers, and preserve the
                    # attempt's owner so the earlier stream cannot revoke a successor.
                    async with self._lock.hold(self._config.lock_key(attachment_turn.thread_key)):
                        if await self._turn_active(handle, remaining_s=2.0):
                            raise RunnerError(
                                "the attachment continuation no longer owns an idle runner"
                            )
                        event = await attachment_access.with_attachment_access(
                            self, event, handle, left, turn=attachment_turn
                        )
                        await claim._authorize_turn_start(handle)
                        turn = await self._runner.start_turn(
                            handle.base_url, event, token=handle.token or None, remaining_s=left
                        )
                if window_bound:
                    turn.requester_window_bound = True
                if memory_grant is not None:
                    self._record_turn_deadline(memory_grant, left)
                memory._note_live_memory_turn(turn)
            except BaseException as startup_error:
                if turn is not None:
                    # Acceptance permits execution before any frame is consumed.
                    # Close before awaiting persistence and conservatively latch the
                    # retry fence; this does not claim an observed tool action.
                    turn.close()
                    outcome.saw_side_effect = True
                    outcome.execution_uncertain = True
                    try:
                        lease = constants._DELIVERY_LEASE.get()
                        if claim._is_fenced(lease):
                            assert lease is not None
                            await self._mark_side_effect_with_retry(
                                qevent.event_id,
                                delivery._StreamAccumulator(saw_side_effect=True),
                                lease,
                            )
                        else:
                            await self._markers.mark_side_effect(qevent.event_id)
                    except Exception:
                        if isinstance(startup_error, asyncio.CancelledError):
                            logger.warning(
                                "continuation retry fence persistence failed during cancellation "
                                "for %s",
                                qevent.event_id,
                                exc_info=True,
                            )
                            raise startup_error from None
                        raise
                raise
        except PullRequestNotAdopted as exc:
            logger.info("work-item continuation refused for %s: %s", qevent.event_id, exc)
            return failures.TurnOutcome(
                terminal_ok=False,
                saw_side_effect=outcome.saw_side_effect,
                classification="pull-request-not-adopted",
                error_message=str(exc),
                tools_called=outcome.tools_called,
                assistant_text=outcome.assistant_text,
                continued=True,
            )
        except failures.ToolAccessUnenforced as exc:
            logger.warning("work-item continuation refused for %s: %s", qevent.event_id, exc)
            return failures.TurnOutcome(
                terminal_ok=False,
                saw_side_effect=outcome.saw_side_effect,
                classification=constants.TOOL_ACCESS_UNENFORCED_CLASSIFICATION,
                error_message=exc.public_detail,
                tools_called=outcome.tools_called,
                assistant_text=outcome.assistant_text,
                continued=True,
            )
        except failures.ChannelReadUnenforced as exc:
            logger.warning("work-item continuation refused for %s: %s", qevent.event_id, exc)
            return failures.TurnOutcome(
                terminal_ok=False,
                saw_side_effect=outcome.saw_side_effect,
                classification=constants.CHANNEL_READ_UNENFORCED_CLASSIFICATION,
                error_message=exc.public_detail,
                tools_called=outcome.tools_called,
                assistant_text=outcome.assistant_text,
                continued=True,
            )
        except (RunnerError, aiohttp.ClientError, TimeoutError) as exc:
            # A preaccept failure on a CI fix or approval resume wake retains the
            # kernel retry policy. On the execute wake's own continuation the
            # SQL lifecycle owns the retry, so the turn settles once and reports
            # uncertain. An accepted stream
            # whose lock exit failed has already latched the no-retry fence above.
            # A requested cancel stops the continuation instead (#4191).
            status = await self._request_not_running(run)
            if status is not None:
                logger.info(
                    "work-item continuation stopped for %s: request %s", qevent.event_id, status
                )
                return outcome
            logger.warning(
                "work-item continuation failed to start for %s",
                qevent.event_id,
                exc_info=True,
            )
            return failures.TurnOutcome(
                terminal_ok=False,
                saw_side_effect=outcome.saw_side_effect,
                execution_uncertain=outcome.execution_uncertain,
                classification=(
                    "runner-timeout" if isinstance(exc, TimeoutError) else "runner-error"
                ),
                error_message=str(exc) or None,
                tools_called=outcome.tools_called,
                assistant_text=outcome.assistant_text,
                continued=True,
            )
        routing._lifecycle_event("runner.turn.started", "continuation")
        second = await self._consume(
            qevent,
            route,
            turn,
            nav,
            agent_id,
            handle=handle,
            workspace_inferred_repo=inferred,
        )
        second.tools_called = outcome.tools_called | second.tools_called
        second.questions_ask_succeeded = (
            outcome.questions_ask_succeeded or second.questions_ask_succeeded
        )
        second.decision_pending = outcome.decision_pending or second.decision_pending
        second.saw_side_effect = outcome.saw_side_effect or second.saw_side_effect
        second.continued = True
        if not second.assistant_text.strip():
            second.assistant_text = outcome.assistant_text
        elif (
            second.terminal_ok
            and second.status in (SessionStatus.DONE, SessionStatus.IDLE_AWAITING_INPUT)
            and PLATFORM_PUBLISH_TOOL_NAME not in second.tools_called
            and second.assistant_text.strip().startswith(no_change_prefix)
            and outcome.assistant_text.strip()
        ):
            if not has_recorded_pr and answer_started is None:
                answer_started = await self._authorized_answer_started(run)
            if has_recorded_pr or answer_started:
                first_reply = outcome.assistant_text.strip()
                if not first_reply.startswith(no_change_prefix):
                    first_reply = f"{no_change_prefix} {first_reply}"
                second.assistant_text = f"{first_reply}\n\n{second.assistant_text.strip()}"
        return second
    finally:
        if turn is not None:
            turn.close()
