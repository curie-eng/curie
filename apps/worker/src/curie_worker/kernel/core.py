from __future__ import annotations

import asyncio
import uuid
from typing import TYPE_CHECKING

from ..actions import ActionRecorder
from ..approval_cards import ApprovalCardStore
from ..approvals import (
    ApprovalCreator,
    ApprovalReader,
    PublicationCreator,
)
from ..attachment_access_client import AttachmentAccessClient
from ..attachments import (
    AttachmentCoordinator,
)
from ..binding import (
    BindingResolver,
)
from ..bundle_store import BundleReader
from ..config import WorkerConfig
from ..hook_runs import HookRunRecorder
from ..identity_authority import HttpTurnAuthorityClient
from ..killswitch import KillSwitch
from ..ledger_client import ThreadAttachmentLedgerClient
from ..markers import Markers
from ..progress import ProgressStore
from ..reply_sink import (
    ObservedReplySink,
    ReplySink,
)
from ..runner_client import (
    RunnerClient,
)
from ..sandbox import SandboxSubstrate
from ..sibling_turns import SiblingTurnLimit
from ..sweep import SweepCoverage
from ..threadlock import ThreadLock
from ..workitem_dispatch import (
    WorkItemDispatchClient,
    WorkItemRun,
)
from ..workspace import (
    WorkspaceClaimCoordinator,
)
from ..workspace_recovery_capture import WorkspaceRecoveryCapture
from . import (
    approval,
    approval_key,
    attachments,
    attempt,
    capacity,
    channel_read,
    claim,
    completion,
    constants,
    delivery,
    hooks,
    lifecycle,
    memory,
    publication,
    publication_recovery,
    route_tokens,
    routing,
    sweep_slices,
    work_items,
    workspace,
)
from .work_items import _SettlingWorkItem

if TYPE_CHECKING:
    from ..factory_steering import FactorySteeringClient
    from ..personal_execution import PersonalExecution
    from ..publication_candidate_capture import PublicationCandidateCapture
    from ..publication_candidate_storage import CandidateReader


class Kernel:
    """Routes events to runner turns and enforces the concurrency rules."""

    def __init__(
        self,
        *,
        substrate: SandboxSubstrate,
        runner: RunnerClient,
        sink: ReplySink,
        lock: ThreadLock,
        pressure_lock: ThreadLock,
        markers: Markers,
        config: WorkerConfig,
        binding: BindingResolver | None = None,
        identity_authority: HttpTurnAuthorityClient | None = None,
        workspace: WorkspaceClaimCoordinator | None = None,
        attachments: AttachmentCoordinator | None = None,
        attachment_ledger: ThreadAttachmentLedgerClient | None = None,
        attachment_access: AttachmentAccessClient | None = None,
        killswitch: KillSwitch | None = None,
        approvals: ApprovalCreator | None = None,
        publication_creator: PublicationCreator | None = None,
        # Separate from ``approvals`` on purpose (#1084): the pause path needs
        # only the create half, and a test fake for it should not have to grow a
        # read method it never calls. In production both are the one
        # ``ApprovalClient``.
        approval_reader: ApprovalReader | None = None,
        actions: ActionRecorder | None = None,
        card_store: ApprovalCardStore | None = None,
        hook_runs: HookRunRecorder | None = None,
        sweep: SweepCoverage | None = None,
        route_ttl_seconds: int = 3600,
        suspended_route_ttl_seconds: int = 86400,
        work_items: WorkItemDispatchClient | None = None,
        sibling_limit: SiblingTurnLimit | None = None,
        progress: ProgressStore | None = None,
        bundles: BundleReader | None = None,
        recovery: WorkspaceRecoveryCapture | None = None,
        publication_candidates: PublicationCandidateCapture | None = None,
        publication_candidate_reader: CandidateReader | None = None,
        factory_steering: FactorySteeringClient | None = None,
        personal_execution: PersonalExecution | None = None,
        record_channel_turns: bool = False,
    ) -> None:
        self._substrate = substrate
        self._runner = runner
        # Ordinary Slack and mail turns publish a correlation id. Tests leave
        # this off so a turn does not call the API.
        self.record_channel_turns = record_channel_turns
        # Every outbound reply, including platform-authored drops, completion
        # events, escalations, and approval cards, crosses this one observed
        # seam. ``_ThrottledReply`` retains its decorator for direct callers;
        # the reply-sink ContextVar suppresses that nested observation.
        self._sink = ObservedReplySink(sink)
        self._lock = lock
        self._pressure_lock = pressure_lock
        # Scheduling only: remember each bounded window so unreadable retained
        # routes cannot occupy every pass. Deletion still requires the locked
        # status and ownership checks, never this process-local set.
        self._pressure_selected_threads: set[str] = set()
        self._markers = markers
        self._config = config
        # Deployment-to-runtime binding and the kill switch are optional: when
        # absent the kernel runs a generic sandbox (the F1 behavior); when present
        # it resolves channel -> agent -> bundle/budget and gates killed agents.
        self._identity_authority = identity_authority
        self._binding = binding
        revoker = getattr(self._substrate, "set_boot_credential_revoker", None)
        poster = (
            getattr(binding, "release_boot_credential_sync", None) if binding is not None else None
        )
        if revoker is not None and poster is not None:
            revoker(poster)
        minter = getattr(self._substrate, "set_boot_credential_minter", None)
        signer = getattr(binding, "fresh_boot_credential", None) if binding is not None else None
        if minter is not None and signer is not None:
            minter(signer)
        # The trusted repository preparation lane. It is optional for generic
        # and legacy deployments. A turn that requires a repository refuses when
        # this lane is unavailable instead of booting an empty directory.
        self._workspace = workspace
        # The terminal recovery capture (ADR 0251, #5143). None, the default and
        # the disabled configuration, keeps every release on the plain path.
        self._recovery = recovery
        # The publication candidate capture (#5428). None, the default and the
        # disabled configuration, validates every publication snapshot exactly
        # as before; wired, a started WorkItem run's snapshot is retained first.
        self._publication_candidates = publication_candidates
        # The candidate reader a publication recovery run reads its one
        # retained candidate through (#5429). None refuses every recovery run
        # ``recovery_unavailable``; no other run reads it.
        self._publication_candidate_reader = publication_candidate_reader
        # The inbound-attachment lane (#2567), optional on exactly the same
        # terms as the workspace lane above: a deployment that has not wired it
        # runs every turn unchanged rather than discovering a missing attribute.
        # Wired, it resolves a turn's attachment refs into parked objects plus a
        # short-lived one-object capability BEFORE the sandbox is claimed --
        # the claim env is how that capability is delivered -- and its sibling
        # retention ledger is swept from the same reap tick as the workspace's.
        self._attachments = attachments
        # The thread attachment ledger (ADR 0205). Optional on top of the lane:
        # with none wired every turn behaves exactly as before (a file turn
        # resolves only its own files, a text turn reads nothing). Wired, every
        # boot for a thread rebuilds the thread's whole file set from it, and a
        # file turn appends its files once they are installed.
        self._attachment_ledger = attachment_ledger
        self._attachment_access = attachment_access
        self._killswitch = killswitch
        # The approval-record backend (#244). When absent (unwired tests, a
        # deployment without the API), an awaiting-approval run degrades to an
        # escalation instead of suspending a session nothing could ever resume.
        self._approvals = approvals
        self._publication_creator = publication_creator
        self._approval_reader = approval_reader
        # The action ledger (ADR-0117). Optional like the approval backend: an
        # unwired deployment records nothing rather than failing every turn that
        # touches the world. Where it IS wired, a write it refuses fails the turn
        # -- see _apply_frame.
        self._actions = actions
        # Remembers where each suspended thread's approval card was posted so an
        # EXPIRY can disable it (#419); absent (unwired tests) simply skips the
        # card teardown -- the resolve-click path still heals a card on click.
        self._card_store = card_store
        self._hook_runs = hook_runs
        # ADR-0160 (#2878): the coverage reads behind a long scheduled sweep's
        # continuation and its stop notice. None runs every cron turn exactly
        # as before.
        self._sweep = sweep
        self._route_ttl_seconds = route_ttl_seconds
        self._suspended_route_ttl_seconds = suspended_route_ttl_seconds
        self._work_items = work_items
        # ADR-0168 decision 6: counts turns the installation's own identities
        # write to each other. None on an install with no sibling, which then
        # makes no call for it at all.
        self._sibling_limit = sibling_limit
        # Deliberate progress (ADR 0130). None sends no capability to any turn.
        self._progress = progress
        # Factory run steering (#5414). None leaves every Slack turn on the
        # ordinary path; wired, a mention in a factory run's Slack root is
        # answered by the API's steering decision and never claims a sandbox.
        self._factory_steering = factory_steering
        # The personal execution authority (#5378, ADR 0268). Every production
        # entry point wires it; a WorkItem request is then launched only as the
        # owner its own snapshot names. None (a unit harness) enforces nothing.
        self._personal_execution = personal_execution
        # ADR 0100: where a turn's channel read grant is read from (the stored
        # bundle's manifest). None means the grant is never known locally.
        self._bundles = bundles
        # The grant each bundle declares, by bundle ref (a stored bundle is
        # write once). Cleared past 4096 entries.
        self._bundle_grants: dict[str, bool] = {}
        # ADR 0240: the hosted connectors each (bundle, agent) declares routes
        # on, read from the same stored bundle. Cleared past 4096 entries.
        self._bundle_routes: dict[tuple[str, str], frozenset[str]] = {}
        self._bundle_route_lookups: dict[tuple[str, str], asyncio.Future[frozenset[str]]] = {}
        # Keyed by request id, never thread key: a steered follow-up shares the
        # thread and must not see or remove this run.
        self._work_item_runs: dict[uuid.UUID, WorkItemRun] = {}
        self._held_work_items: dict[str, WorkItemRun] = {}
        self._settling_work_items: dict[uuid.UUID, _SettlingWorkItem] = {}
        # Approval resume ids that were mapped to a factory execution.
        # The live run can be removed before a later delivery failure reaches
        # ``notify_turn_not_started``, so the exact event identity survives to
        # that boundary. Successful and cancelled turns clear it in
        # ``process_event``. A failed turn is cleared by the notice path.
        self._factory_work_item_events: set[str] = set()
        # Which threads are running which agent, so a kill interrupts the agent's
        # live turns. Populated while a turn owner streams.
        self._active_by_agent: dict[uuid.UUID, set[str]] = {}
        # ADR-0188: the wall-clock stream deadline of each live turn this worker
        # opened, by the memory grant's thread key. A steer's memory credential
        # is capped at it, because a steer ends when the live turn ends. Entries
        # past their deadline are dropped whenever one is recorded.
        self._turn_deadlines: dict[str, float] = {}
        # ADR 0100: deployments whose bundle the API said grants no channel
        # read, so their turns stop asking. Cleared past 4096 entries.
        self._channel_read_absent: set[uuid.UUID] = set()
        # And deployments a mint succeeded for: when a later mint fails, a
        # runner that cannot enforce channel read is still refused.
        self._channel_read_granted: set[uuid.UUID] = set()
        # In-process per-thread lock over the route/start critical section only.
        # asyncio.Lock is FIFO, so same-thread events from one worker open/steer
        # the runner in arrival order (ordering preserved under concurrent sends).
        # The cross-worker guarantee is the Valkey ThreadLock; this adds
        # deterministic ordering within a process without blocking steering,
        # because it is released before the stream is consumed.
        self._order_locks: dict[str, delivery._LockEntry] = {}
        # Reply refs MINTED during a placeholder-less turn, keyed by event id
        # (ADR-0079). A triggered turn arrives with ``reply_handle.placeholder``
        # null because no ingress preposted anything, so its first delivery
        # creates the message and the adapter hands back its ref. Every later
        # event in the SAME turn has to edit that message instead of posting
        # another one, and the paths that need it -- the booting state, the
        # stream, the final flush, an escalation -- are four different methods
        # that each rebuild the target from the queued turn. Holding the minted
        # ref here is what makes those rebuilds agree.
        #
        # Bounded by construction: an entry is written only for a turn that had
        # no placeholder, and ``process_event`` drops it in a finally. It is
        # deliberately NOT a cache across turns -- a later turn on the same
        # thread gets its own message, exactly as a Slack mention does.
        self._minted_refs: dict[str, str] = {}
        # Event ids whose TERMINAL person-facing send was attempted during THIS
        # delivery (#2433). An attempt counts even if it raised: an ambiguous
        # delivery failure may still have landed remotely, and the fail-safe
        # direction is to treat the person as already answered rather than
        # overwrite the answer with a notice telling them to send it again.
        # Booting edits and streaming previews deliberately never mark: the first
        # is the placeholder saying work started, and a streamed fragment is not
        # an answer. Bounded exactly as ``_minted_refs`` is -- every successful or
        # cancelled turn clears its own entry in ``process_event``'s finally, and
        # a FAILED one is cleared by the notice that reads it.
        self._terminal_reply_attempted: set[str] = set()
        # ADR 0270 decision 3 [D2]: what each fenced lease acquisition opened or
        # steered into, by its owner token, for exactly the life of its
        # ``process_event``. A lost lease stops only these turns. Process
        # memory only: an entry holds a turn's private epoch.
        self._owned_executions: dict[str, constants.OwnedExecutions] = {}

    _finalize_settled_card = approval._finalize_settled_card
    _settle_remembered_card = approval._settle_remembered_card
    _settle_if_decided_before_registration = approval._settle_if_decided_before_registration
    _settled_from_record = approval._settled_from_record
    _place_the_resumed_reply = approval._place_the_resumed_reply
    _adopt_remembered_notice_ref = approval._adopt_remembered_notice_ref
    _approval_run_abandoned = approval._approval_run_abandoned
    _pause_for_approval = approval._pause_for_approval
    _deliver_approver_dm_card = approval._deliver_approver_dm_card
    _escalate_unanswerable_email_approval = approval._escalate_unanswerable_email_approval
    _is_approval_resume = staticmethod(approval_key._is_approval_resume)
    _route_attachment_and_start = attachments._route_attachment_and_start
    _discard_prepared_attachments = attachments._discard_prepared_attachments
    _resolve_attachments = attachments._resolve_attachments
    _prepare_thread_attachments = attachments._prepare_thread_attachments
    _prepare_boot_thread_set = attachments._prepare_boot_thread_set
    _append_thread_attachments = attachments._append_thread_attachments
    _discard_unclaimed_thread_set = attachments._discard_unclaimed_thread_set
    _attempt = attempt._attempt
    _attempt_turn = attempt._attempt_turn
    _require_tool_access = attempt._require_tool_access
    _retain_and_validate_publication_snapshot = attempt._retain_and_validate_publication_snapshot
    _consume = attempt._consume
    _start_progress_pump = attempt._start_progress_pump
    _apply_frame = attempt._apply_frame
    _mark_side_effect_with_retry = attempt._mark_side_effect_with_retry
    _record_action = attempt._record_action
    _finish = attempt._finish
    _escalate = attempt._escalate
    _backoff = attempt._backoff
    _to_event = staticmethod(attempt._to_event)
    _can_park = capacity.can_park
    notify_capacity_queued = capacity.notify_capacity_queued
    expire_capacity_wait = capacity.expire_capacity_wait
    resolve_capacity_grant = capacity.resolve_capacity_grant
    notify_capacity_expired = capacity.notify_capacity_expired
    _record_pressure_outcome = staticmethod(capacity._record_pressure_outcome)
    _pressure_record_is_safe = capacity._pressure_record_is_safe
    _pressure_status_is_safe = staticmethod(capacity._pressure_status_is_safe)
    _reclaim_idle_route = capacity._reclaim_idle_route
    _reclaim_idle_route_before_deadline = capacity._reclaim_idle_route_before_deadline
    _route_and_start = claim._route_and_start
    _log_claim_latency = staticmethod(claim._log_claim_latency)
    _turn_active = claim._turn_active
    _cap_caller_token_to_deadline = claim._cap_caller_token_to_deadline
    _requester_turn_cap_s = claim._requester_turn_cap_s
    _requester_turn_budget = claim._requester_turn_budget
    _bound_requester_turn = claim._bound_requester_turn
    _requester_needed_exp = claim._requester_needed_exp
    _claim_or_resume = claim._claim_or_resume
    _keep_route_alive = claim._keep_route_alive
    _complete = completion._complete
    _settle_targetless = completion._settle_targetless
    _record_agent_turn = completion._record_agent_turn
    _deliver_completion = completion._deliver_completion
    _reemit_pending_completion = completion._reemit_pending_completion
    _quarantine_completion = completion._quarantine_completion
    sweep_pending_completions = completion.sweep_pending_completions
    _set_shimmer = completion._set_shimmer
    _emit_status = completion._emit_status
    forget_delivery = delivery.forget_delivery
    notify_turn_not_started = delivery.notify_turn_not_started
    _steering_may_have_admitted = delivery._steering_may_have_admitted
    notify_broker_entry_vanished = delivery.notify_broker_entry_vanished
    notify_delivery_exhausted = delivery.notify_delivery_exhausted
    interrupt_thread = delivery.interrupt_thread
    stop_owned_execution = delivery.stop_owned_execution
    _own_execution = delivery._own_execution
    release_thread = delivery.release_thread
    interrupt_agent = delivery.interrupt_agent
    _close_hook_run_after_error = hooks._close_hook_run_after_error
    _close_hook_run_after_refusal = hooks._close_hook_run_after_refusal
    _post_notice_after_error = hooks._post_notice_after_error
    _start_turn_under_hook_control = hooks._start_turn_under_hook_control
    _sweep_run = sweep_slices._sweep_run
    _sweep_read = sweep_slices._sweep_read
    _continue_sweep = sweep_slices._continue_sweep
    _coverage_notice = sweep_slices._coverage_notice
    _post_coverage_notice = sweep_slices._post_coverage_notice
    process_event = lifecycle.process_event
    _process_event = lifecycle._process_event
    _acquire_order_entry = lifecycle._acquire_order_entry
    _release_order_entry = lifecycle._release_order_entry
    _with_memory_token = memory._with_memory_token
    _record_turn_deadline = memory._record_turn_deadline
    _settle_memory_turns = memory._settle_memory_turns
    _close_memory_turns = memory._close_memory_turns
    _route_connectors = route_tokens.route_connectors
    _with_channel_read = channel_read._with_channel_read
    _steer_channel_read = channel_read._steer_channel_read
    _settle_channel_read = channel_read._settle_channel_read
    _close_channel_read = channel_read._close_channel_read
    _require_channel_read = channel_read._require_channel_read
    _bind_publication_context = publication._bind_publication_context
    _request_not_running = publication._request_not_running
    _authorized_answer_started = publication._authorized_answer_started
    _continuation_refused = publication._continuation_refused
    _continue_unpublished = publication._continue_unpublished
    _recover_publication = publication_recovery._recover_publication
    _target_for = routing._kernel_target_for
    _adopt_ref = routing._adopt_ref
    _reply_for = routing._reply_for
    _drop_with_message = routing._drop_with_message
    _settle_relay_after_refusal = routing._settle_relay_after_refusal
    _notice_after_refusal = routing._notice_after_refusal
    _drop_ambiguous_route = routing._drop_ambiguous_route
    _drop_sibling_turn = routing._drop_sibling_turn
    _reply = routing._reply
    _begin_settling = work_items._begin_settling
    _finish_or_settle = work_items._finish_or_settle
    _settle_work_item = work_items._settle_work_item
    _clean_settling_work_item = work_items._clean_settling_work_item
    _settling_before_deadline = staticmethod(work_items._settling_before_deadline)
    _cancel_settling_work_items = work_items._cancel_settling_work_items
    close = work_items.close
    owns_work_item = work_items.owns_work_item
    _evict_expired_held_work_items = work_items._evict_expired_held_work_items
    _forget_held_work_items = work_items._forget_held_work_items
    _run_for_event = work_items._run_for_event
    _started_execute_run = work_items._started_execute_run
    _is_factory_work_item_turn = work_items._is_factory_work_item_turn
    _work_item_repository = work_items._work_item_repository
    _execution_deadline_for = work_items._execution_deadline_for
    _adopt_resumed_work_item = work_items._adopt_resumed_work_item
    reap_orphans = work_items.reap_orphans
    _preflight_reclaimed_delivery = work_items._preflight_reclaimed_delivery
    _quiesce_capacity_epoch = work_items._quiesce_capacity_epoch
    _release_work_item_sandbox = work_items._release_work_item_sandbox
    _release_with_recovery = work_items._release_with_recovery
    _terminate_work_item = work_items._terminate_work_item
    _stop_owned_work_item = work_items._stop_owned_work_item
    _abandon_stale_work_item = work_items._abandon_stale_work_item
    _forget_held_run = work_items._forget_held_run
    _halt_work_item_runtime = work_items._halt_work_item_runtime
    attach_killswitch = work_items.attach_killswitch
    _register_run = work_items._register_run
    _unregister_run = work_items._unregister_run
    _log_workspace_start_failure = workspace._log_workspace_start_failure
    _cold_handoff_readiness = workspace._cold_handoff_readiness
    _workspace_handoff_ready = workspace._workspace_handoff_ready
    _workspace_candidate_ready = workspace._workspace_candidate_ready
