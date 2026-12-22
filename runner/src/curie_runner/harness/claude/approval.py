"""Claude SDK tools and callbacks backed by the provider neutral approval gate."""

from __future__ import annotations

import json
import logging
from collections.abc import Mapping, Sequence
from typing import Any

import mcp.types as mcp_types
from claude_agent_sdk import HookMatcher, SdkMcpTool, create_sdk_mcp_server, tool
from claude_agent_sdk.types import (
    CanUseTool,
    McpSdkServerConfig,
    PermissionResultAllow,
    PermissionResultDeny,
    ToolPermissionContext,
)
from plugin_format import PLATFORM_PUBLISH_TOOL_NAME

from ...approval import (
    _DENY_MESSAGE,
    _TOOL_NAME,
    APPROVAL_SERVER_NAME,
    NO_PUBLICATION_GATE_TEXT,
    ApprovalGate,
    PolicyApprovalLedger,
    PublicationLedger,
    _approval_error,
    _decide_gate,
    process_approval_request,
)
from ...memory_facts import (
    FORGET_TOOL,
    MAX_STATEMENT_CHARS,
    REMEMBER_TOOL,
    UPDATE_TOOL,
    FactNotFound,
    MemoryFactsError,
    MemoryFactsStore,
    MemoryFull,
    MemoryRefused,
    MemoryTurn,
)
from ...scope_tool import scope_bounds_error, scope_input_issues
from ...tool_names import SCOPE_TOOL

logger = logging.getLogger(__name__)


# Platform-owned remote-development publication gate.  This is deliberately
# mounted beside the policy tool rather than shipped by a bundle: a bundle is
# untrusted input and must not be able to remove, execute, or grant its own
# publication action.  The worker recognizes this exact runner-stamped
# permission-gate provenance before it captures a patch.
_PUBLISH_TOOL = PLATFORM_PUBLISH_TOOL_NAME.removeprefix(f"mcp__{APPROVAL_SERVER_NAME}__")

_PUBLISH_DESCRIPTION = (
    "When a managed repository is mounted, work only in /workspace and preserve"
    " existing changes. Do not push with git. Before requesting publication,"
    " identify the repository's own documented test or check command for the"
    " area you changed, run it from /workspace, and report the exact command,"
    " its exit status, and a concise result in the session thread. If you"
    " cannot identify an appropriate command, report that and do not publish."
    " If the command cannot run because a required binary or service is unavailable,"
    " report that cause and publish only through a declared required CI route that"
    " selects the changed paths. The pull request must state that in-sandbox"
    " verification was unavailable and the required CI check had not reported when this"
    " pull request was opened; the issue status comment reports its result. If no matching route"
    " exists, do not publish. If the command runs and fails, report the failure"
    " and do not publish. If"
    " verification generates artifacts, do not publish unrequested artifacts:"
    " use the repository's documented cleanup procedure when one exists and"
    " remove only artifacts this verification created, never requested or"
    " unrelated work; otherwise report the generated artifacts in the session"
    " thread and do not publish. When the changes are ready, use"
    " this tool to request human approval for publication. The platform will"
    " capture the patch, ask for approval in the requesting thread, and publish"
    " it from a separate trusted job only after approval. This tool never"
    " publishes changes itself. After calling it, end your turn and tell the"
    " user the publication request is pending."
)
_PUBLISH_SCHEMA = {
    "type": "object",
    "properties": {
        "title": {
            "type": "string",
            "description": "Short proposed pull request title.",
            "minLength": 1,
            "maxLength": 240,
        },
        "body": {
            "type": "string",
            "description": "Required proposed pull request description. Must be nonblank.",
            "maxLength": 65_536,
        },
    },
    "required": ["title", "body"],
}

_TOOL_DESCRIPTION = (
    "Request human approval before proceeding. Call this when your"
    " instructions say a step needs sign-off (a discount, an invoice, a"
    " remediation). Pass a one-line summary of exactly what needs approval,"
    " and, when your instructions name an approval route for this kind of"
    " decision, pass it as route (the platform delivers the request to that"
    " route's channel). After calling it, end your turn and tell the user the"
    " request is pending; the platform pauses the session and resumes it with"
    " the decision once an authorized human resolves it."
)

# Full JSON schema (not the shorthand type map) so ``route`` is optional: a
# request without a route falls back to the requesting channel.
_TOOL_SCHEMA = {
    "type": "object",
    "properties": {
        "summary": {
            "type": "string",
            "description": "One line stating exactly what needs approval.",
        },
        "route": {
            "type": "string",
            "description": "Optional approval route name from your instructions.",
        },
    },
    "required": ["summary"],
}


def build_approval_server(
    gate: ApprovalGate | None = None,
    *,
    managed_workspace: bool = False,
    include_request_approval: bool = True,
    progress_tool: SdkMcpTool[Any] | None = None,
    run_handoff_tool: SdkMcpTool[Any] | None = None,
    turn_progress_tool: SdkMcpTool[Any] | None = None,
    memory_tools: Sequence[SdkMcpTool[Any]] = (),
    issue_tool: SdkMcpTool[Any] | None = None,
    attachment_tools: Sequence[SdkMcpTool[Any]] = (),
    question_tool: SdkMcpTool[Any] | None = None,
    propose_rule_tool: SdkMcpTool[Any] | None = None,
    scope_tool: SdkMcpTool[Any] | None = None,
    publication_ledger: PublicationLedger | None = None,
    policy_approval_ledger: PolicyApprovalLedger | None = None,
) -> McpSdkServerConfig:
    """Build the in-process MCP server carrying applicable approval tools.

    Per-gate (#544, Decision B): the tool closes over ``gate`` so it can
    validate the model-supplied ``route`` against the manifest routes the gate
    declares, refusing with an ``is_error`` result -- which reaches the model
    and names the valid routes so it can retry within the same turn -- when the
    route is ambiguous (omitted with >1 declared) or unknown. A refused request
    creates no approval, so nothing silently widens to the requesting channel.
    ``gate`` is optional so a server with no manifest routes stays a generic
    policy approval (ADR-0034's channel-membership default).

    The route string is normalized identically to ``load_approval_policy`` (a
    ``.strip()``) before comparison so a route that validates green at deploy
    can never fail to match at runtime (#453, the validator/runtime split that
    shipped two silent fail-opens).

    ``include_request_approval=False`` omits only the generic policy gate. A
    managed workspace still carries ``publish_changes``, whose separate
    permission gate corresponds to an action the platform can actually perform.

    ``progress_tool`` (#3077) is the ``report_progress`` tool, appended when the
    runner resolved a progress URL, token and phase declaration.
    ``turn_progress_tool`` is the deliberate progress tool (ADR 0130), appended
    only when ``progress_tool`` is not: a factory execution keeps its own.

    ``memory_tools`` (#1461) are ``remember``/``update``/``forget``, passed only
    when the worker set a channel memory ref.

    ``issue_tool`` (ADR 0187) is the ``get_issue`` tool, appended only for an
    execution with a WorkItem, when the worker injected its read capability.

    ``question_tool`` (#5785) is ``ask_questions``, appended only when the API
    answered this execution's contract as implementation.

    ``propose_rule_tool`` (ADR 0287, #5796) is ``propose_rule``, appended only
    when the API's contract answer offered a rule proposal to a real model.

    ``scope_tool`` (ADR 0299) is ``propose_repair_scope``, appended only when
    the API's contract answer set ``scope_check`` on an implementation
    contract.

    ``publication_ledger`` is where the ``publish_changes`` body notes that it
    ran in a session with no ``gate``; the session reads the same object.
    """

    @tool(_TOOL_NAME, _TOOL_DESCRIPTION, _TOOL_SCHEMA)
    async def request_approval(args: dict[str, Any]) -> dict[str, Any]:
        return process_approval_request(gate, args, ledger=policy_approval_ledger)

    tools: list[SdkMcpTool[Any]] = [request_approval] if include_request_approval else []

    @tool(_PUBLISH_TOOL, _PUBLISH_DESCRIPTION, _PUBLISH_SCHEMA)
    async def publish_changes(args: dict[str, Any]) -> dict[str, Any]:
        # Discovery is unconditional so every session carries the publication
        # protocol. Authority is still mount-keyed in ``build_approval_gate``:
        # an unmounted session cannot create a publication approval, and a
        # direct invocation fails without mutating gate state.
        if not managed_workspace or gate is None or PLATFORM_PUBLISH_TOOL_NAME not in gate.required:
            # The body ran, so the session fails the turn closed unless
            # something else owns it (#2294). A session with no gate reads the
            # runner's ledger instead, never this answer's text.
            if gate is not None:
                gate.refuse_publication(_NO_PUBLICATION_GATE)
            elif publication_ledger is not None:
                publication_ledger.refused = True
            return _approval_error(NO_PUBLICATION_GATE_TEXT)
        # The one recording path: the CLI runs this body only after every
        # PreToolUse hook, the bundle's included, allowed the call. Recording
        # never publishes; the platform does that after human approval.
        refusal = gate.record_publication(args if isinstance(args, dict) else {})
        if refusal is not None:
            return _approval_error(refusal)
        return {"content": [{"type": "text", "text": _PUBLISH_RECORDED_TEXT}]}

    tools.append(publish_changes)
    if progress_tool is not None:
        tools.append(progress_tool)
        if run_handoff_tool is not None:
            tools.append(run_handoff_tool)
    elif turn_progress_tool is not None:
        tools.append(turn_progress_tool)
    tools.extend(memory_tools)
    tools.extend(attachment_tools)
    if issue_tool is not None:
        tools.append(issue_tool)
    if question_tool is not None:
        tools.append(question_tool)
    if propose_rule_tool is not None:
        tools.append(propose_rule_tool)
    if scope_tool is not None:
        tools.append(scope_tool)

    server_config = create_sdk_mcp_server(
        name=APPROVAL_SERVER_NAME,
        version="1.0.0",
        tools=tools,
    )
    if scope_tool is not None:
        _wrap_scope_validation_errors(server_config["instance"])
    return server_config


def _wrap_scope_validation_errors(server: Any) -> None:
    """Replace SDK schema-rejection text on ``propose_repair_scope`` with the
    tool's plain bounds message so invalid levels never surface only one ``anyOf``
    branch."""

    get_handler = getattr(server, "get_request_handler", None)
    add_handler = getattr(server, "add_request_handler", None)
    if not callable(get_handler) or not callable(add_handler):
        return
    entry = get_handler("tools/call")
    if entry is None:
        return
    original = entry.handler

    async def on_call_tool(ctx: Any, params: mcp_types.CallToolRequestParams) -> Any:
        result = await original(ctx, params)
        if params.name != SCOPE_TOOL:
            return result
        if not (getattr(result, "is_error", False) or getattr(result, "isError", False)):
            return result
        content = getattr(result, "content", None) or []
        text = getattr(content[0], "text", "") if content else ""
        if not isinstance(text, str) or not text.startswith("Input validation error: "):
            return result
        issues = scope_input_issues(params.arguments if params.arguments is not None else {})
        if not issues:
            return result
        return mcp_types.CallToolResult.model_validate(
            {
                "content": [{"type": "text", "text": scope_bounds_error(issues)}],
                "isError": True,
            }
        )

    add_handler("tools/call", entry.params_type, on_call_tool)


# --- The memory tools (#1461, ADR-0167) ---------------------------------------

_MEMORY_PROPERTY = {
    "type": "string",
    "enum": ["agent", "channel"],
    "description": "Which memory: channel (this channel only) or agent (every channel).",
}
_STATEMENT_PROPERTY = {"type": "string", "description": "One fact, stated plainly."}
_ID_PROPERTY = {"type": "string", "description": "The fact's id, as shown in brackets."}

_REMEMBER_SCHEMA = {
    "type": "object",
    "properties": {"memory": _MEMORY_PROPERTY, "statement": _STATEMENT_PROPERTY},
    "required": ["memory", "statement"],
}
_UPDATE_SCHEMA = {
    "type": "object",
    "properties": {
        "memory": _MEMORY_PROPERTY,
        "id": _ID_PROPERTY,
        "statement": _STATEMENT_PROPERTY,
    },
    "required": ["memory", "id", "statement"],
}
_FORGET_SCHEMA = {
    "type": "object",
    "properties": {"memory": _MEMORY_PROPERTY, "id": _ID_PROPERTY},
    "required": ["memory", "id"],
}


def build_memory_tools(
    *,
    agent_store: MemoryFactsStore | None,
    channel_store: MemoryFactsStore,
    turn: MemoryTurn,
    session_id: str,
) -> list[SdkMcpTool[Any]]:
    """The ``remember``/``update``/``forget`` tools for the ``curie`` server.

    The author of every write is ``turn.author``, set by the SessionRunner from
    the turn's inbound event; no argument names an author, a channel or a URL,
    and an ``author`` the model passes anyway is ignored. Every failure (an
    unknown memory, an unknown id, a full memory, an unreachable store) is an
    ``is_error`` result the model reads.
    """

    def pick(args: Mapping[str, Any]) -> tuple[MemoryFactsStore | None, str | None]:
        memory = args.get("memory")
        if memory == "channel":
            return channel_store, None
        if memory == "agent":
            if agent_store is None:
                return None, "Agent memory is not available in this session."
            return agent_store, None
        return None, f"Unknown memory {memory!r}; pass memory as agent or channel."

    def statement_of(args: Mapping[str, Any]) -> str | None:
        statement = args.get("statement")
        if isinstance(statement, str) and statement.strip():
            return statement.strip()
        return None

    def bad_statement(statement: str | None) -> dict[str, Any] | None:
        if statement is None:
            return _approval_error("statement must be a non-empty string.")
        if len(statement) > MAX_STATEMENT_CHARS:
            return _approval_error(
                f"Refused: a statement may be at most {MAX_STATEMENT_CHARS} characters "
                f"(this one is {len(statement)}). Nothing was saved."
            )
        return None

    def failure(exc: MemoryFactsError, memory: object, fact_id: object = None) -> dict[str, Any]:
        if isinstance(exc, MemoryFull) and exc.limit == "value":
            return _approval_error(
                f"Refused: that fact is too large to store as one {memory} memory entry "
                f"({exc}). Nothing was saved; state it more briefly."
            )
        if isinstance(exc, MemoryFull) and exc.limit == "facts":
            return _approval_error(f"Refused: {memory} memory is full: {exc}. Nothing was saved.")
        if isinstance(exc, MemoryFull):
            return _approval_error(f"Refused: {memory} memory is full ({exc}). Nothing was saved.")
        if isinstance(exc, FactNotFound):
            return _approval_error(f"Not found: no fact with id {fact_id!r} in {memory} memory.")
        if isinstance(exc, MemoryRefused):
            # ADR-0188: the API refused this credential, which is not an outage.
            logger.warning("memory tool refused error_class=%s: %s", type(exc).__name__, exc)
            return _approval_error(
                "Refused: this memory cannot be written from this conversation. Nothing was saved."
            )
        logger.warning("memory tool failed error_class=%s: %s", type(exc).__name__, exc)
        return _approval_error(f"The {memory} memory could not be reached. Nothing changed.")

    def ok(payload: dict[str, Any]) -> dict[str, Any]:
        return {"content": [{"type": "text", "text": json.dumps(payload)}]}

    @tool(
        REMEMBER_TOOL,
        "Save one new fact to memory and return its id. This, or update for a fact "
        "that already exists, is the only way to keep something for a later "
        "conversation: a request to remember, note or make something stick, or to set "
        "a standing instruction, means calling one of them.",
        _REMEMBER_SCHEMA,
    )
    async def remember(args: dict[str, Any]) -> dict[str, Any]:
        store, problem = pick(args)
        if store is None:
            return _approval_error(problem or "Unknown memory.")
        statement = statement_of(args)
        refusal = bad_statement(statement)
        if refusal is not None:
            return refusal
        assert statement is not None
        try:
            fact_id = await store.add(
                statement=statement, author=turn.author, session_id=session_id
            )
        except MemoryFactsError as exc:
            return failure(exc, args.get("memory"))
        return ok({"id": fact_id})

    @tool(UPDATE_TOOL, "Replace the statement of a remembered fact, by id.", _UPDATE_SCHEMA)
    async def update(args: dict[str, Any]) -> dict[str, Any]:
        store, problem = pick(args)
        if store is None:
            return _approval_error(problem or "Unknown memory.")
        statement = statement_of(args)
        refusal = bad_statement(statement)
        if refusal is not None:
            return refusal
        assert statement is not None
        fact_id = args.get("id")
        try:
            await store.update(
                str(fact_id), statement=statement, author=turn.author, session_id=session_id
            )
        except MemoryFactsError as exc:
            return failure(exc, args.get("memory"), fact_id)
        return ok({"id": fact_id, "updated": True})

    @tool(FORGET_TOOL, "Remove a remembered fact, by id.", _FORGET_SCHEMA)
    async def forget(args: dict[str, Any]) -> dict[str, Any]:
        store, problem = pick(args)
        if store is None:
            return _approval_error(problem or "Unknown memory.")
        fact_id = args.get("id")
        try:
            await store.forget(str(fact_id))
        except MemoryFactsError as exc:
            return failure(exc, args.get("memory"), fact_id)
        return ok({"id": fact_id, "forgotten": True})

    return [remember, update, forget]


def build_can_use_tool(gate: ApprovalGate) -> CanUseTool:
    """The SDK permission callback replacing the hardcoded bypass (#245).

    Approval-required tools are denied (the call never executes) and recorded
    on the gate; every other tool is allowed, preserving the pre-gate posture
    for unconfigured tools. The decision is proactive -- the call is blocked
    before execution -- unlike the reactive ``side_effect_flag`` classifier,
    which only reports after the fact.

    Since #1852 this is the **second** line of defense, not the first.
    ``build_approval_hook`` decides first on the real path, because the SDK
    documents on ``ClaudeAgentOptions.can_use_tool``
    (``claude_agent_sdk/types.py:1932-1948``) that this callback is *not*
    invoked for a call already permitted by ``allowed_tools``, ``permission_mode``
    or a settings ``permissions.allow`` rule -- and a skill's ``allowed-tools``
    frontmatter is exactly such a rule. Confirmed live (2026-08-29,
    claude-agent-sdk 0.2.135 + OpenRouter anthropic/claude-sonnet-4.5): with
    ``allowed_tools=["Bash"]`` and no PreToolUse hook, this callback was never
    invoked and Bash executed. It remains the decision on the fake tier, and the
    backstop for every tool the hook abstains on or if no hook is registered.
    """

    async def can_use_tool(
        tool_name: str,
        tool_input: dict[str, Any],
        _context: ToolPermissionContext,
    ) -> PermissionResultAllow | PermissionResultDeny:
        # The one-shot post-approval allowance (#430): a resume-boot grant for
        # exactly this tool lets one call through (no block recorded, the
        # approved action completes) and re-arms the gate. ``_decide_gate``
        # applies this rule (shared with the hook below).
        decision = await _decide_gate(gate, tool_name, tool_input, _context.tool_use_id)
        if decision.refusal is not None:
            return PermissionResultDeny(
                message=decision.refusal, interrupt=not decision.continue_turn
            )
        if decision.blocked:
            # ``interrupt`` is the SDK-native "deny AND stop the turn" flag
            # (``PermissionResultDeny.interrupt``, claude_agent_sdk/types.py:247-252),
            # forwarded to the CLI as ``response_data["interrupt"]`` in
            # claude_agent_sdk/_internal/query.py:474-477. Before #1852 only
            # ``_DENY_MESSAGE``'s prose asked the model to end its turn, and
            # against a real OpenRouter-backed model it simply spun until the
            # caller timed out -- with the stream entry pending and no approval
            # record. Prose is not a halt mechanism; this flag is. It rides the
            # DENY only: an allow that carried it would kill every ungated call.
            return PermissionResultDeny(message=_DENY_MESSAGE, interrupt=True)
        # ADR 0288 decision 2: an approved call whose ticket copy differed
        # runs with the grant's stored arguments (``PermissionResultAllow.updated_input``).
        return PermissionResultAllow(updated_input=decision.updated_input)

    return can_use_tool


# What the operator sees when the hook stops the turn. Short by design: it is
# surfaced as the CLI's stop reason, not as the approval summary (which is
# ``pending_summary``, built by ``summarize_tool_call``).
APPROVAL_PAUSE_STOP_REASON = "Paused for human approval: an approval-required tool call was denied."
_QUESTIONS_STOP_REASON = "The questions are posted on the ticket, so this session has ended."
_NO_PUBLICATION_GATE = (
    "the session carries no publication approval gate, so the request could not be recorded"
)
_PUBLISH_STOP_REASON = "Paused for human approval: the publication request is recorded."
# The publish_changes tool result once the request is recorded. The PostToolUse
# halt normally ends the turn before the model reads it.
_PUBLISH_RECORDED_TEXT = (
    "Publication requested. A human reviews it before the platform publishes. End your turn now."
)

# Why the hook allows a call outright. Only ever emitted after the one-shot
# post-approval grant (#430) has actually been spent, so it can state that.
_HOOK_GRANT_REASON = (
    "Approved by a human: the one-shot post-approval grant for this tool was spent"
    " on this call, and the gate is re-armed for any further call."
)


def _hook_field(hook_input: Any, key: str) -> Any:
    """Read one field from a hook input that may be a mapping or a dataclass.

    The SDK types the callback's first argument as ``HookInput`` (a union of
    TypedDicts, so a dict at runtime), but the CLI is the thing that actually
    constructs it and a future shape change must not turn the gate into a
    raising hook. Missing/odd shapes resolve to None and the caller abstains.
    """

    if isinstance(hook_input, Mapping):
        return hook_input.get(key)
    return getattr(hook_input, key, None)


def _has_hook_field(hook_input: Any, key: str) -> bool:
    """Whether a hook input carries ``key`` at all, as a mapping key or an attribute."""

    if isinstance(hook_input, Mapping):
        return key in hook_input
    return hasattr(hook_input, key)


def build_approval_hook(gate: ApprovalGate) -> dict[str, list[HookMatcher]]:
    """The ``PreToolUse`` hook that no permission rule can shadow (#1852).

    ``can_use_tool`` (#245) arms the gate but is skipped whenever some other
    permission rule already allows the call, and a skill's ``allowed-tools``
    frontmatter is such a rule -- so a bundle could arm a gate and then walk
    straight through it. The SDK names the fix on that very field: "To observe
    or gate *every* tool call regardless of permission rules, use a
    ``PreToolUse`` hook via ``hooks`` instead"
    (``claude_agent_sdk/types.py:1945-1947``). ``matcher=None`` matches every
    tool call, which is the whole claim.

    Returns the ``{"PreToolUse": [HookMatcher], "PostToolUse": [HookMatcher]}``
    mapping ``__main__`` MERGES into the bundle's own hooks (#272); the
    PostToolUse matcher only ends the turn after a posted question round or a
    recorded publication.
    Note that the CLI dispatches every matcher on one event **concurrently**
    (``types.py:1956-1961``), so this hook must not assume it runs before a
    bundle's hook, and its position in the merged list is construction order,
    not precedence.

    Three outcomes, keyed on gate membership:

    - **Ungated tool** -> ``{}``. No decision, so the call falls through the
      CLI's normal precedence and on to ``can_use_tool``, preserving today's
      posture exactly. An ``allow`` here would silently widen authority for
      every non-gated tool AND skip the callback the policy lane (#544/#558)
      still relies on.
    - **Gated, with the one-shot grant available** -> an EXPLICIT ``allow``,
      after spending the grant here. This is load-bearing, not stylistic: the
      SDK documents (and it was observed live on 2026-08-29 against OpenRouter
      anthropic/claude-sonnet-4.5) that a hook ``allow`` also skips
      ``can_use_tool``. So the hook must be the thing that spends the grant --
      if it returned ``{}`` instead, ``can_use_tool`` would run, find the grant
      unspent, and either block the approved call or (if the hook had spent it
      and still returned ``{}``) let one approval buy unlimited executions.
      Either way #430's one-shot allowance breaks. Do not "simplify" this to a
      bare ``{}``.
    - **Gated, no grant** -> record the block and ``deny``, plus the
      turn-stopping control fields, so the run pauses rather than spinning.

    A bundle's own PreToolUse guardrail can still veto an approved call
    (#1852, accepted rather than fixed). The grant above is spent AT DECISION
    TIME -- before this hook returns -- but every matcher on one ``PreToolUse``
    event is dispatched CONCURRENTLY by the CLI (``claude_agent_sdk/types.py``,
    the ``ClaudeAgentOptions.hooks`` docstring), so a bundle's own hook for the
    same tool (see ``hooks.py``) resolves independently and can return
    ``deny`` even though this hook already returned ``allow`` and spent the
    grant. When that happens the approved call does not execute, but the
    one-shot grant is already gone, so recovery is a fresh approval -- there is
    no way to detect a concurrently-dispatched hook's outcome from inside this
    callback, so this cannot be fixed from here. This is deliberate defense in
    depth, not a bug: a bundle's own guardrail vetoing an approved call is a
    legitimate second opinion, and failing toward "did not run, needs
    re-approval" is the safe direction -- the alternative (letting a
    bundle-denied call through because it was separately approved) would be a
    real hole. ``consume_grant`` is called here anyway (see the WARNING log at
    the call site) precisely because NOT spending it would let ``can_use_tool``
    re-block the approved call, which is the #430 regression this explicit
    ``allow`` exists to prevent.
    """

    async def approval_hook(
        hook_input: Any,
        _tool_use_id: str | None,
        _context: Any,
    ) -> dict[str, Any]:
        tool_name = _hook_field(hook_input, "tool_name")
        if not isinstance(tool_name, str) or not tool_name:
            # Abstain rather than raise. A hook that raises is reported by the
            # CLI as a hook error and the call then PROCEEDS -- a crash in the
            # gate would become a fail-open. Abstaining leaves ``can_use_tool``
            # as the backstop, which is strictly the pre-#1852 posture.
            return {}
        # A policy-bearing bundle must classify every MCP call in this hook;
        # unlike can_use_tool, PreToolUse cannot be shadowed by another allow.
        # A posted question round (ADR 0286 decision 11) refuses every tool,
        # gated or not, so the hook decides even for an ungated one.
        if (
            gate.tool_policy is None
            and tool_name not in gate.required
            and not gate.questions_posted
        ):
            return {}

        raw_input = _hook_field(hook_input, "tool_input")
        tool_input: dict[str, Any] = raw_input if isinstance(raw_input, dict) else {}

        # ``_decide_gate`` applies the shared ungated/granted/blocked rule (also
        # used by ``build_can_use_tool`` above); the grant, if any, is spent as
        # a side effect of this call.
        decision = await _decide_gate(gate, tool_name, tool_input, _tool_use_id)
        if decision.refusal is not None:
            if decision.continue_turn:
                return {
                    "hookSpecificOutput": {
                        "hookEventName": "PreToolUse",
                        "permissionDecision": "deny",
                        "permissionDecisionReason": decision.refusal,
                    },
                    "continue_": True,
                }
            return {
                "hookSpecificOutput": {
                    "hookEventName": "PreToolUse",
                    "permissionDecision": "deny",
                    "permissionDecisionReason": decision.refusal,
                },
                "continue_": False,
                "stopReason": decision.refusal,
            }
        if decision.ungated:
            return {}
        if not decision.blocked:
            # Observability for #1852 (accepted, not fixed): the grant is spent
            # HERE, before the concurrently-dispatched bundle PreToolUse hook's
            # own outcome is known (see the docstring above). If a bundle hook
            # independently denies this same call, the call never executes but
            # the grant is already gone -- silently, from an operator's view.
            # This WARNING is the only way to correlate "approval granted" with
            # "the call may not have actually run" from pod logs.
            logger.warning("approval one-shot grant spent tool=%s", tool_name)
            allowed: dict[str, Any] = {
                "hookEventName": "PreToolUse",
                "permissionDecision": "allow",
                "permissionDecisionReason": _HOOK_GRANT_REASON,
            }
            if decision.updated_input is not None:
                # ADR 0288 decision 2: the approved call runs with the
                # grant's stored arguments, so the connector receives the exact
                # ticket the API verified rather than the model's second copy.
                # ``updatedInput`` is declared on PreToolUseHookSpecificOutput.
                allowed["updatedInput"] = decision.updated_input
            return {"hookSpecificOutput": allowed}

        # ``continue_`` and ``stopReason`` are ``SyncHookJSONOutput`` common
        # control fields (claude_agent_sdk/types.py:520-561): "Whether Claude
        # should proceed after hook execution" and "Message shown when continue
        # is False". Emit the Python spelling ``continue_`` -- the SDK rewrites
        # it to the wire's "continue" in
        # claude_agent_sdk/_internal/query.py::_convert_hook_output_for_cli, so
        # emitting the wire name directly would be passed through untouched and
        # silently ignored, and the turn would keep running after the deny.
        return {
            "hookSpecificOutput": {
                "hookEventName": "PreToolUse",
                "permissionDecision": "deny",
                "permissionDecisionReason": _DENY_MESSAGE,
            },
            "continue_": False,
            "stopReason": APPROVAL_PAUSE_STOP_REASON,
        }

    async def turn_stop(
        hook_input: Any,
        _tool_use_id: str | None,
        _context: Any,
    ) -> dict[str, Any]:
        # ADR 0286 decision 11 (#5785): once ``ask_questions`` has posted the
        # round, the same turn-stopping control fields the deny above carries
        # end the turn right after that call, before the model is asked again.
        # The PreToolUse refusal stays as the backstop for any call the CLI
        # had already dispatched beside it.
        if gate.questions_posted:
            return {"continue_": False, "stopReason": _QUESTIONS_STOP_REASON}
        # A publication is recorded by the tool body, which the CLI runs only
        # after every PreToolUse hook allowed it, so the halt for approval
        # lands here, after the call ran, never on sight of the call.
        if (
            _hook_field(hook_input, "tool_name") == PLATFORM_PUBLISH_TOOL_NAME
            and gate.halt_after_publication()
        ):
            return {"continue_": False, "stopReason": _PUBLISH_STOP_REASON}
        return {}

    # ``Any`` for the same reason ``hooks.py::_make_callback`` uses it: the SDK's
    # ``HookCallback`` alias is typed against its TypedDict union, and a plain
    # ``dict[str, Any]`` return is not assignable to it.
    callback: Any = approval_hook
    post: list[Any] = []
    if gate.proxied_connector_servers:
        # ADR 0288 decision 1: remember the tickets hosted connectors
        # return. PostToolUse runs before the model sees the result, so a
        # ticket is remembered before any call that copies it can be decided.
        post.append(build_ticket_observer(gate))
    post.append(turn_stop)
    return {
        "PreToolUse": [HookMatcher(matcher=None, hooks=[callback])],
        "PostToolUse": [HookMatcher(matcher=None, hooks=post)],
    }


def build_ticket_observer(gate: ApprovalGate) -> Any:
    """The PostToolUse callback that feeds ``ApprovalGate.observe_tool_result``.

    Observation only: it always returns ``{}``, so it never changes a tool's
    result, blocks anything or stops the turn, and it swallows its own errors
    because a raising hook is reported to the model as a hook error. A failed
    observation stops the carry for the conversation, since the reply it could
    not read may hold a competing source.
    """

    async def ticket_observer(
        hook_input: Any,
        _tool_use_id: str | None,
        _context: Any,
    ) -> dict[str, Any]:
        try:
            tool_name = _hook_field(hook_input, "tool_name")
            if not isinstance(tool_name, str) or not tool_name or not _has_hook_field(
                hook_input, "tool_response"
            ):
                # A malformed input names no tool or carries no reply, so the
                # reply it stands for was not read.
                gate.ticket_carry.stop("an observation had no tool name or reply")
            else:
                gate.observe_tool_result(tool_name, _hook_field(hook_input, "tool_response"))
        except Exception:  # noqa: BLE001 - observation must never fail a tool call.
            # The unread reply may hold a second possible source of a later
            # copy, so nothing is restored for the rest of the conversation.
            logger.warning("approval ticket observation failed", exc_info=True)
            gate.ticket_carry.stop("an observation failed")
        return {}

    return ticket_observer
