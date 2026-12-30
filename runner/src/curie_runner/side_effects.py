"""Classify a tool call as idempotent (safe) or side-effecting.

The ACI ``side_effect_flag`` gates the no-retry-after-side-effects rule (ACI
section 2b): a failed run that executed a non-idempotent tool escalates to a
human instead of retrying, because at-least-once delivery plus a mutating tool
means a blind retry risks a duplicate real-world action.

Design choice (documented for F1/K1): a **read-only allowlist**, deny-by-default.
A harness declares which of its tools only read state; every other tool the
harness executes is treated as potentially side-effecting and flags the run.
This fails safe: a new or unknown tool escalates rather than being silently
retried. The alternative, an explicit non-idempotent denylist, fails open (a new
mutating tool would be missed) and was rejected for that reason.

**The read-only set is harness-declared** (ADR-0060). Tool identifiers are
harness-specific: the Claude Code harness names its read-only tools in PascalCase
(``Read``, ``Grep``, ...), while a second harness such as OpenCode names the same
capabilities in lowercase (``read``, ``grep``, ``webfetch``). The classifier
itself stays harness-agnostic and deny-by-default; it is constructed with the
active harness's declared read-only set. The default is the Claude adapter's
declaration (``CLAUDE_READONLY_TOOLS``), so an unconfigured caller sees the
historical Claude behavior unchanged. A future OpenCode adapter constructs the
classifier with its own declaration instead. There is no env knob for this: the
env override that once advertised itself here was never wired to a consumer, and
an unwired widening knob on a deny-by-default classifier is worse than none -- it
reads as an escape hatch that silently does nothing (#488).
"""

from collections.abc import Iterable

from .tool_names import (
    CANVAS_READ_ONLY_TOOL_NAMES,
    CHANNEL_READ_TOOL_NAMES,
    STATE_READ_TOOL_NAMES,
)

# The platform's in-process approval-request tool (ADR-0010) is idempotent under
# EVERY harness: it executes no real-world action (it only marks the turn
# awaiting-approval), and when applicable it is injected by the platform rather
# than shipped by the harness. It is therefore always treated as idempotent,
# independent of which harness's read-only declaration is in force -- flagging it
# would block the no-retry rule for the very turns approvals pause, and a harness
# declaration that happened to omit it must not be able to reintroduce that bug.
# The factory's ``report_progress`` (#3077) is idempotent for the same reason: it
# reports a phase to the status card and acts on nothing (#3464). So is the
# deliberate ``progress`` tool (ADR 0130): it reports task state to the
# platform and acts on nothing, so it is never a side effect and never on the
# turn's receipt. The factory ``get_issue`` (ADR 0187) only reads its own issue.
# The channel read tools (ADR 0100) only read the agent's own bound channels
# through the platform, so a retry after one repeats no real-world action. The
# canvas list and read tools (ADR 0200) only read too; ``edit_canvas_cell``
# writes to the provider and is deliberately absent, so it stays a side effect.
# The ``curie-state`` ``get`` and ``list`` tools only read the durable store; its
# ``set``, ``append`` and ``delete`` change it and stay side effects.
PLATFORM_IDEMPOTENT_TOOLS: frozenset[str] = (
    frozenset(
        {
            "mcp__curie__request_approval",
            "mcp__curie__report_progress",
            "mcp__curie__report_run_handoff",
            "mcp__curie__progress",
            "mcp__curie__get_issue",
            # Catalog listing reads metadata only. Fetch is deliberately absent:
            # it binds catalog integrity and publishes a local cache file.
            "mcp__curie__list_attachments",
        }
    )
    | CHANNEL_READ_TOOL_NAMES
    | CANVAS_READ_ONLY_TOOL_NAMES
    | STATE_READ_TOOL_NAMES
)

# Platform tools that always write outside the sandbox. ``ask_questions``
# (#5785, decision 16) posts a comment on the ticket, an external write, so a
# turn that asked is not replayed blind. ``propose_rule`` (ADR 0287, #5796)
# stores a rule candidate on the platform, one per execution request. The
# classifier treats every name here as side-effecting even if a harness
# declaration lists it as read-only, and the import time check below keeps
# the two sets from overlapping. ``propose_repair_scope`` (ADR 0299) may record
# a decision a person must answer, and the worker reads its closing frame.
PLATFORM_SIDE_EFFECTING_TOOLS: frozenset[str] = frozenset(
    {
        "mcp__curie__ask_questions",
        "mcp__curie__propose_rule",
        "mcp__curie__propose_repair_scope",
    }
)

# Side-effecting tools whose call arguments never leave the runner, on the action
# frame or in the turn's transcript record (its portable messages and native
# checkpoint, see ``adapter``). ``ask_questions`` carries the question text,
# which ADR 0286 decision 4 keeps on the tracker only: the action ledger and the
# transcript record that the call happened, not what it asked. ``propose_rule``
# (ADR 0287, #5796) carries a rule that stays hidden until its pull request
# merges and a person accepts it, and text the API refused must never be readable
# anywhere, so its arguments are withheld the same way. ``propose_repair_scope``
# (ADR 0299) carries the whole proposed patch, which belongs to the repository,
# not to the action ledger or the transcript record.
ARGUMENTS_WITHHELD_TOOLS: frozenset[str] = frozenset(
    {
        "mcp__curie__ask_questions",
        "mcp__curie__propose_rule",
        "mcp__curie__propose_repair_scope",
    }
)

assert not (PLATFORM_SIDE_EFFECTING_TOOLS & PLATFORM_IDEMPOTENT_TOOLS), (
    "a platform side-effecting tool must not be in the idempotent set"
)

# The Claude Code harness adapter's declared read-only tool set. Names match the
# claude-agent-sdk tool identifiers (PascalCase). Per ADR-0060 each harness
# declares its own read-only set; this is the Claude adapter's declaration and
# the classifier default. A second harness (e.g. OpenCode) uses different
# identifiers and constructs the classifier with its own declaration.
CLAUDE_READONLY_TOOLS: frozenset[str] = frozenset(
    {
        "Read",
        "Glob",
        "Grep",
        "LS",
        "NotebookRead",
        "WebFetch",
        "WebSearch",
        "ToolSearch",
        "TodoRead",
    }
)

# The effective idempotent set for an unconfigured (Claude) classifier: the Claude
# adapter's declared read-only tools plus the always-idempotent platform tools.
# Retained as the module default so existing callers and Claude behavior are
# unchanged.
DEFAULT_IDEMPOTENT_TOOLS: frozenset[str] = CLAUDE_READONLY_TOOLS | PLATFORM_IDEMPOTENT_TOOLS


class SideEffectClassifier:
    """Decide whether a tool name denotes a non-idempotent (side-effecting) call."""

    def __init__(self, readonly_tools: Iterable[str] | None = None) -> None:
        # The harness-declared read-only set (defaults to the Claude adapter's
        # declaration) is unioned with the always-idempotent platform tools. An
        # explicit set REPLACES the Claude declaration -- it does not inherit
        # Claude's PascalCase names -- but the platform tools are always present.
        declared = (
            frozenset(readonly_tools)
            if readonly_tools is not None
            else CLAUDE_READONLY_TOOLS
        )
        self._idempotent = (declared | PLATFORM_IDEMPOTENT_TOOLS) - PLATFORM_SIDE_EFFECTING_TOOLS

    def is_side_effecting(self, tool_name: str) -> bool:
        """True if executing ``tool_name`` may cause a non-idempotent side effect."""

        return tool_name not in self._idempotent
