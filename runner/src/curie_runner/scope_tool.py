"""The ``propose_repair_scope`` tool (ADR 0299): the factory's policy stop.

A run whose work item an autonomy policy governs proposes its repair scope
before it publishes anything: the full ``git diff`` against the base, a
one-word category, the evidence and the autonomy level it believes the change
needs. The platform classifies the patch itself at the admitted base commit
(the model's classification can only raise the result) and answers
``proceed`` (the policy admits it, or a person already allowed this scope
once) or ``decision_pending``: a person decides on the ticket, in Slack or in
the console, and the work resumes in a new run. On ``decision_pending`` this
session ends through the same halt ``ask_questions`` uses.

This module owns the schema, the bounds check and the handler and stays free
of the SDK (ADR 0140); `curie_runner.harness.claude.scope_tool` wraps the
handler as the SDK tool. The post, the body decoding and the refusal code
reading are `curie_runner.completion_contract`'s shared helpers.

The bounds are checked here before any request, the same bounds the API
checks, so a malformed call reaches no endpoint.

A ``decision_pending`` result carries a second content part holding the JSON
object ``{"outcome": "decision_pending", "decision": "<reference>"}``: the
worker reads it from the call's closing side-effect frame, so a run that
stopped for a decision is never re-prompted to publish even when the request
status read fails.
"""

from __future__ import annotations

import asyncio
import json
import logging
import re
from collections.abc import Callable
from typing import Any

import aiohttp

from .completion_contract import (
    _CODE_RE,
    ResultHandler,
    _code,
    _decode,
    _error,
    _post,
    _TooLarge,
)

logger = logging.getLogger(__name__)

PATCH_MAX_BYTES = 1024 * 1024
CATEGORY_MAX_CHARS = 64
EVIDENCE_MAX = 20
EVIDENCE_MAX_CHARS = 500
LEVEL_MAX = 4
NOT_GOVERNED_CODE = "not_governed"
DECISION_PENDING = "decision_pending"

_SCOPE_TIMEOUT_SECONDS = 60
_SCOPE_MAX_BYTES = 65_536
_CATEGORY = re.compile(r"[a-z][a-z0-9_]*")
_REFERENCE = re.compile(r"D-[0-9a-f]{8}v[0-9]{1,9}")

_SCOPE_LEVEL_GUIDANCE = (
    "Choose the lowest level that covers the full change.\n"
    "0 Off: no automatic repair.\n"
    "1 Supervised: investigate and plan, with a person deciding any engineering change.\n"
    "2 Guided (`implementation`): implementation details, including ordinary local test fixes.\n"
    "3 Trusted (`service_structure`): structure within one service.\n"
    "4 Autonomous (`shared_contract`): changes to known shared service contracts.\n"
    "Architecture always requires a person. Use category `architecture` with level 4.\n"
    "Use `unknown` only when you cannot determine the kind of change. "
    "`unknown` always stops for a person."
)

SCOPE_SCHEMA: dict[str, Any] = {
    "type": "object",
    "properties": {
        "patch": {
            "type": "string",
            "description": "The full `git diff` of every change against the base commit, "
            "at most 1 MiB.",
        },
        "category": {
            "type": "string",
            "description": "One lower-case word naming the kind of change, such as "
            "implementation, service_structure or shared_contract.",
        },
        "evidence": {
            "type": "array",
            "description": "Why the change has that category: 1 to 20 short lines.",
            "minItems": 1,
            "maxItems": EVIDENCE_MAX,
            "items": {"type": "string", "description": "One line, at most 500 characters."},
        },
        "required_level": {
            "description": _SCOPE_LEVEL_GUIDANCE,
            "anyOf": [
                {"type": "integer", "minimum": 0, "maximum": LEVEL_MAX},
                # Schema pattern \s and normalize_required_level's strip() must stay in step.
                {"type": "string", "pattern": r"^\s*[0-4]\s*$"},
                {"type": "string", "enum": ["unknown"]},
            ],
        },
    },
    "required": ["patch", "category", "evidence", "required_level"],
    "additionalProperties": False,
}

SCOPE_DESCRIPTION = (
    "Before publishing any change for this work item, call this with the full "
    "`git diff` against the base, a one-word category, the evidence and the "
    f"autonomy level the change needs.\n{_SCOPE_LEVEL_GUIDANCE}\n"
    "On `proceed`, continue and publish. On "
    "`decision_pending`, stop: a person decides on the ticket, in Slack or in "
    "the console, and the work resumes in a new run. This session then ends: "
    "make no further changes and do not open a pull request."
)

_PENDING_ENDING = (
    "This session ends now: stop working, make no further changes and end the "
    "turn without opening a pull request."
)


_LEVEL_ERROR = (
    'required_level must be an integer from 0 to 4 (for example 1, not "1"), or the string unknown'
)


def normalize_required_level(level: Any) -> Any:
    """Coerce string ``"0"``..``"4"`` (surrounding whitespace allowed) or integral
    ``float`` ``0.0``..``4.0`` to ``int`` (never a ``bool``)."""

    if isinstance(level, str) and level != "unknown":
        stripped = level.strip()
        if len(stripped) == 1 and "0" <= stripped <= "4":
            return int(stripped)
    if type(level) is float and level.is_integer() and 0.0 <= level <= LEVEL_MAX:
        return int(level)
    return level


def normalize_scope_args(args: Any) -> Any:
    """Return ``args`` with numeric-string ``required_level`` normalized to ``int``."""

    if not isinstance(args, dict) or "required_level" not in args:
        return args
    normalized_level = normalize_required_level(args["required_level"])
    if normalized_level is args["required_level"]:
        return args
    return {**args, "required_level": normalized_level}


def scope_bounds_error(issues: list[str]) -> str:
    """Format bounds violations into the plain tool error message."""

    return (
        "The scope was not checked, because the input is outside its bounds: "
        + "; ".join(issues)
        + ". Correct it and call again before publishing."
    )


def scope_input_issues(args: Any) -> list[str]:
    """The bounds ``args`` violates, as plain sentences; empty when it is valid."""

    if not isinstance(args, dict):
        return ["the input must be an object with patch, category, evidence and required_level"]
    args = normalize_scope_args(args)
    issues: list[str] = []
    expected = {"patch", "category", "evidence", "required_level"}
    if set(args) - expected:
        issues.append("only patch, category, evidence and required_level are allowed")
    patch = args.get("patch")
    if not isinstance(patch, str) or not patch.strip():
        issues.append("patch must be the non-empty `git diff` text")
    elif len(patch.encode("utf-8", errors="replace")) > PATCH_MAX_BYTES:
        issues.append("patch must be at most 1 MiB")
    category = args.get("category")
    if (
        not isinstance(category, str)
        or len(category) > CATEGORY_MAX_CHARS
        or _CATEGORY.fullmatch(category) is None
    ):
        issues.append(
            "category must be one lower-case word of letters, digits and underscores, "
            f"at most {CATEGORY_MAX_CHARS} characters"
        )
    evidence = args.get("evidence")
    if not isinstance(evidence, list) or not 1 <= len(evidence) <= EVIDENCE_MAX:
        issues.append(f"evidence must hold 1 to {EVIDENCE_MAX} lines")
    elif not all(
        isinstance(line, str) and line.strip() and len(line) <= EVIDENCE_MAX_CHARS
        for line in evidence
    ):
        issues.append(
            f"each evidence line must be non-empty text of at most {EVIDENCE_MAX_CHARS} characters"
        )
    level = args.get("required_level")
    if level != "unknown" and not (type(level) is int and 0 <= level <= LEVEL_MAX):
        issues.append(_LEVEL_ERROR)
    return issues


def _pending_result(decision: Any) -> dict[str, Any]:
    reference = decision.get("reference") if isinstance(decision, dict) else None
    if not isinstance(reference, str) or _REFERENCE.fullmatch(reference) is None:
        reference = None
    named = f" as {reference}" if reference else ""
    text = (
        f"A person must decide this scope{named} before the work continues. The "
        "decision is posted on the ticket and can be answered there, in Slack or in "
        f"the console; the work resumes in a new run. {_PENDING_ENDING}"
    )
    marker = {"outcome": DECISION_PENDING, "decision": reference}
    return {
        "content": [
            {"type": "text", "text": text},
            {"type": "text", "text": json.dumps(marker, separators=(",", ":"))},
        ]
    }


def _proceed_result(payload: dict[str, Any]) -> dict[str, Any]:
    reason = payload.get("reason")
    why = (
        "a person already allowed this scope once"
        if reason == "allowed_once"
        else "this workflow's autonomy policy admits it"
    )
    return {
        "content": [
            {
                "type": "text",
                "text": f"The scope may proceed: {why}. Continue, and publish this change.",
            }
        ]
    }


def scope_handler(
    url: str, token: str, *, on_pending: Callable[[], None] | None = None
) -> ResultHandler:
    """The handler of ``propose_repair_scope``, closed over the route and capability.

    ``on_pending`` runs once the route answers ``decision_pending``: the
    runner passes the approval gate's ``halt_for_questions``, which ends the
    turn before the model's next tool call. ``proceed``, a refusal, a 503, a
    transport failure or an unreadable answer does not halt; every answer
    other than ``proceed`` tells the model not to publish. Calls run one at a
    time.
    """

    single_flight = asyncio.Lock()

    async def propose_repair_scope(args: dict[str, Any]) -> dict[str, Any]:
        async with single_flight:
            return await _propose(args)

    async def _propose(args: dict[str, Any]) -> dict[str, Any]:
        normalized = normalize_scope_args(args)
        issues = scope_input_issues(normalized)
        if issues:
            return _error(scope_bounds_error(issues))
        try:
            status, raw = await _post(
                url,
                token,
                {
                    "patch": normalized["patch"],
                    "category": normalized["category"],
                    "evidence": list(normalized["evidence"]),
                    "required_level": normalized["required_level"],
                },
                timeout=_SCOPE_TIMEOUT_SECONDS,
                limit=_SCOPE_MAX_BYTES,
            )
        except (aiohttp.ClientError, TimeoutError, OSError, _TooLarge) as exc:
            # Never render a transport diagnostic: it can name the endpoint.
            logger.warning("propose_repair_scope transport failure: %s", type(exc).__name__)
            return _error(
                "The scope could not be checked right now. Retry shortly, and do not "
                "publish before it answers proceed."
            )
        try:
            payload = _decode(raw)
        except ValueError:
            payload = None
        if status == 200 and isinstance(payload, dict):
            outcome = payload.get("outcome")
            if outcome == "proceed":
                return _proceed_result(payload)
            if outcome == DECISION_PENDING:
                if on_pending is not None:
                    on_pending()
                return _pending_result(payload.get("decision"))
        if status == 200:
            return _error(
                "The platform's answer could not be read. Retry shortly, and do not "
                "publish before it answers proceed."
            )
        if status == 503:
            return _error(
                "The scope could not be checked right now. Retry shortly, and do not "
                "publish before it answers proceed."
            )
        if status == 409:
            code = _code(payload)
            if code == NOT_GOVERNED_CODE:
                return _error(
                    "No autonomy policy governs this work item any more, so nothing can be "
                    "published from this run. End now with a final message that starts with "
                    "`Could not complete:` and says why."
                )
            if code is not None and _CODE_RE.match(code):
                return _error(f"The scope was refused: {code}. Do not publish.")
            return _error("The scope was refused. Do not publish.")
        return _error(f"The scope was refused (status {status}). Do not publish.")

    return propose_repair_scope
