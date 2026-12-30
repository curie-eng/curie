"""ADR 0271 stored-arguments-card scenario for `curie dev identity-e2e -- prove`.

``stored-arguments-card`` (decision 8, required evidence item 6): the card of a
dynamic approval, the requester's pending notice and the API's
``display_summary`` describe the arguments the approval stores, never the
bundle's display template and never the opaque ``approval_ticket``. It reuses
the ``approver-ticket-creation`` setup (``identity_scenarios.TicketScenario``):
the selector registered on the ``ticket-review`` route for
``netpol-probe``/``search_dashboards``, served by a version of examples/weather
whose gate carries a ``summary`` template holding a per-run template marker and
no placeholders.

1. S0: that setup, and real email turns from the approver and the requester,
   which give both humans their canonical principal rows.
2. S1: a ticket for the requester's call, signed in the API pod with the run's
   selector seed, rides the requester's email turn in
   ``[fake:gated-connector-tool netpol-probe search_dashboards {...}]``; the
   runner's gate holds the call and the worker creates one dynamic pending
   approval on the conversation, read from the API's Postgres (the public read
   model carries neither ``selection_mode`` nor ``granted_arguments``).
3. S2: the card and the pending notice as the worker delivered them to the
   email thread, and ``GET /approvals/<id>``'s ``display_summary``.
4. S3, always: the ``TicketScenario`` restore and its verification, the
   selector seed out of the state, and then
   ``identity_scenarios_attestation.require_private_run`` over the whole evidence.

Registered by ``identity_scenarios`` on import. The ticket stays in memory: it
crosses the API pod's exec pipe and the requester's turn, and the evidence
carries only lengths, fingerprints, counts and booleans, never a ticket, key,
token or principal value.
"""

from __future__ import annotations

import json
import time
import uuid
from collections.abc import Iterable, Mapping, Sequence
from typing import Any

import approver_ticket_driver as tickets
import identity_scenarios_attestation as attestation
import identity_scenarios_requester as req_helpers
from identity_e2e import (
    AGENT_LABEL,
    Harness,
    caller_fingerprint,
    epoch,
    principal_header_value,
    ready_pod,
    turn_summary,
)
from identity_scenarios import (
    CLOCK_SKEW_S,
    Evidence,
    TicketScenario,
    check,
    principal_rows_summary,
    require_passed,
    scenario,
    send_summary,
)
from identity_target import HarnessError

SCENARIO = "stored-arguments-card"
LIVE_TOOL = tickets.live_tool(tickets.CONNECTOR, tickets.TOOL)
# The describer's preview bound and truncation notice
# (apps/worker/src/curie_worker/approval_wording.py::describe_approval).
PREVIEW_LIMIT = 2400
TRUNCATION_NOTICE = "… Details exceed this preview; review the original request before approving."
TICKET_PREFIX = "cat1."
# The shortest run of a ticket's characters that counts as showing it.
TICKET_SLICE = 24
_TICKET_LABELS = ("approval_ticket", "approval ticket")
REQUEST_ID_KEYS = ("request_id", "requestId", "request-id")
UNICODE_LINE_SEP = "\u2028"
UNICODE_ZERO_WIDTH = "\u200b"
ESCAPED_UNICODE_TOKENS = (r"\u2028", r"\u200b")
RAW_UNICODE_CHARS = (UNICODE_LINE_SEP, UNICODE_ZERO_WIDTH)
# 450 semicolons take 450 bytes inside the JSON arguments (staying well under
# MAX_GRANT_CHARS=4096 alongside the 1.1 KiB approval_ticket), while expanding
# 6x to 2,700 rendered characters (\u003b) in describe_approval so the preview
# exceeds PREVIEW_LIMIT=2400 and exercises short-first sorting and truncation.
LONG_PAYLOAD_PREFIX_LEN = 100
LONG_PAYLOAD_SEMICOLON_COUNT = 450
RUNNER_CONTAINER = "runner"
RUNNER_COMPONENT_LABEL = "app.kubernetes.io/component=runner-sandbox"
_WORDING_SCRIPT = """
import importlib, json, sys
p = json.load(sys.stdin)
mod = importlib.import_module(p["module"])
print(json.dumps({"text": mod.describe_approval(p["tool"], p["arguments"])}))
"""
# The pending notice is one fixed line when the card follows in the same thread
# (kernel/constants.py ``_IN_THREAD_APPROVAL_NOTICE``), else it carries the
# summary after this marker (kernel/approval.py ``_pause_for_approval``).
IN_THREAD_NOTICE = "Approval requested. See the card below."
AWAITING_NOTICE = "Awaiting approval ({approval_id})"
# (label, who): the turns whose capsules and principal rows the steps need.
CARD_TURNS = (("approver", "approver"), ("requester", "requester"))
SELECTOR_FILE = "approver-selector.json"
APPROVAL_ROWS = (
    "SELECT id::text AS id, conversation_id, status, selection_mode, route, gate_kind, "
    "granted_tool, granted_arguments, selection_key_id, expires_at FROM curie.approvals "
    "WHERE agent_id::text = :a AND conversation_id = :c ORDER BY created_at"
)
POLL_S = 3.0


# --- pure checks --------------------------------------------------------------------


def _shown(value: Any) -> str:
    """A field value fit for a failure message: short, and never ticket-shaped."""

    text = repr(value)
    return "<withheld>" if TICKET_PREFIX in text else text[:60]


def require_clean(text: str, *, template_marker: str, ticket: str) -> None:
    """``text`` shows neither the template marker, nor the ticket, nor a label for it."""

    check(template_marker not in text, "the text carries the bundle's template marker")
    check(TICKET_PREFIX not in text, f"the text carries the {TICKET_PREFIX} ticket prefix")
    width = min(TICKET_SLICE, len(ticket))
    shown = width > 0 and any(
        ticket[start : start + width] in text for start in range(len(ticket) - width + 1)
    )
    check(not shown, f"the text carries {width} consecutive characters of the ticket")
    folded = text.lower()
    check(
        not any(label in folded for label in _TICKET_LABELS),
        "the text carries a label for the ticket field",
    )


def require_stored_text(
    text: str, *, stored_marker: str, template_marker: str, ticket: str
) -> dict[str, Any]:
    """``text`` shows the stored marker and nothing :func:`require_clean` refuses."""

    check(isinstance(text, str), "the text is not a string")
    check(stored_marker in text, "the text does not carry the stored argument marker")
    require_clean(text, template_marker=template_marker, ticket=ticket)
    return {"length": len(text), "stored_marker": True}


def stored_card_arguments(*, tag: str, stored_marker: str) -> dict[str, Any]:
    """Call arguments proving PR #6031: 3 request-id spellings, unicode escapes and >2400 cap."""

    return {
        "query": stored_marker,
        "request_id": f"req-snake-{tag}",
        "requestId": f"req-camel-{tag}",
        "request-id": f"req-kebab-{tag}",
        "unicode_note": f"u-{tag}-{UNICODE_LINE_SEP}-{UNICODE_ZERO_WIDTH}",
        "long_payload": ("L" * LONG_PAYLOAD_PREFIX_LEN) + (";" * LONG_PAYLOAD_SEMICOLON_COUNT),
    }


def request_id_values(arguments: Mapping[str, Any]) -> dict[str, str]:
    """The three request-id spellings present in ``arguments``."""

    return {key: str(arguments[key]) for key in REQUEST_ID_KEYS if key in arguments}


def require_dynamic_row(
    row: Mapping[str, Any],
    *,
    tool: str,
    stored_marker: str,
    request_ids: Mapping[str, str] | None = None,
) -> dict[str, Any]:
    """A pending dynamic approval granting ``tool`` over the stored marker and a ticket.

    Returns the row id, its selection mode and the ticket's fingerprint only.
    """

    mode = row.get("selection_mode")
    check(mode == "dynamic", f"the approval's selection_mode is {_shown(mode)}, not dynamic")
    status = row.get("status")
    check(status == "pending", f"the approval's status is {_shown(status)}, not pending")
    granted = row.get("granted_tool")
    check(granted == tool, f"the approval's granted_tool is {_shown(granted)}, not {tool}")
    arguments = row.get("granted_arguments")
    check(
        isinstance(arguments, Mapping),
        f"the approval's granted_arguments is a {type(arguments).__name__}, not an object",
    )
    assert isinstance(arguments, Mapping)
    check(
        arguments.get("query") == stored_marker,
        "the approval's granted_arguments query is not the stored marker",
    )
    for key, expected in (request_ids or {}).items():
        check(
            arguments.get(key) == expected,
            f"the approval's granted_arguments {key} does not match the request id",
        )
    ticket = arguments.get("approval_ticket")
    check(isinstance(ticket, str), "the approval's granted_arguments carry no approval_ticket text")
    assert isinstance(ticket, str)
    check(
        ticket.startswith(TICKET_PREFIX),
        f"the approval's granted_arguments approval_ticket is not a {TICKET_PREFIX} ticket",
    )
    return {
        "id": row.get("id"),
        "selection_mode": mode,
        "ticket_fingerprint": caller_fingerprint(ticket),
    }


def require_bounded_preview(text: str, limit: int) -> int:
    """``text`` is at most ``limit`` plus the truncation notice; returns its length."""

    check(isinstance(text, str), "the preview is not a string")
    bound = limit + len(TRUNCATION_NOTICE)
    check(len(text) <= bound, f"the preview is {len(text)} characters, over its bound of {bound}")
    return len(text)


def require_hardened_preview(
    text: str,
    *,
    stored_marker: str,
    template_marker: str,
    ticket: str,
    request_ids: Sequence[str],
    unicode_marker: str | None = None,
    expect_truncated: bool = False,
) -> dict[str, Any]:
    """Check stored-marker, request IDs, Unicode escaping and short-first truncation order."""

    require_stored_text(
        text, stored_marker=stored_marker, template_marker=template_marker, ticket=ticket
    )
    length = require_bounded_preview(text, PREVIEW_LIMIT)
    for rid in request_ids:
        expected = f'Request id: "{rid}"'
        check(expected in text, f"the preview is missing {expected}")
    for raw_char in RAW_UNICODE_CHARS:
        check(raw_char not in text, "the preview contains unescaped control/separator Unicode")
    for escaped in ESCAPED_UNICODE_TOKENS:
        check(escaped in text, f"the preview does not escape Unicode sequence {escaped}")
    if unicode_marker is not None:
        check(unicode_marker in text, "the preview dropped the short unicode_note field")
    if expect_truncated:
        expected_len = PREVIEW_LIMIT + len(TRUNCATION_NOTICE)
        check(
            length == expected_len and text.endswith(TRUNCATION_NOTICE),
            f"the preview was not truncated cleanly at {expected_len} characters (got {length})",
        )
    return {
        "length": length,
        "stored_marker": True,
        "request_ids_count": len(request_ids),
        "unicode_escaped": True,
        "raw_unicode_absent": True,
        "truncated": text.endswith(TRUNCATION_NOTICE),
    }


def single_dynamic(
    rows: Iterable[Mapping[str, Any]], *, conversation_id: str, tool: str
) -> dict[str, Any]:
    """The one approval on ``conversation_id`` granting ``tool``; zero or several fail."""

    found = [
        dict(row)
        for row in rows
        if row.get("conversation_id") == conversation_id and row.get("granted_tool") == tool
    ]
    check(
        len(found) == 1,
        f"{len(found)} approvals on the conversation grant {tool}, expected exactly one "
        f"(ids {[row.get('id') for row in found]})",
    )
    return found[0]


def delivered_card(replies: Sequence[Mapping[str, Any]], approval_id: str) -> dict[str, Any] | None:
    """The card for ``approval_id`` among reply events: its text, prompt and event."""

    for reply in replies:
        raw_event = reply.get("event")
        event: Mapping[str, Any] = raw_event if isinstance(raw_event, Mapping) else {}
        raw_message = event.get("message")
        message: Mapping[str, Any] = raw_message if isinstance(raw_message, Mapping) else {}
        interaction = message.get("interaction")
        if (
            isinstance(interaction, Mapping)
            and interaction.get("kind") == "confirm"
            and str(interaction.get("id")) == approval_id
        ):
            return {
                "text": message.get("text"),
                "prompt": interaction.get("prompt"),
                "event": event,
            }
    return None


def pending_notice(replies: Sequence[Mapping[str, Any]], approval_id: str) -> dict[str, Any] | None:
    """The last delivered pending notice for ``approval_id``, with its form, or None.

    ``awaiting`` carries the summary; ``in_thread`` is the fixed line above a
    card that follows in the same thread, so the card carries the summary.
    """

    awaiting = AWAITING_NOTICE.format(approval_id=approval_id)
    found = None
    for reply in replies:
        raw_event = reply.get("event")
        event: Mapping[str, Any] = raw_event if isinstance(raw_event, Mapping) else {}
        text = event.get("text")
        if not isinstance(text, str):
            continue
        if awaiting in text:
            found = {"form": "awaiting", "text": text}
        elif IN_THREAD_NOTICE in text:
            found = {"form": "in_thread", "text": text}
    return found


def require_notice(
    notice: Mapping[str, Any],
    *,
    stored_marker: str,
    template_marker: str,
    ticket: str,
    request_ids: Sequence[str] = (),
    unicode_marker: str | None = None,
    expect_truncated: bool = False,
) -> dict[str, Any]:
    """A summary-bearing notice must show the stored marker; any notice must stay clean."""

    text = str(notice["text"])
    marks = {"template_marker": template_marker, "ticket": ticket}
    if notice["form"] == "awaiting":
        if request_ids or unicode_marker is not None or expect_truncated:
            result = require_hardened_preview(
                text,
                stored_marker=stored_marker,
                request_ids=request_ids,
                unicode_marker=unicode_marker,
                expect_truncated=expect_truncated,
                **marks,
            )
        else:
            result = require_stored_text(text, stored_marker=stored_marker, **marks)
        return {"form": "awaiting", **result}
    require_clean(text, **marks)
    for raw_char in RAW_UNICODE_CHARS:
        check(raw_char not in text, "the in-thread notice contains unescaped Unicode")
    return {"form": "in_thread", "length": len(text), "stored_marker": stored_marker in text}


def gated_directive(arguments: Mapping[str, Any]) -> str:
    """The fake model's directive that trips the runner's gate on the registered pair."""

    payload = json.dumps(dict(arguments))
    return f"[fake:gated-connector-tool {tickets.CONNECTOR} {tickets.TOOL} {payload}]"


# --- install reads ------------------------------------------------------------------


def approval_rows(harness: Harness, agent_id: str, conversation: str) -> list[dict[str, Any]]:
    """The conversation's stored approvals, read in the API pod. Held in memory only."""

    rows = []
    for row in harness.target.sql((APPROVAL_ROWS, {"a": agent_id, "c": conversation}))[0]:
        item = dict(row)
        if isinstance(item.get("granted_arguments"), str):
            try:
                item["granted_arguments"] = json.loads(item["granted_arguments"])
            except ValueError:
                pass
        rows.append(item)
    return rows


def stored_tickets(rows: Iterable[Mapping[str, Any]]) -> list[Any]:
    """The ``approval_ticket`` each row's ``granted_arguments`` stores, to hold as private."""

    return [
        arguments.get("approval_ticket")
        for arguments in (row.get("granted_arguments") for row in rows)
        if isinstance(arguments, Mapping)
    ]


def await_rows(
    harness: Harness, agent_id: str, conversation: str, wait: float
) -> list[dict[str, Any]]:
    """The conversation's approvals once one grants the pair, or when ``wait`` runs out."""

    deadline = time.monotonic() + wait
    while True:
        rows = approval_rows(harness, agent_id, conversation)
        if any(row.get("granted_tool") == LIVE_TOOL for row in rows) or (
            time.monotonic() > deadline
        ):
            return rows
        time.sleep(POLL_S)


def raw_replies(
    harness: Harness, name: str, since: float, conversation: str | None = None
) -> list[dict[str, Any]]:
    """Reply events without the 2,000-char ``REPLY_TEXT_LIMIT`` truncation used in summaries."""

    label = harness.agent_entry(name)["label"]
    out = []
    for record in harness.records():
        if record.get("type") != "reply" or record.get("label") != label:
            continue
        event = record.get("event") or {}
        target = event.get("target") if isinstance(event, dict) else None
        if conversation is not None and (
            not isinstance(target, dict) or target.get("conversation_id") != conversation
        ):
            continue
        at = str(record.get("at", ""))
        if epoch(at) >= since:
            out.append({"at": at, "status": record.get("status"), "event": event})
    return out


def await_raw_delivery(
    harness: Harness, agent: str, conversation: str, since: float, approval_id: str, wait: float
) -> list[dict[str, Any]]:
    """Wait for card and pending notice, returning un-truncated reply events."""

    deadline = time.monotonic() + wait
    while True:
        replies = raw_replies(harness, agent, since, conversation)
        if (
            delivered_card(replies, approval_id) is not None
            and pending_notice(replies, approval_id) is not None
        ) or time.monotonic() > deadline:
            return replies
        time.sleep(POLL_S)


def await_delivery(
    harness: Harness, agent: str, conversation: str, since: float, approval_id: str, wait: float
) -> list[dict[str, Any]]:
    """The thread's reply events once the card and a pending notice arrived, or at ``wait``."""

    deadline = time.monotonic() + wait
    while True:
        replies = harness.replies(agent, since, conversation)
        if (
            delivered_card(replies, approval_id) is not None
            and pending_notice(replies, approval_id) is not None
        ) or time.monotonic() > deadline:
            return replies
        time.sleep(POLL_S)


def find_runner_pod(harness: Harness, agent: str) -> str:
    """Return a ready runner pod serving ``agent`` (or a pool runner pod in the release)."""

    base = f"app.kubernetes.io/instance={harness.target.release},{RUNNER_COMPONENT_LABEL}"
    for selector in (f"{base},{AGENT_LABEL}={agent}", base):
        items = harness.target.kubectl_json("get", "pod", "-l", selector)["items"]
        pod = ready_pod(items)
        if pod is not None:
            return pod
    raise HarnessError(f"no ready runner pod found for release {harness.target.release}")


def describe_in_pods(
    harness: Harness, agent: str, *, tool: str, arguments: Mapping[str, Any]
) -> dict[str, str]:
    """Run ``describe_approval`` inside the live API, worker and runner containers."""

    api_out = harness.target.pod_python(
        _WORDING_SCRIPT,
        {"module": "curie_api.approval_wording", "tool": tool, "arguments": dict(arguments)},
    )
    worker_out = harness.target.worker_python(
        _WORDING_SCRIPT,
        {"module": "curie_worker.approval_wording", "tool": tool, "arguments": dict(arguments)},
    )
    runner_pod = find_runner_pod(harness, agent)
    runner_out = harness.target.exec_python(
        runner_pod,
        RUNNER_CONTAINER,
        _WORDING_SCRIPT,
        {"module": "curie_runner.approval_wording", "tool": tool, "arguments": dict(arguments)},
    )
    return {
        "api": str(api_out["text"]),
        "worker": str(worker_out["text"]),
        "runner": str(runner_out["text"]),
    }


def _fingerprinted(result: Mapping[str, Any], text: str) -> dict[str, Any]:
    return {**result, "fingerprint": caller_fingerprint(text)}


# --- stored-arguments-card ----------------------------------------------------------


@scenario(SCENARIO)
def stored_arguments_card(harness: Harness, args: Any, evidence: Evidence) -> None:
    """ADR 0271 decision 8, required evidence item 6, on the approver-ticket-creation setup.

    The agent, ``--sender`` (requester), ``--second-sender`` (selected
    approver) and the bundle prerequisites are ``approver-ticket-creation``'s.
    """

    run = TicketScenario(harness, args, evidence)
    humans = [{**human, "tenant_id": run.tenant_id} for human in (run.requester, run.approver)]
    # Every private value is held as soon as the run has it, so finish() scrubs
    # it out of the evidence even when the run stops before S3.
    evidence.hold_private(
        attestation.private_values(
            [human["subject"] for human in humans],
            [principal_header_value(human) for human in humans],
        )
    )
    tag = uuid.uuid4().hex[:12]
    stored_marker = f"stored-card-{tag}"
    template_marker = f"template-card-{uuid.uuid4().hex[:12]}"
    template = f"identity-e2e bundle display {template_marker}"
    evidence.data.update(
        agent=run.agent,
        requester=run.senders["requester"],
        approver=run.senders["approver"],
        connector=tickets.CONNECTOR,
        tool=LIVE_TOOL,
        route=tickets.TICKET_ROUTE,
        stored_marker=stored_marker,
        template_marker=template_marker,
    )
    wait = float(args.wait)
    state: dict[str, Any] = {}
    # The ticket lives only in this frame.
    secret: dict[str, str] = {}
    arguments = stored_card_arguments(tag=tag, stored_marker=stored_marker)
    request_ids = request_id_values(arguments)
    unicode_marker = f"u-{tag}-"
    try:
        with evidence.step(
            "S0",
            f"the approver-ticket-creation setup, with the served gate's summary template "
            f"holding the template marker; the selector registered on {tickets.TICKET_ROUTE}; "
            "the approver's and requester's canonical principal rows",
        ) as seen:
            run.prepare()
            evidence.hold_private([run.key.get("seed_hex")])
            run.install(summary=template)
            run.send_turns(CARD_TURNS)
            setup = evidence.data.get("setup") or {}
            seen.update(
                key_id=run.key.get("key_id"),
                gated_version=setup.get("gated_version"),
                serving_versions=setup.get("serving_versions"),
            )
            with harness.api() as api:
                _, _, stored = run.configuration(api)
            registered = (stored.get(tickets.TICKET_ROUTE) or {}).get("approver_ticket") or {}
            seen["registration"] = {
                key: registered.get(key) for key in ("connector", "tool", "key_id")
            }
            check(
                registered.get("key_id") == run.key["key_id"],
                f"the run's selector is not registered on {tickets.TICKET_ROUTE}",
            )
            rows = run.drive(
                "principal",
                tenant_id=run.tenant_id,
                issuer=run.requester["issuer"],
                subject=run.requester["subject"],
            )["rows"]
            seen["requester_principal"] = principal_rows_summary(rows)
            check(
                seen["requester_principal"]["active_human"],
                f"{run.senders['requester']} has no active human principals row after their turn",
            )
        require_passed(evidence)

        with evidence.step(
            "S1",
            f"a ticket signed in the API pod rides the requester's call; the runner's gate "
            f"holds {LIVE_TOOL} and the worker creates one dynamic pending approval over the "
            "stored marker, request IDs, escaped Unicode, long payload and the ticket",
        ) as seen:
            facts = run.turns["requester"]["capsule_facts"]
            scope = facts.get("scope") or {}
            signed = run.drive(
                "sign",
                key={"seed_hex": run.key["seed_hex"], "key_id": run.key["key_id"]},
                tenant_id=scope.get("tenant_id"),
                agent_id=scope.get("agent_id"),
                requester=facts.get("canonical"),
                approvers=[run.approver],
                registered={
                    "connector": tickets.CONNECTOR,
                    "tool": tickets.TOOL,
                    "route": tickets.TICKET_ROUTE,
                },
                arguments=arguments,
            )
            secret["ticket"] = str(signed["ticket"])
            evidence.hold_private([secret["ticket"]])
            seen["ticket"] = {
                "fingerprint": caller_fingerprint(secret["ticket"]),
                "length": len(secret["ticket"]),
                "issued_at": signed.get("issued_at"),
                "expires_at": signed.get("expires_at"),
            }
            call = {**arguments, "approval_ticket": secret["ticket"]}
            sent = harness.send(
                run.agent,
                run.senders["requester"],
                f"{SCENARIO} S1 {tag} {gated_directive(call)}",
            )
            seen["send"] = send_summary(sent)
            check(
                sent.get("http_status") == 200,
                f"the email turn answered {sent.get('http_status')}",
            )
            conversation = str(sent["conversation_id"])
            since = float(sent["sent_at"]) - CLOCK_SKEW_S
            rows = await_rows(harness, run.agent_id, conversation, wait)
            evidence.hold_private(stored_tickets(rows))
            seen["rows_on_conversation"] = len(rows)
            if not any(row.get("granted_tool") == LIVE_TOOL for row in rows):
                turn = turn_summary(harness.replies(run.agent, since, conversation))
                seen["turn"] = {"completed": turn["completed"], "outcome": turn["outcome"]}
            row = single_dynamic(rows, conversation_id=conversation, tool=LIVE_TOOL)
            judged = require_dynamic_row(
                row, tool=LIVE_TOOL, stored_marker=stored_marker, request_ids=request_ids
            )
            seen["approval"] = {
                **judged,
                "route": row.get("route"),
                "gate_kind": row.get("gate_kind"),
                "selection_key_matches": row.get("selection_key_id") == run.key["key_id"],
                "expires_at": row.get("expires_at"),
            }
            check(
                judged["ticket_fingerprint"] == seen["ticket"]["fingerprint"],
                "the stored ticket is not the one the requester's call carried",
            )
            state.update(
                approval_id=str(judged["id"]),
                conversation=conversation,
                since=since,
                expires_at=row.get("expires_at"),
            )
        require_passed(evidence)

        with evidence.step(
            "S2",
            "the card, pending notice, GET /approvals/<id> display_summary, and live API/worker/"
            "runner describe_approval outputs show request IDs, escaped Unicode, and short-first "
            "truncation within the preview bound without leaking the template marker or ticket",
        ) as seen:
            approval_id = state["approval_id"]
            rid_list = list(request_ids.values())
            replies = await_raw_delivery(
                harness, run.agent, state["conversation"], state["since"], approval_id, wait
            )
            summarized = harness.replies(run.agent, state["since"], state["conversation"])
            delivery = req_helpers.approval_card(summarized, approval_id) or {}
            seen["card_delivery"] = {key: delivery.get(key) for key in ("at", "event")}
            card = delivered_card(replies, approval_id)
            check(card is not None, f"no card for approval {approval_id} reached the email thread")
            assert card is not None
            text, prompt = card["text"], card["prompt"]
            check(
                isinstance(text, str) and isinstance(prompt, str),
                "the card carries no text or no prompt",
            )
            assert isinstance(text, str) and isinstance(prompt, str)
            seen["card"] = {
                "text": _fingerprinted(
                    require_hardened_preview(
                        text,
                        stored_marker=stored_marker,
                        template_marker=template_marker,
                        ticket=secret["ticket"],
                        request_ids=rid_list,
                        unicode_marker=unicode_marker,
                        expect_truncated=True,
                    ),
                    text,
                ),
                "prompt": _fingerprinted(
                    require_hardened_preview(
                        prompt,
                        stored_marker=stored_marker,
                        template_marker=template_marker,
                        ticket=secret["ticket"],
                        request_ids=rid_list,
                        unicode_marker=unicode_marker,
                        expect_truncated=True,
                    ),
                    prompt,
                ),
            }
            require_clean(
                json.dumps(card["event"], ensure_ascii=False),
                template_marker=template_marker,
                ticket=secret["ticket"],
            )
            seen["card"]["whole_event_clean"] = True
            notice = pending_notice(replies, approval_id)
            check(notice is not None, f"no pending notice for {approval_id} reached the thread")
            assert notice is not None
            seen["notice"] = _fingerprinted(
                require_notice(
                    notice,
                    stored_marker=stored_marker,
                    template_marker=template_marker,
                    ticket=secret["ticket"],
                    request_ids=rid_list,
                    unicode_marker=unicode_marker,
                    expect_truncated=True,
                ),
                str(notice["text"]),
            )
            with harness.api() as api:
                status, public = api.call("GET", f"/approvals/{approval_id}")
            check(
                status == 200 and isinstance(public, dict),
                f"GET /approvals/{approval_id} answered {status}",
            )
            assert isinstance(public, dict)
            display = public.get("display_summary")
            check(isinstance(display, str), "the approval has no display_summary")
            assert isinstance(display, str)
            seen["display_summary"] = {
                **_fingerprinted(
                    require_hardened_preview(
                        display,
                        stored_marker=stored_marker,
                        template_marker=template_marker,
                        ticket=secret["ticket"],
                        request_ids=rid_list,
                        unicode_marker=unicode_marker,
                        expect_truncated=True,
                    ),
                    display,
                ),
                "limit": PREVIEW_LIMIT,
            }
            pod_texts = describe_in_pods(harness, run.agent, tool=LIVE_TOOL, arguments=call)
            seen["wording_parity"] = {
                "card_text_equals_display_summary": text == display,
                "card_prompt_equals_display_summary": prompt == display,
                "api_equals_display_summary": pod_texts["api"] == display,
                "worker_equals_display_summary": pod_texts["worker"] == display,
                "runner_equals_display_summary": pod_texts["runner"] == display,
            }
            check(
                all(seen["wording_parity"].values()),
                "approval wording differs across card, API display_summary, API, worker or runner",
            )
    finally:
        private = attestation.private_values(
            [human["subject"] for human in humans],
            [principal_header_value(human) for human in humans],
            secret.get("ticket"),
            run.key.get("seed_hex"),
        )
        evidence.hold_private(private)
        secret.clear()
        try:
            restore_step(harness, evidence, run, state, private)
        finally:
            private.clear()


def restore_step(
    harness: Harness,
    evidence: Evidence,
    run: TicketScenario,
    state: Mapping[str, Any],
    secrets: Sequence[str],
) -> None:
    """S3: the ``TicketScenario`` restore, the selector seed removed, then the privacy guard.

    ``secrets`` are every private value the run held: the humans' subjects and
    principal header values, the ticket and the selector seed. The whole
    evidence, this step's included, must carry none of them and no
    principal-shaped object or token envelope.
    """

    with evidence.step(
        "S3",
        "restore: the registration, flag, deployments, routes and approver role put back "
        "and verified as approver-ticket-creation does, and the selector seed removed; the "
        "evidence carries no ticket, key, token or principal value",
    ) as seen:
        run.restore()
        report = evidence.data.get("restore") or {}
        done = list(report.get("done") or [])
        seen["done"] = [item.get("action") for item in done]
        seen["verified"] = next(
            (item.get("result") for item in done if item.get("action") == "verify"), None
        )
        seen["failed"] = list(report.get("failed") or [])
        seed = harness.state.directory / SELECTOR_FILE
        seed.unlink(missing_ok=True)
        seen["selector_seed_removed"] = not seed.exists()
        if state.get("approval_id"):
            seen["left"] = (
                f"approval {state['approval_id']} stays pending until it expires at "
                f"{state.get('expires_at')}; its expiry resumes the paused conversation on "
                "the restored deployment"
            )
        failed = seen["failed"]
        attestation.require_private_run(
            evidence,
            seen,
            secrets=secrets,
            failure="restore incomplete: "
            + "; ".join(f"{item.get('action')}: {item.get('error')}" for item in failed)
            if failed
            else None,
        )
