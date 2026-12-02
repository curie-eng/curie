"""ADR 0297: the card shows the revision a flagged ``cat2`` preparation names.

A source signer route creates an ordinary row, whose V1 receipt echoes no
arguments, so the card reads the revision from the arguments the turn sent.
It is display only; the API judges every acknowledgement against its own
creation snapshot. Same harness as the stored display suite: real Valkey,
the real substrate over a fake Kubernetes client, an in-process fake runner,
and a recording fake at the ``ApprovalClient`` seam. Synthetic values only.
"""

from __future__ import annotations

import asyncio
from typing import Any

from aci_protocol import Final, TextDelta
from curie_internal.approver_ticket import sign_ticket
from nacl.signing import SigningKey

from .test_approval_lifecycle import RoutedBinding, _resolution_route
from .test_approval_stored_display import (
    AWAITING,
    MACHINE,
    POLICY_CHANNEL,
    StoredApprovals,
    card,
    turn,
)

TOOL = "mcp__ledger__post_entry"
REVISION = "doc-rev-7f3a91c2"


def _ticket(*, flagged: bool) -> str:
    tenant = "00000000-0000-4000-8000-000000000001"
    return sign_ticket(
        {
            "version": 2, "purpose": "approval_request", "tenant_id": tenant,
            "agent_id": "00000000-0000-4000-8000-000000000002", "connector": "ledger",
            "tool": "post_entry", "route": "managers", "key_id": "source-example-1",
            "requester": {"tenant_id": tenant, "issuer": "https://idp.example.test",
                          "subject": "SyntheticRequester"},
            "nonce": "A" * 43, "issued_at": 1_700_000_000, "expires_at": 1_700_000_300,
            "arguments_sha256": "0" * 64, "approvers": [], "ai_transcribed": flagged,
            "source_revision": REVISION if flagged else None,
        },
        signing_key=SigningKey(b"\x07" * 32),
    )


def _awaiting(ticket: str) -> list[Any]:
    return [
        TextDelta(text="Requesting sign-off"),
        Final(
            text="Requesting sign-off",
            status=AWAITING,
            approval_summary=MACHINE,
            approval_route="managers",
            approval_gate_kind="policy",
            approval_granted_tool=TOOL,
            approval_granted_arguments={"amount": 2, "approval_ticket": ticket},
        ),
    ]


def _posted_revision(make_harness: Any, ticket: str, thread: str) -> Any:
    async def go() -> Any:
        binding = RoutedBinding({"managers": _resolution_route(POLICY_CHANNEL)})
        async with make_harness(approvals=StoredApprovals(None), binding=binding) as h:
            h.runner.default_script = _awaiting(ticket)
            await h.kernel.process_event(turn("post the entry", thread))
            _, message = card(h)
            return message.interaction.source_revision

    return asyncio.run(go())


def test_a_v1_receipt_card_shows_the_flagged_revision_the_turn_sent(make_harness: Any) -> None:
    assert _posted_revision(make_harness, _ticket(flagged=True), "th-src-flagged") == REVISION


def test_an_unflagged_preparation_card_carries_no_revision(make_harness: Any) -> None:
    assert _posted_revision(make_harness, _ticket(flagged=False), "th-src-plain") is None
