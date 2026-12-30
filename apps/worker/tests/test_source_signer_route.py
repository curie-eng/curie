"""ADR 0297: a route carrying a ``source_ticket_signer`` is bound like any explicit-users route.

The API evaluates the signer; the worker only derives the card target and must
not read the key as an unknown, authority-ambiguous one.
"""

from __future__ import annotations

from typing import Any

from curie_worker.kernel.approval import _parse_approval_targets

SIGNER = {
    "connector": "ledger",
    "tool": "post_entry",
    "key_id": "source-example-1",
    "public_key": "Gb9ECWmEzf6FQbrBZ9w7lshQhqowtrbLDFw4rXAxZuE",
}


def _route(**extra: Any) -> dict[str, Any]:
    return {
        "resolution": {"kind": "slack", "address": "C0EXAMPLE1"},
        "approvers": {"users": ["U0EXAMPLEA"]},
        **extra,
    }


def test_a_source_signer_route_routes_its_card_to_the_resolution() -> None:
    assert _parse_approval_targets(_route(source_ticket_signer=SIGNER)) == (
        ("slack", "C0EXAMPLE1"),
        None,
    )


def test_an_unknown_route_key_is_still_refused() -> None:
    assert _parse_approval_targets(_route(source_ticket_signers=SIGNER)) is None
