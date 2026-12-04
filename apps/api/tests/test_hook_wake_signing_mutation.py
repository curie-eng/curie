"""Regression tests for the ADR 0274 wake signing module's exact behaviours.

Pure: no database, Valkey, network or app. Each test pins one observable
detail the sibling unit tests leave open: the refusal message, the exact
framing bytes of the signed material (including how a non-ASCII context is
escaped) and the missing-header refusal of ``verify``.
"""

from __future__ import annotations

from typing import Any

import pytest
from curie_api import hook_wake_signing

AGENT = "00000000-0000-4000-8000-000000000001"
HOOK = "queue-ready"
INSTALLATION_KEY = "example-installation-signing-key"


@pytest.mark.parametrize("generation", [0, -1, True, False, 2**63, 1.0, "1", None])
def test_derive_key_refusal_message_is_exact(generation: Any) -> None:
    with pytest.raises(ValueError) as excinfo:
        hook_wake_signing.derive_key(
            INSTALLATION_KEY, agent_id=AGENT, hook=HOOK, generation=generation
        )
    assert str(excinfo.value) == "wake key generation is out of range"
    assert excinfo.value.args == ("wake key generation is out of range",)


def test_material_frames_the_compact_context_with_exact_bytes() -> None:
    material = hook_wake_signing.material(
        timestamp="1794000000",
        delivery_id="example-delivery",
        agent_id=AGENT,
        hook=HOOK,
        body=b"{}",
    )
    assert material == (
        b"curie.hook.wake.v1\n"
        b"1794000000.example-delivery.54:"
        b'["00000000-0000-4000-8000-000000000001","queue-ready"]'
        b"{}"
    )
    # The context is compact JSON: no space follows the comma, and the length
    # prefix counts the ASCII-encoded context, not the raw hook spelling.
    context = material[material.index(b"[") : material.index(b"{}")]
    assert b" " not in context
    assert material.startswith(b"curie.hook.wake.v1\n1794000000.example-delivery.54:")
    assert b'"queue-ready"' in material


def test_material_escapes_a_non_ascii_context_to_ascii() -> None:
    hook = "caf\u00e9-ready"
    material = hook_wake_signing.material(
        timestamp="1794000000",
        delivery_id="example-delivery",
        agent_id=AGENT,
        hook=hook,
        body=b"{}",
    )
    expected_context = b'["00000000-0000-4000-8000-000000000001","caf\\u00e9-ready"]'
    assert material == (
        b"curie.hook.wake.v1\n1794000000.example-delivery.58:" + expected_context + b"{}"
    )
    # The whole material is ASCII: the non-ASCII character is escaped, never
    # carried as raw UTF-8 bytes.
    assert material.decode("ascii")
    assert "\u00e9".encode("utf-8") not in material
    assert b"\\u00e9" in material


@pytest.mark.parametrize(
    "headers",
    [
        {"timestamp": None, "delivery_id": "example-delivery", "header": "sha256=" + "0" * 64},
        {"timestamp": "1794000000", "delivery_id": None, "header": "sha256=" + "0" * 64},
        {"timestamp": "1794000000", "delivery_id": "example-delivery", "header": None},
        {"timestamp": None, "delivery_id": None, "header": None},
    ],
    ids=["timestamp", "delivery_id", "header", "all"],
)
def test_verify_refuses_any_missing_header_alone(headers: dict[str, Any]) -> None:
    assert (
        hook_wake_signing.verify(
            INSTALLATION_KEY,
            timestamp=headers["timestamp"],
            delivery_id=headers["delivery_id"],
            agent_id=AGENT,
            hook=HOOK,
            body=b"{}",
            header=headers["header"],
            now=1794000000.0,
        )
        is False
    )
