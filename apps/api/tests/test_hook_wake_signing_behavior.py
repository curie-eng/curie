"""Independent unit tests of ``curie_api.hook_wake_signing``.

Pure module, no app, database, Valkey or network. Every expected value here is
recomputed from the documented contract with ``hashlib``/``hmac`` or pinned
literally, so the tests do not depend on the implementation's own helpers.
"""

from __future__ import annotations

import base64
import hashlib
import hmac
import json
import math
import re
from typing import Any

import pytest
from curie_api import hook_wake_signing

AGENT = "00000000-0000-4000-8000-000000000001"
API_KEY = "example-installation-signing-key"
HOOK = "queue-ready"
TIMESTAMP = "1794000000"
DELIVERY = "example-delivery-001"


def _b64url(raw: bytes) -> str:
    return base64.urlsafe_b64encode(raw).rstrip(b"=").decode("ascii")


def _ref_derived_key(api_key: str, agent_id: str, hook: str, generation: int) -> str:
    message = f"curie.hook.wake.key.v1:{agent_id}:{hook}:{generation}".encode()
    return _b64url(hmac.new(api_key.encode("utf-8"), message, hashlib.sha256).digest())


def _ref_context(agent_id: str, hook: str) -> bytes:
    return json.dumps([agent_id, hook], ensure_ascii=True, separators=(",", ":")).encode("ascii")


def _ref_material(timestamp: str, delivery_id: str, agent_id: str, hook: str, body: bytes) -> bytes:
    context = _ref_context(agent_id, hook)
    return (
        b"curie.hook.wake.v1\n"
        + f"{timestamp}.{delivery_id}.{len(context)}:".encode("ascii")
        + context
        + body
    )


def _ref_signature(key: str, material: bytes) -> str:
    return "sha256=" + hmac.new(key.encode("utf-8"), material, hashlib.sha256).hexdigest()


def _ref_scope(api_key: str) -> str:
    return hmac.new(
        api_key.encode("utf-8"), b"curie.hook.wake.scope.v1", hashlib.sha256
    ).hexdigest()


def _ref_ttl(timestamp: str, now: float) -> int:
    return max(1, math.floor(int(timestamp) + 300 - now) + 1) + 30


GOOD_SIGNATURE = "sha256=" + "a" * 64


def test_constants_pin_the_wire_contract() -> None:
    assert hook_wake_signing.WAKE_PREFIX == b"curie.hook.wake.v1"
    assert hook_wake_signing.KEY_LABEL == "curie.hook.wake.key.v1"
    assert hook_wake_signing.SCOPE_LABEL == b"curie.hook.wake.scope.v1"
    assert hook_wake_signing.DEDUPE_NAMESPACE == "curie:hook-wake:v1"
    assert hook_wake_signing.MAX_GENERATION == 2**63 - 1
    assert hook_wake_signing.TOLERANCE_S == 300
    assert hook_wake_signing.DEDUPE_CLOCK_SKEW_MARGIN_S == 30
    assert hook_wake_signing.MAX_BODY == b"{}"
    assert len(hook_wake_signing.MAX_BODY) == 2


def test_canonical_agent_id_returns_the_one_canonical_spelling() -> None:
    lettered = "abcdef00-0000-4000-8000-000000000001"
    assert hook_wake_signing.canonical_agent_id(AGENT) == AGENT
    assert hook_wake_signing.canonical_agent_id(lettered) == lettered
    assert hook_wake_signing.canonical_agent_id("00000000-0000-0000-0000-000000000000") == (
        "00000000-0000-0000-0000-000000000000"
    )


@pytest.mark.parametrize(
    "raw",
    [
        "ABCDEF00-0000-4000-8000-000000000001",
        "Abcdef00-0000-4000-8000-000000000001",
        "00000000-0000-4000-8000-00000000000A",
        "{" + AGENT + "}",
        AGENT.replace("-", ""),
        "urn:uuid:" + AGENT,
        " " + AGENT,
        AGENT + "\n",
        AGENT[:-1],
        AGENT + "0",
        "",
        "not-a-uuid",
        "zzzzzzzz-0000-4000-8000-000000000001",
        "00000000-0000-4000-8000-00000000000g",
    ],
)
def test_canonical_agent_id_refuses_every_other_spelling(raw: str) -> None:
    assert hook_wake_signing.canonical_agent_id(raw) is None


@pytest.mark.parametrize("generation", [1, 2, 2**31, 2**63 - 1])
def test_derive_key_accepts_the_contract_range(generation: int) -> None:
    key = hook_wake_signing.derive_key(API_KEY, agent_id=AGENT, hook=HOOK, generation=generation)
    assert key == _ref_derived_key(API_KEY, AGENT, HOOK, generation)
    assert re.fullmatch(r"[A-Za-z0-9_-]+", key) is not None
    assert "=" not in key


@pytest.mark.parametrize("generation", [0, -1, True, False, 2**63, 2**63 + 1, 1.0, "1", None])
def test_derive_key_refuses_out_of_range_or_non_int_generation(generation: Any) -> None:
    with pytest.raises(ValueError, match=r"^wake key generation is out of range$"):
        hook_wake_signing.derive_key(API_KEY, agent_id=AGENT, hook=HOOK, generation=generation)


def test_derive_key_changes_with_every_signed_component() -> None:
    base = _ref_derived_key(API_KEY, AGENT, HOOK, 1)
    variants = {
        _ref_derived_key("another-installation-key", AGENT, HOOK, 1),
        _ref_derived_key(API_KEY, "00000000-0000-4000-8000-000000000002", HOOK, 1),
        _ref_derived_key(API_KEY, AGENT, "another-queue", 1),
        _ref_derived_key(API_KEY, AGENT, HOOK, 2),
    }
    assert base not in variants
    assert len(variants) == 4


def test_material_is_the_documented_framing() -> None:
    expected = _ref_material(TIMESTAMP, DELIVERY, AGENT, HOOK, b"{}")
    actual = hook_wake_signing.material(
        timestamp=TIMESTAMP, delivery_id=DELIVERY, agent_id=AGENT, hook=HOOK, body=b"{}"
    )
    assert actual == expected
    assert actual.startswith(b"curie.hook.wake.v1\n")
    context = _ref_context(AGENT, HOOK)
    assert actual == (
        b"curie.hook.wake.v1\n"
        + f"{TIMESTAMP}.{DELIVERY}.{len(context)}:".encode("ascii")
        + context
        + b"{}"
    )
    assert not actual.endswith(b"\n")
    assert actual.endswith(b"]{}")


def test_material_counts_the_ascii_escaped_context_length() -> None:
    hook = "café-queue"
    agent = "00000000-0000-4000-8000-000000000001"
    context = _ref_context(agent, hook)
    # ensure_ascii escaping makes the context longer than the raw UTF-8 form.
    assert b"\\u00e9" in context
    assert len(context) != len(
        json.dumps([agent, hook], ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    )
    actual = hook_wake_signing.material(
        timestamp="001794000000",
        delivery_id="x",
        agent_id=agent,
        hook=hook,
        body=b"\xff\x00",
    )
    assert actual == _ref_material("001794000000", "x", agent, hook, b"\xff\x00")
    assert f".{len(context)}:".encode("ascii") in actual
    # The framed prefix and JSON context stay pure ASCII; only the body is raw.
    assert (
        actual[: len(actual) - 2]
        .decode("ascii")
        .endswith(f".{len(context)}:{context.decode('ascii')}")
    )


def test_material_separators_are_compact_and_body_is_verbatim() -> None:
    actual = hook_wake_signing.material(
        timestamp=TIMESTAMP, delivery_id=DELIVERY, agent_id=AGENT, hook=HOOK, body=b"{ }"
    )
    assert _ref_context(AGENT, HOOK) == (f'["{AGENT}","{HOOK}"]'.encode("ascii"))
    assert b", " not in actual
    assert b'": "' not in actual
    assert actual.endswith(b"{ }")
    assert actual != hook_wake_signing.material(
        timestamp=TIMESTAMP, delivery_id=DELIVERY, agent_id=AGENT, hook=HOOK, body=b"{}"
    )
    assert actual != hook_wake_signing.material(
        timestamp=TIMESTAMP, delivery_id=DELIVERY, agent_id=AGENT, hook=HOOK, body=b"{}\n"
    )


def test_sign_uses_the_key_string_as_utf8_bytes() -> None:
    key = _ref_derived_key(API_KEY, AGENT, HOOK, 1)
    material = _ref_material(TIMESTAMP, DELIVERY, AGENT, HOOK, b"{}")
    expected = _ref_signature(key, material)
    assert (
        expected == "sha256=" + hmac.new(key.encode("utf-8"), material, hashlib.sha256).hexdigest()
    )

    actual = hook_wake_signing.sign(
        key,
        timestamp=TIMESTAMP,
        delivery_id=DELIVERY,
        agent_id=AGENT,
        hook=HOOK,
        body=b"{}",
    )
    assert actual == expected
    assert re.fullmatch(r"sha256=[0-9a-f]{64}", actual) is not None

    decoded_key = base64.urlsafe_b64decode(key + "=" * (-len(key) % 4))
    decoded_alternative = _ref_signature_bytes(decoded_key, material)
    assert decoded_alternative != actual


def _ref_signature_bytes(key: bytes, material: bytes) -> str:
    return "sha256=" + hmac.new(key, material, hashlib.sha256).hexdigest()


def test_sign_is_deterministic_and_keyed() -> None:
    request = dict(
        timestamp=TIMESTAMP,
        delivery_id=DELIVERY,
        agent_id=AGENT,
        hook=HOOK,
        body=b"{}",
    )
    first = hook_wake_signing.sign(_ref_derived_key(API_KEY, AGENT, HOOK, 1), **request)
    again = hook_wake_signing.sign(_ref_derived_key(API_KEY, AGENT, HOOK, 1), **request)
    other = hook_wake_signing.sign(_ref_derived_key(API_KEY, AGENT, HOOK, 2), **request)
    assert first == again
    assert first != other


@pytest.mark.parametrize(
    ("timestamp", "delivery_id", "signature", "expected"),
    [
        ("0", "_", GOOD_SIGNATURE, True),
        ("1", "-", GOOD_SIGNATURE, True),
        ("9" * 12, "A_z-0" * 25 + "abc", GOOD_SIGNATURE, True),
        ("001794000000", "x" * 128, GOOD_SIGNATURE, True),
        ("", "a", GOOD_SIGNATURE, False),
        ("1" * 13, "a", GOOD_SIGNATURE, False),
        ("+1794000000", "a", GOOD_SIGNATURE, False),
        ("-1794000000", "a", GOOD_SIGNATURE, False),
        ("17940 00000", "a", GOOD_SIGNATURE, False),
        (" 1794000000", "a", GOOD_SIGNATURE, False),
        ("1794000000 ", "a", GOOD_SIGNATURE, False),
        ("١٢٣", "a", GOOD_SIGNATURE, False),
        ("17940.00000", "a", GOOD_SIGNATURE, False),
        ("1794000000", "", GOOD_SIGNATURE, False),
        ("1794000000", "x" * 129, GOOD_SIGNATURE, False),
        ("1794000000", "a.b", GOOD_SIGNATURE, False),
        ("1794000000", "a b", GOOD_SIGNATURE, False),
        ("1794000000", "café", GOOD_SIGNATURE, False),
        ("1794000000", "a\n", GOOD_SIGNATURE, False),
        ("1794000000", "a", "sha256=" + "A" * 64, False),
        ("1794000000", "a", "0" * 64, False),
        ("1794000000", "a", "sha256=" + "0" * 63, False),
        ("1794000000", "a", "sha256=" + "0" * 65, False),
        ("1794000000", "a", "SHA256=" + "0" * 64, False),
        ("1794000000", "a", "sha256=" + "٠" * 64, False),
        ("1794000000", "a", "sha256=" + "g" * 64, False),
        ("1794000000", "a", "sha256=" + "0" * 64 + "\n", False),
    ],
)
def test_well_formed_headers(
    timestamp: str, delivery_id: str, signature: str, expected: bool
) -> None:
    assert hook_wake_signing.well_formed(timestamp, delivery_id, signature) is expected


@pytest.mark.parametrize(
    ("timestamp", "delivery_id", "signature"),
    [
        (None, DELIVERY, GOOD_SIGNATURE),
        (TIMESTAMP, None, GOOD_SIGNATURE),
        (TIMESTAMP, DELIVERY, None),
        (None, None, None),
    ],
)
def test_well_formed_requires_all_three_headers(
    timestamp: str | None, delivery_id: str | None, signature: str | None
) -> None:
    assert hook_wake_signing.well_formed(timestamp, delivery_id, signature) is False


@pytest.mark.parametrize(
    ("offset", "expected"),
    [
        (0, True),
        (300, True),
        (-300, True),
        (300.5, False),
        (-300.5, False),
        (301, False),
        (-301, False),
        (299.5, True),
    ],
)
def test_in_window_is_inclusive_on_both_sides(offset: float, expected: bool) -> None:
    assert hook_wake_signing.in_window(TIMESTAMP, float(int(TIMESTAMP) + offset)) is expected


def test_in_window_parses_leading_zero_and_padded_timestamps() -> None:
    stamp = int(TIMESTAMP)
    assert hook_wake_signing.in_window("01794000000", float(stamp)) is True
    assert hook_wake_signing.in_window("0" * 6 + TIMESTAMP, float(stamp)) is True
    assert hook_wake_signing.in_window(TIMESTAMP, float(stamp + 300)) is True


def test_verify_refuses_missing_headers_without_signing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls: list[dict[str, Any]] = []

    def fake_sign(key: str, **kwargs: Any) -> str:
        calls.append({"key": key, **kwargs})
        return GOOD_SIGNATURE

    monkeypatch.setattr(hook_wake_signing, "sign", fake_sign)
    request = dict(agent_id=AGENT, hook=HOOK, body=b"{}")
    assert (
        hook_wake_signing.verify(
            "key",
            timestamp=None,
            delivery_id=DELIVERY,
            header=GOOD_SIGNATURE,
            now=float(TIMESTAMP),
            **request,
        )
        is False
    )
    assert (
        hook_wake_signing.verify(
            "key",
            timestamp=TIMESTAMP,
            delivery_id=None,
            header=GOOD_SIGNATURE,
            now=float(TIMESTAMP),
            **request,
        )
        is False
    )
    assert (
        hook_wake_signing.verify(
            "key",
            timestamp=TIMESTAMP,
            delivery_id=DELIVERY,
            header=None,
            now=float(TIMESTAMP),
            **request,
        )
        is False
    )
    assert calls == []


def test_verify_refuses_malformed_headers_without_signing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls: list[dict[str, Any]] = []

    def fake_sign(key: str, **kwargs: Any) -> str:
        calls.append({"key": key, **kwargs})
        return GOOD_SIGNATURE

    monkeypatch.setattr(hook_wake_signing, "sign", fake_sign)
    assert not hook_wake_signing.verify(
        "key",
        timestamp="1" * 13,
        delivery_id=DELIVERY,
        agent_id=AGENT,
        hook=HOOK,
        body=b"{}",
        header=GOOD_SIGNATURE,
        now=float(TIMESTAMP),
    )
    assert not hook_wake_signing.verify(
        "key",
        timestamp=TIMESTAMP,
        delivery_id="a.b",
        agent_id=AGENT,
        hook=HOOK,
        body=b"{}",
        header=GOOD_SIGNATURE,
        now=float(TIMESTAMP),
    )
    assert calls == []


def test_verify_refuses_out_of_window_without_signing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls: list[dict[str, Any]] = []

    def fake_sign(key: str, **kwargs: Any) -> str:
        calls.append({"key": key, **kwargs})
        return GOOD_SIGNATURE

    monkeypatch.setattr(hook_wake_signing, "sign", fake_sign)
    for now in (float(int(TIMESTAMP) + 301), float(int(TIMESTAMP) - 301)):
        assert not hook_wake_signing.verify(
            "key",
            timestamp=TIMESTAMP,
            delivery_id=DELIVERY,
            agent_id=AGENT,
            hook=HOOK,
            body=b"{}",
            header=GOOD_SIGNATURE,
            now=now,
        )
    assert calls == []


def test_verify_passes_the_exact_request_to_sign(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls: list[dict[str, Any]] = []

    def fake_sign(key: str, **kwargs: Any) -> str:
        calls.append({"key": key, **kwargs})
        return GOOD_SIGNATURE

    monkeypatch.setattr(hook_wake_signing, "sign", fake_sign)
    assert (
        hook_wake_signing.verify(
            "derived-key",
            timestamp=TIMESTAMP,
            delivery_id=DELIVERY,
            agent_id=AGENT,
            hook=HOOK,
            body=b"{}",
            header=GOOD_SIGNATURE,
            now=float(TIMESTAMP),
        )
        is True
    )
    assert calls == [
        {
            "key": "derived-key",
            "timestamp": TIMESTAMP,
            "delivery_id": DELIVERY,
            "agent_id": AGENT,
            "hook": HOOK,
            "body": b"{}",
        }
    ]


def test_verify_compares_expected_then_header_and_returns_its_result(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    key = _ref_derived_key(API_KEY, AGENT, HOOK, 1)
    expected = _ref_signature(key, _ref_material(TIMESTAMP, DELIVERY, AGENT, HOOK, b"{}"))
    header = "sha256=" + "b" * 64
    seen: list[tuple[str, str]] = []

    def fake_compare(left: str, right: str) -> bool:
        seen.append((left, right))
        return False

    monkeypatch.setattr(hook_wake_signing.hmac, "compare_digest", fake_compare)
    assert (
        hook_wake_signing.verify(
            key,
            timestamp=TIMESTAMP,
            delivery_id=DELIVERY,
            agent_id=AGENT,
            hook=HOOK,
            body=b"{}",
            header=header,
            now=float(TIMESTAMP),
        )
        is False
    )
    assert seen == [(expected, header)]


def test_verify_accepts_the_inclusive_window_and_refuses_just_outside() -> None:
    key = _ref_derived_key(API_KEY, AGENT, HOOK, 1)
    material = _ref_material(TIMESTAMP, DELIVERY, AGENT, HOOK, b"{}")
    signature = _ref_signature(key, material)
    stamp = int(TIMESTAMP)
    for now in (float(stamp), float(stamp + 300), float(stamp - 300)):
        assert hook_wake_signing.verify(
            key,
            timestamp=TIMESTAMP,
            delivery_id=DELIVERY,
            agent_id=AGENT,
            hook=HOOK,
            body=b"{}",
            header=signature,
            now=now,
        )
    for now in (float(stamp + 301), float(stamp - 301)):
        assert not hook_wake_signing.verify(
            key,
            timestamp=TIMESTAMP,
            delivery_id=DELIVERY,
            agent_id=AGENT,
            hook=HOOK,
            body=b"{}",
            header=signature,
            now=now,
        )


def test_verify_refuses_any_change_to_the_signed_request() -> None:
    key = _ref_derived_key(API_KEY, AGENT, HOOK, 1)
    signature = _ref_signature(key, _ref_material(TIMESTAMP, DELIVERY, AGENT, HOOK, b"{}"))
    base = dict(
        timestamp=TIMESTAMP,
        delivery_id=DELIVERY,
        agent_id=AGENT,
        hook=HOOK,
        body=b"{}",
        header=signature,
        now=float(TIMESTAMP),
    )
    assert hook_wake_signing.verify(key, **base) is True
    for field, changed in (
        ("timestamp", "1794000001"),
        ("delivery_id", "example-delivery-002"),
        ("agent_id", "00000000-0000-4000-8000-000000000002"),
        ("hook", "another-queue"),
        ("body", b"{ }"),
        ("header", "sha256=" + "b" * 64),
        ("header", signature.upper().replace("SHA256=", "sha256=")),
    ):
        assert hook_wake_signing.verify(key, **{**base, field: changed}) is False
    assert hook_wake_signing.verify(_ref_derived_key(API_KEY, AGENT, HOOK, 2), **base) is False
    assert (
        hook_wake_signing.verify(
            _ref_derived_key("another-installation-key", AGENT, HOOK, 1), **base
        )
        is False
    )


def test_installation_scope_is_an_hmac_not_a_plain_digest() -> None:
    scope = hook_wake_signing.installation_scope(API_KEY)
    assert scope == _ref_scope(API_KEY)
    assert re.fullmatch(r"[0-9a-f]{64}", scope) is not None
    assert scope == scope.lower()
    assert scope != hashlib.sha256(API_KEY.encode("utf-8")).hexdigest()
    assert (
        scope
        != hmac.new(API_KEY.encode("utf-8"), b"curie.hook.wake.key.v1", hashlib.sha256).hexdigest()
    )
    assert scope != hook_wake_signing.derive_key(API_KEY, agent_id=AGENT, hook=HOOK, generation=1)


def test_installation_scope_is_deterministic_and_keyed() -> None:
    first = hook_wake_signing.installation_scope(API_KEY)
    assert first == hook_wake_signing.installation_scope(API_KEY)
    assert first != hook_wake_signing.installation_scope("another-installation-key")
    long_key = "k" * 200
    assert (
        hook_wake_signing.installation_scope(long_key)
        != hashlib.sha256(long_key.encode("utf-8")).hexdigest()
    )
    unicode_key = "installation-kéy"
    assert hook_wake_signing.installation_scope(unicode_key) == _ref_scope(unicode_key)


def test_dedupe_key_names_every_signed_component() -> None:
    scope = _ref_scope(API_KEY)
    key = hook_wake_signing.dedupe_key(
        API_KEY, agent_id=AGENT, hook=HOOK, generation=7, delivery_id="delivery-1"
    )
    assert key == f"curie:hook-wake:v1:{scope}:{AGENT}:{HOOK}:7:delivery-1"
    assert key == (f"{hook_wake_signing.DEDUPE_NAMESPACE}:{scope}:{AGENT}:{HOOK}:7:delivery-1")
    assert API_KEY not in key
    variants = {
        hook_wake_signing.dedupe_key(
            API_KEY, agent_id=AGENT, hook=HOOK, generation=8, delivery_id="delivery-1"
        ),
        hook_wake_signing.dedupe_key(
            API_KEY, agent_id=AGENT, hook="another-queue", generation=7, delivery_id="delivery-1"
        ),
        hook_wake_signing.dedupe_key(
            API_KEY,
            agent_id="00000000-0000-4000-8000-000000000002",
            hook=HOOK,
            generation=7,
            delivery_id="delivery-1",
        ),
        hook_wake_signing.dedupe_key(
            API_KEY, agent_id=AGENT, hook=HOOK, generation=7, delivery_id="delivery-2"
        ),
        hook_wake_signing.dedupe_key(
            "another-installation-key",
            agent_id=AGENT,
            hook=HOOK,
            generation=7,
            delivery_id="delivery-1",
        ),
    }
    assert key not in variants
    assert len(variants) == 5


def test_dedupe_key_uses_installation_scope_of_the_given_key(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    seen: list[str] = []

    def fake_scope(api_key: str) -> str:
        seen.append(api_key)
        return "scope-value"

    monkeypatch.setattr(hook_wake_signing, "installation_scope", fake_scope)
    key = hook_wake_signing.dedupe_key(
        "the-installation-key",
        agent_id=AGENT,
        hook=HOOK,
        generation=3,
        delivery_id="d-1",
    )
    assert seen == ["the-installation-key"]
    assert key == f"curie:hook-wake:v1:scope-value:{AGENT}:{HOOK}:3:d-1"


@pytest.mark.parametrize(
    ("timestamp", "now"),
    [
        ("1794000000", 1794000000.0),
        ("1794000000", 1794000000.5),
        ("1794000000", 1794000300.0),
        ("1794000000", 1793999700.0),
        ("1794000000", 1794999999.0),
        ("1794000000", 1794000301.0),
        ("1794000000", 1794000000 + 10000),
        ("01794000000", 1794000000.0),
        ("000000000001", 0.0),
        ("999999999999", 0.0),
    ],
)
def test_dedupe_ttl_sizes_the_reservation(timestamp: str, now: float) -> None:
    ttl = hook_wake_signing.dedupe_ttl_s(timestamp, now)
    assert ttl == _ref_ttl(timestamp, now)
    assert isinstance(ttl, int)
    assert ttl == max(1, math.floor(int(timestamp) + 300 - now) + 1) + 30


def test_dedupe_ttl_keeps_a_live_reservation_at_and_past_the_boundary() -> None:
    stamp = int(TIMESTAMP)
    at_boundary = hook_wake_signing.dedupe_ttl_s(TIMESTAMP, float(stamp + 300))
    past_boundary = hook_wake_signing.dedupe_ttl_s(TIMESTAMP, float(stamp + 301))
    far_past = hook_wake_signing.dedupe_ttl_s(TIMESTAMP, float(stamp + 10_000))
    assert at_boundary == 31
    assert past_boundary == 31
    assert far_past == 31
    for now in (float(stamp + 300), float(stamp + 301), float(stamp + 10_000)):
        assert now + hook_wake_signing.dedupe_ttl_s(TIMESTAMP, now) > stamp + 300


def test_dedupe_ttl_includes_the_full_acceptance_window() -> None:
    stamp = int(TIMESTAMP)
    assert hook_wake_signing.dedupe_ttl_s(TIMESTAMP, float(stamp)) == 331
    assert hook_wake_signing.dedupe_ttl_s(TIMESTAMP, float(stamp - 300)) == 631
    assert hook_wake_signing.dedupe_ttl_s(TIMESTAMP, float(stamp + 100)) == 231
    assert hook_wake_signing.dedupe_ttl_s(TIMESTAMP, float(stamp + 0.9)) == 330
    assert hook_wake_signing.dedupe_ttl_s(
        TIMESTAMP, float(stamp)
    ) == hook_wake_signing.dedupe_ttl_s("0" + TIMESTAMP, float(stamp))
