"""Mutation-killing tests for `curie_worker.sealing`.

These complement `test_sealing.py`. Where the existing tests pin the
cross-language wire property and the rotation overlap, these pin the smaller
details a mutation tool flips: the literal env var names the chart exports,
whitespace handling, strict base64 validation, the exact error text, which
exception kinds are tolerated inside the key loop, and the ordering
`open_all` produces.

Every test here must fail if the corresponding source detail is changed while
still passing against the module as written.
"""

from __future__ import annotations

import base64

import pytest
from curie_worker.sealing import (
    CURRENT_KEY_ENV,
    PREVIOUS_KEY_ENV,
    SealedSecretError,
    active_private_keys,
    open_all,
    open_sealed,
)
from nacl.public import PrivateKey, PublicKey, SealedBox


def keypair() -> tuple[str, str]:
    """(private, public), base64, in the encoding the chart carries."""

    sk = PrivateKey.generate()
    return (
        base64.b64encode(bytes(sk)).decode(),
        base64.b64encode(bytes(sk.public_key)).decode(),
    )


def private_key_b64() -> tuple[PrivateKey, str]:
    sk = PrivateKey.generate()
    return sk, base64.b64encode(bytes(sk)).decode()


def seal_bytes(public_key: str, payload: bytes) -> str:
    box = SealedBox(PublicKey(base64.b64decode(public_key)))
    return base64.b64encode(box.encrypt(payload)).decode()


def seal_to_public(public_key: str, value: str) -> str:
    return seal_bytes(public_key, value.encode())


# -- the env var names are the chart contract ---------------------------------


def test_env_var_names_match_what_the_chart_exports() -> None:
    """The constants are not arbitrary: the chart mounts the keys under these
    exact names, so a change here silently stops key discovery."""

    assert CURRENT_KEY_ENV == "CURIE_SEALING_PRIVATE_KEY"
    assert PREVIOUS_KEY_ENV == "CURIE_SEALING_PREVIOUS_PRIVATE_KEY"


# -- key discovery --------------------------------------------------------------


def test_active_keys_with_no_argument_reads_the_process_environment(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv(CURRENT_KEY_ENV, "cur")
    monkeypatch.setenv(PREVIOUS_KEY_ENV, "prev")

    assert active_private_keys() == ["cur", "prev"]


def test_active_keys_strips_any_surrounding_whitespace() -> None:
    """Env files and yaml quoting leave tabs and newlines around a value; only
    `.strip()` removes all of them, not a space-only strip."""

    env = {CURRENT_KEY_ENV: "\tcur\n", PREVIOUS_KEY_ENV: "  prev  "}
    assert active_private_keys(env) == ["cur", "prev"]


def test_active_keys_does_not_change_case() -> None:
    assert active_private_keys({CURRENT_KEY_ENV: " AbC "}) == ["AbC"]


def test_an_explicit_empty_env_does_not_fall_back_to_the_process_env(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The sentinel is `env is None`, not truthiness: an explicit empty mapping
    means "this release has no keys", even when the process env has some."""

    monkeypatch.setenv(CURRENT_KEY_ENV, "from-process-env")

    assert active_private_keys({}) == []


def test_an_explicit_env_is_used_instead_of_the_process_env(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv(CURRENT_KEY_ENV, "from-process-env")

    assert active_private_keys({CURRENT_KEY_ENV: "explicit"}) == ["explicit"]


# -- opening a blob -------------------------------------------------------------


def test_whitespace_around_a_blob_is_tolerated() -> None:
    """A blob pasted from a yaml block or a shell variable arrives with
    whitespace; strict base64 would otherwise reject it."""

    priv, pub = keypair()
    blob = seal_to_public(pub, "padded-value")

    assert open_sealed(f"  {blob}\n", [priv]) == "padded-value"


def test_a_stray_character_in_the_blob_is_a_base64_error_not_a_decrypt_error() -> None:
    """`validate=True` matters: without it the decoder silently drops the stray
    character and the failure surfaces later as the wrong error."""

    priv, _ = keypair()

    with pytest.raises(SealedSecretError) as caught:
        open_sealed("AAA!A", [priv])

    message = str(caught.value)
    assert "not valid base64" in message
    assert "re-seal it with `curie seal`" in message


def test_a_key_with_a_stray_character_is_skipped_rather_than_decoded_permissively() -> None:
    """A permissive decoder would drop the stray character and silently accept
    the key; strict validation skips it as malformed."""

    sk, priv = private_key_b64()
    mangled = priv[:5] + "!" + priv[5:]
    blob = seal_to_public(base64.b64encode(bytes(sk.public_key)).decode(), "value")

    with pytest.raises(SealedSecretError, match="does not decrypt"):
        open_sealed(blob, [mangled])


def test_a_key_of_the_wrong_length_is_skipped_rather_than_fatal() -> None:
    priv, pub = keypair()
    blob = seal_to_public(pub, "value")
    too_short = base64.b64encode(b"short").decode()

    assert open_sealed(blob, [too_short, priv]) == "value"


def test_a_wrong_but_well_formed_key_before_the_right_one_is_skipped() -> None:
    wrong_priv, _ = keypair()
    right_priv, pub = keypair()
    blob = seal_to_public(pub, "value")

    assert open_sealed(blob, [wrong_priv, right_priv]) == "value"


def test_a_payload_that_is_not_utf8_is_a_sealed_error_not_a_raw_decode_error() -> None:
    """`UnicodeDecodeError` is part of the tolerated set: a blob that decrypts
    to non-UTF-8 bytes must be skipped (and end as SealedSecretError), not leak
    a decode exception out of the module."""

    sk, priv = private_key_b64()
    blob = seal_bytes(base64.b64encode(bytes(sk.public_key)).decode(), b"\xff\xfe\x00")

    with pytest.raises(SealedSecretError, match="does not decrypt"):
        open_sealed(blob, [priv])


def test_non_ascii_plaintext_round_trips_as_utf8() -> None:
    """Decoding as anything but utf-8 mangles a non-ASCII credential."""

    priv, pub = keypair()
    value = "café-ñ-你好"
    blob = seal_to_public(pub, value)

    assert open_sealed(blob, [priv]) == value


# -- error text ------------------------------------------------------------------


def test_the_no_key_error_names_the_env_var_and_the_fix() -> None:
    _, pub = keypair()
    blob = seal_to_public(pub, "v")

    with pytest.raises(SealedSecretError) as caught:
        open_sealed(blob, [])

    message = str(caught.value)
    assert "no sealing key" in message
    assert CURRENT_KEY_ENV in message
    assert "curie cluster up" in message
    assert "generate one" in message


def test_the_no_key_check_runs_before_the_blob_is_decoded() -> None:
    """A missing key is the operator error worth reporting, even when the blob
    is also junk."""

    with pytest.raises(SealedSecretError, match="no sealing key"):
        open_sealed("!!!not base64", [])


def test_the_undecryptable_error_explains_rotation_and_the_fix() -> None:
    _, ours_pub = keypair()
    theirs_priv, _ = keypair()
    blob = seal_to_public(ours_pub, "value")

    with pytest.raises(SealedSecretError) as caught:
        open_sealed(blob, [theirs_priv])

    message = str(caught.value)
    assert "active sealing" in message
    assert "different cluster" in message
    assert "against this cluster's public key" in message


# -- all-or-nothing --------------------------------------------------------------


def test_open_all_maps_each_name_to_its_plaintext() -> None:
    priv, pub = keypair()
    sealed = {"TOKEN": seal_to_public(pub, "tok"), "OTHER": seal_to_public(pub, "oth")}

    assert open_all(sealed, [priv]) == {"TOKEN": "tok", "OTHER": "oth"}


def test_open_all_returns_names_in_sorted_order() -> None:
    """The result is ordered for deterministic iteration downstream, so the
    keys must be sorted rather than taken in insertion or reverse order."""

    priv, pub = keypair()
    sealed = {
        "C": seal_to_public(pub, "c"),
        "A": seal_to_public(pub, "a"),
        "B": seal_to_public(pub, "b"),
    }

    result = open_all(sealed, [priv])
    assert list(result) == ["A", "B", "C"]
    assert result == {"A": "a", "B": "b", "C": "c"}


def test_open_all_of_nothing_is_an_empty_mapping() -> None:
    assert open_all({}, []) == {}


def test_open_all_raises_a_sealed_error_when_any_value_fails() -> None:
    priv, pub = keypair()
    other_priv, other_pub = keypair()
    good = seal_to_public(pub, "ok")
    unopenable = seal_to_public(other_pub, "nope")

    with pytest.raises(SealedSecretError, match="does not decrypt"):
        open_all({"A": good, "B": unopenable}, [priv])
