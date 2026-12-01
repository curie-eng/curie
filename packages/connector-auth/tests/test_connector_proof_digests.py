import hashlib
import json
from decimal import Context, localcontext
from pathlib import Path

import pytest
from curie_connector_auth import ProofRefused, mcp_args_sha256, upload_sha256

VECTORS = json.loads(
    (
        Path(__file__).resolve().parents[3] / "tests/vectors/connector-proof-digests.json"
    ).read_bytes()
)


def call(arguments: str) -> bytes:
    return (
        '{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"write",'
        f'"arguments":{arguments}'
        "}}"
    ).encode()


@pytest.mark.parametrize("vector", VECTORS["mcp"], ids=lambda vector: vector["name"])
def test_arguments_digest_vectors(vector):
    assert mcp_args_sha256(call(vector["raw"])) == vector["sha256"]


@pytest.mark.parametrize("vector", VECTORS["reject_mcp"], ids=lambda vector: vector["name"])
def test_arguments_digest_refusal_vectors(vector):
    with pytest.raises(ProofRefused, match="malformed"):
        mcp_args_sha256(call(vector["raw"]))


@pytest.mark.parametrize("vector", VECTORS["upload"])
def test_upload_digest_vectors(vector):
    body = bytes.fromhex(vector["body_hex"])
    assert upload_sha256(iter((body[:1], body[1:]))) == vector["sha256"]


def test_omitted_arguments_mean_empty_object():
    raw = b'{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"write"}}'
    assert mcp_args_sha256(raw) == mcp_args_sha256(call("{}"))


@pytest.mark.parametrize(
    "raw",
    [
        b'[{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"write"}}]',
        b'{"jsonrpc":"2.0","method":"tools/list","params":{"name":"write"}}',
        b'{"jsonrpc":"2.0","method":"tools/call","params":{"name":"write","arguments":null}}',
        b'{"jsonrpc":"2.0","method":"tools/call","params":{"name":"write","arguments":{"a":{"b":1,"b":2}}}}',
        b'{"jsonrpc":"2.0","method":"tools/call","params":{"name":"write","arguments":{"a":"\xff"}}}',
    ],
)
def test_call_boundary_refuses_ambiguous_or_invalid_json(raw):
    with pytest.raises(ProofRefused, match="malformed"):
        mcp_args_sha256(raw)


@pytest.mark.parametrize("precision", [14, 15])
@pytest.mark.parametrize("sign", ["", "-"])
def test_integer_boundaries_ignore_the_callers_decimal_context(precision, sign):
    valid = f'{{"v":{sign}9007199254740991}}'
    invalid = f'{{"v":{sign}9007199254740992}}'
    with localcontext(Context(prec=precision)):
        assert mcp_args_sha256(call(valid)) == hashlib.sha256(valid.encode()).hexdigest()
        with pytest.raises(ProofRefused, match="^malformed$"):
            mcp_args_sha256(call(invalid))
