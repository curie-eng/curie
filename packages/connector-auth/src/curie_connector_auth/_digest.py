import hashlib
import math
from collections.abc import Iterable
from decimal import Context, Decimal, DecimalException

import rfc8785

from ._errors import ProofRefused
from ._json import decode_object

MAX_INTEGER = 2**53 - 1


def _number(spelling: str) -> float:
    value = float(spelling)
    if not math.isfinite(value):
        raise ValueError("nonfinite binary64 number")
    context = Context(prec=17)
    decimal = Decimal(spelling, context=context)
    if decimal == decimal.to_integral_value(context=context) and decimal.copy_abs() > MAX_INTEGER:
        raise ValueError("integer exceeds the exact range")
    if decimal != Decimal(rfc8785.dumps(value).decode("ascii"), context=context):
        raise ValueError("number changes after canonical serialization")
    return value


def mcp_args_sha256(raw_request: bytes) -> str:
    """Hash the complete arguments object from a single MCP tools/call request."""
    try:
        request = decode_object(raw_request, parse_number=_number)
        params = request.get("params")
        if (
            request.get("jsonrpc") != "2.0"
            or request.get("method") != "tools/call"
            or not isinstance(params, dict)
            or not isinstance(params.get("name"), str)
            or not params["name"]
        ):
            raise ValueError("expected one named tools/call")
        arguments = params.get("arguments", {})
        if not isinstance(arguments, dict):
            raise ValueError("expected an arguments object")
        canonical = rfc8785.dumps(arguments)
    except (ValueError, DecimalException, RecursionError):
        raise ProofRefused("malformed") from None
    return hashlib.sha256(canonical).hexdigest()


def upload_sha256(content: Iterable[bytes]) -> str:
    """Hash identity-encoded HTTP content in the order it was received."""
    digest = hashlib.sha256()
    for chunk in content:
        digest.update(chunk)
    return digest.hexdigest()
