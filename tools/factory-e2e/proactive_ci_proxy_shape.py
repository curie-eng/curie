"""Emit only the shape of a model proxy config, never a value.

Run it where the proxy config can be read, for example
``kubectl exec <pod> -- cat <path> | python3 -I proactive_ci_proxy_shape.py``.
The config holds client keys. This script prints the key structure with every
leaf replaced by its type name, and two booleans, as one JSON object. A failure
prints only the exception class name, because parser errors quote input lines.
The campaign preflight reads the output when it is under 30 minutes old.
"""

from __future__ import annotations

import json
import re
import sys
from datetime import UTC, datetime
from typing import Any

SCHEMA = 1
_MAX_TOKENS = re.compile(r"(?i)^max[_-]?(output[_-]?|completion[_-]?)?tokens$")
# A map key can be a credential or a passphrase, and no pattern tells those from
# a field name. Only these fixed schema names of the proxy config print as they
# are; every other key prints as a placeholder.
_SCHEMA_KEYS = frozenset(
    """
    host port tls enable cert key remote-management allow-remote secret-key
    disable-control-panel auth-dir api-keys debug logging-to-file request-log
    usage-statistics-enabled commercial-mode proxy-url request-retry
    max-retry-interval quota-exceeded switch-project switch-preview-model
    routing strategy ws-auth force-model-prefix generative-language-api-key
    gemini-api-key claude-api-key codex-api-key openai-compatibility
    api-key api-key-entries base-url models name alias prefix headers
    excluded-models oauth-model-alias oauth-excluded-models
    """.split()
)
_HIDDEN = "<key>"


def _shape(value: Any) -> Any:
    if isinstance(value, dict):
        out: dict[str, Any] = {}
        hidden = 0
        for key, child in value.items():
            if key == "payload":
                continue
            if isinstance(key, str) and key in _SCHEMA_KEYS:
                name = key
            else:
                hidden += 1
                name = _HIDDEN if hidden == 1 else f"{_HIDDEN}#{hidden}"
            out[name] = _shape(child)
        return out
    if isinstance(value, list):
        return [_shape(child) for child in value]
    return type(value).__name__


def _payload_rules(value: Any) -> bool:
    if isinstance(value, dict):
        return any(
            (key == "payload" and bool(child)) or _payload_rules(child)
            for key, child in value.items()
        )
    if isinstance(value, list):
        return any(_payload_rules(child) for child in value)
    return False


def _max_tokens(value: Any) -> bool:
    if isinstance(value, dict):
        return any(
            (isinstance(key, str) and _MAX_TOKENS.match(key) is not None) or _max_tokens(child)
            for key, child in value.items()
        )
    if isinstance(value, list):
        return any(_max_tokens(child) for child in value)
    return False


def attest(text: str) -> dict[str, Any]:
    import yaml

    config = yaml.safe_load(text)
    if not isinstance(config, dict):
        raise TypeError
    return {
        "route_shape": _shape(config),
        "payload_rules_present": _payload_rules(config),
        "max_tokens_rewrite": _max_tokens(config),
    }


def main() -> int:
    stamp = datetime.now(UTC).isoformat()
    try:
        body = {"parsed": True, **attest(sys.stdin.read())}
        out = {"schema": SCHEMA, "generated_at": stamp, **body}
        status = 0
    except Exception as error:  # noqa: BLE001 - only the class name may leave this process
        failed = {"parsed": False, "error": type(error).__name__}
        out = {"schema": SCHEMA, "generated_at": stamp, **failed}
        status = 2
    sys.stdout.write(json.dumps(out, sort_keys=True) + "\n")
    return status


if __name__ == "__main__":
    sys.exit(main())
