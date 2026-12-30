from typing import Literal

RefusalCode = Literal[
    "missing",
    "malformed",
    "wrong_type",
    "bad_signature",
    "unknown_key",
    "future_iat",
    "expired",
    "bad_lifetime",
    "wrong_audience",
    "binding_mismatch",
    "digest_mismatch",
    "identity_policy",
    "source_ack_required",
    "peer_gated_tool",
    "replay",
    "authority_unavailable",
]


class ProofRefused(Exception):
    """A bounded refusal safe to report at receiver ingress."""

    def __init__(self, code: RefusalCode) -> None:
        super().__init__(code)
        self.code = code
