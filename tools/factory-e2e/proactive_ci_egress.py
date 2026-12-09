"""Sandbox egress to the npm registry for the scheduled CI fixture installs.

The product default is a closed sandbox. The fixture's tests need ``npm ci``,
so a repair-capable install may opt in with ``sandbox_npm_egress`` in the
harness config. Addresses are resolved on the harness side, because sandbox
pods do not resolve the names themselves, and passed as /32 entries. A
resolution failure refuses the install; it never falls back to open egress.
"""

from __future__ import annotations

import ipaddress
import socket
from collections.abc import Callable
from typing import Any

from proactive_ci_observation import Unverified

NPM_REGISTRY_HOST = "registry.npmjs.org"
CONFIG_KEY = "sandbox_npm_egress"

Resolver = Callable[..., Any]


def npm_egress_cidrs(config: dict[str, Any], resolver: Resolver = socket.getaddrinfo) -> list[str]:
    """The /32 entries for the candidate's egress CIDRs, empty when closed."""

    enabled = config.get(CONFIG_KEY, False)
    if type(enabled) is not bool:
        raise Unverified("sandbox_npm_egress_invalid")
    if not enabled:
        return []
    try:
        infos = resolver(NPM_REGISTRY_HOST, 443, socket.AF_INET, socket.SOCK_STREAM)
    except OSError:
        raise Unverified("sandbox_npm_egress_unresolved") from None
    addresses: set[str] = set()
    for info in infos:
        try:
            address = ipaddress.IPv4Address(str(info[4][0]))
        except (IndexError, TypeError, ValueError):
            raise Unverified("sandbox_npm_egress_unresolved") from None
        if not address.is_global:
            raise Unverified("sandbox_npm_egress_unresolved")
        addresses.add(str(address))
    if not addresses:
        raise Unverified("sandbox_npm_egress_unresolved")
    return [f"{address}/32" for address in sorted(addresses)]


def require_npm_egress(config: dict[str, Any]) -> None:
    """A live session spends a model slot, so it needs a sandbox that can install."""

    if config.get(CONFIG_KEY) is not True:
        raise Unverified("live_session_requires_sandbox_npm_egress")
