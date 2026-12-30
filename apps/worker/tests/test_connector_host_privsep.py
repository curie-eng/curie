"""ADR 0297 run 2b: static hosting keeps the proxy identity away from the implementation.

These tests run unprivileged, so they cover the refusals and the identity probe.
The real user switch (root start, implementation as ``IMPLEMENTATION_UID``,
proxy dropped to ``PROXY_UID``) is proved on a cluster by
``tools/identity-e2e/connector_workload.py``.
"""

from __future__ import annotations

import asyncio
import errno
import json
import os
import sys
from pathlib import Path
from typing import Any

import pytest
from curie_connector_proxy import hosting, network

from apps.worker.tests.test_connector_proxy_proof import (
    _AUDIENCE,
    _CALLER_PUBLIC,
    _ISSUER,
    _make_tls_bundle,
    _write_proxy_identity,
)


def _document(tmp_path: Path, marker: Path, *, proof: bool) -> dict[str, Any]:
    document: dict[str, Any] = {
        "version": 1,
        "connector": "reviewer",
        "listener": {"host": "127.0.0.1", "port": 8080, "insecure_http": True},
        "implementation": {
            "command": [sys.executable, "-c", f"open({str(marker)!r}, 'w').close()"],
            "port": 8000,
        },
        "public_keys": [_CALLER_PUBLIC],
        "admits": ["acme-dev"],
        "gated_tools": [],
        "grant_store": {"host": "valkey", "port": 6379, "username": "reviewer"},
    }
    if proof:
        document["proof_required"] = True
        document["proof"] = {
            "issuer": _ISSUER,
            "audience": _AUDIENCE,
            "jwks_origin": "https://localhost:8443",
            "exchange_url": "https://localhost:8443/v1/connector-proofs/exchange",
            "ca_file": str(tmp_path / "ca.pem"),
            "proxy_identity_file": str(tmp_path / "identity.json"),
        }
    return document


@pytest.fixture
def no_acl_probe(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(hosting._ValkeyGrantStore, "require_scoped_acl", lambda self: None)


@pytest.mark.skipif(os.geteuid() == 0, reason="covers the unprivileged start")
def test_proof_hosting_started_unprivileged_refuses_before_the_implementation_runs(
    tmp_path: Path,
    no_acl_probe: None,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    _make_tls_bundle(tmp_path)
    identity, _key = _write_proxy_identity(tmp_path)
    # Mounted root-owned 0400, the identity is unreadable to an unprivileged
    # start; the root check must come before anything reads it.
    identity.chmod(0o000)
    marker = tmp_path / "implementation-ran"
    config_file = tmp_path / "serve.json"
    config_file.write_text(json.dumps(_document(tmp_path, marker, proof=True)), encoding="utf-8")
    monkeypatch.setenv(hosting.CONFIG_ENV, str(config_file))
    monkeypatch.setenv(hosting.PASSWORD_ENV, "test-password")

    assert hosting.main() == 2
    assert "must start as root" in capsys.readouterr().err
    assert not marker.exists()


@pytest.mark.skipif(os.geteuid() == 0, reason="covers the unprivileged start")
def test_hosting_without_proof_still_starts_unprivileged(
    tmp_path: Path, no_acl_probe: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    # This test starts no listener, so the runner's own interface addresses
    # (which vary, e.g. a scoped link-local IPv6 address) must not decide it.
    monkeypatch.setattr(network, "non_loopback_addresses", lambda: ())
    marker = tmp_path / "implementation-ran"
    config = hosting.HostConfig.model_validate(_document(tmp_path, marker, proof=False))

    async def run() -> int:
        return await hosting.serve(config, {hosting.PASSWORD_ENV: "test-password"})

    # The implementation exits without opening its port, so startup fails
    # afterwards; what matters is that it ran with no privilege requirement.
    with pytest.raises(ValueError, match="did not start its loopback listeners"):
        asyncio.run(run())
    assert marker.exists()


@pytest.mark.parametrize("code", [errno.EADDRNOTAVAIL, errno.ENETUNREACH, errno.EHOSTUNREACH])
def test_isolation_check_fails_closed_on_an_inconclusive_probe(
    code: int, monkeypatch: pytest.MonkeyPatch
) -> None:
    # A connect that never reached the listener (EADDRNOTAVAIL also means
    # ephemeral port exhaustion) proves nothing, so isolation must be refused.
    monkeypatch.setattr(network, "non_loopback_addresses", lambda: ("10.0.0.1",))

    async def connection(host: str, port: int, **kwargs: Any) -> Any:
        raise OSError(code, "injected")

    monkeypatch.setattr(asyncio, "open_connection", connection)
    with pytest.raises(ValueError, match="could not be verified"):
        asyncio.run(network.require_loopback_only((8000,)))


def test_isolation_check_passes_only_when_every_address_refuses(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(network, "non_loopback_addresses", lambda: ("10.0.0.1",))

    async def refused(host: str, port: int, **kwargs: Any) -> Any:
        raise ConnectionRefusedError(errno.ECONNREFUSED, "refused")

    monkeypatch.setattr(asyncio, "open_connection", refused)
    asyncio.run(network.require_loopback_only((8000,)))


def test_reachable_treats_only_unusable_address_errors_as_not_ready(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def failing(code: int) -> Any:
        async def connection(host: str, port: int, **kwargs: Any) -> Any:
            raise OSError(code, "injected")

        return connection

    for code in (errno.EADDRNOTAVAIL, errno.ENETUNREACH, errno.EHOSTUNREACH):
        monkeypatch.setattr(asyncio, "open_connection", failing(code))
        assert asyncio.run(network.reachable("127.0.0.1", 8000)) is False
    monkeypatch.setattr(asyncio, "open_connection", failing(errno.EACCES))
    with pytest.raises(OSError):
        asyncio.run(network.reachable("127.0.0.1", 8000))


def _isolation_as_current_user(
    monkeypatch: pytest.MonkeyPatch, identity: Path
) -> hosting._ProofIsolation:
    # Unprivileged tests cannot switch users, so the probe runs as the current
    # user and file permissions decide what it can read.
    monkeypatch.setattr(hosting.os, "geteuid", lambda: 0)
    monkeypatch.setattr(hosting._ProofIsolation, "child_credentials", staticmethod(dict))
    return hosting._ProofIsolation(str(identity))


@pytest.mark.skipif(os.geteuid() == 0, reason="root reads files regardless of mode")
def test_identity_probe_refuses_an_identity_the_implementation_can_read(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    identity, _key = _write_proxy_identity(tmp_path)
    identity.chmod(0o444)
    isolation = _isolation_as_current_user(monkeypatch, identity)
    with pytest.raises(hosting.ProofIsolationError, match="must not be readable"):
        asyncio.run(isolation.require_unreadable())

    missing = _isolation_as_current_user(monkeypatch, tmp_path / "absent.json")
    with pytest.raises(hosting.ProofIsolationError, match="must not be readable"):
        asyncio.run(missing.require_unreadable())


@pytest.mark.skipif(os.geteuid() == 0, reason="root reads files regardless of mode")
def test_identity_probe_accepts_an_identity_the_implementation_cannot_read(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    identity, _key = _write_proxy_identity(tmp_path)
    identity.chmod(0o000)
    try:
        asyncio.run(_isolation_as_current_user(monkeypatch, identity).require_unreadable())
    finally:
        identity.chmod(0o600)


def test_isolation_runs_the_implementation_with_no_shared_ids() -> None:
    assert hosting._ProofIsolation.child_credentials() == {
        "user": hosting.IMPLEMENTATION_UID,
        "group": hosting.IMPLEMENTATION_GID,
        "extra_groups": [],
    }
    assert hosting.IMPLEMENTATION_UID != hosting.PROXY_UID
    assert hosting.IMPLEMENTATION_GID != hosting.PROXY_GID
    assert 0 not in {hosting.IMPLEMENTATION_UID, hosting.PROXY_UID}
