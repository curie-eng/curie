"""Mutation tests for provider gateway launch identity.

@spec PROTECTED-COMMISSIONING-8.
"""

from __future__ import annotations

import asyncio
from typing import Any

import pytest
from aiohttp import web
from curie_worker import provider_identity as identity

LAUNCH = "b0000000-0000-4000-8000-000000000001"
OTHER_LAUNCH = "b0000000-0000-4000-8000-000000000002"
THIRD_LAUNCH = "b0000000-0000-4000-8000-000000000003"
POD_UID = "c0000000-0000-4000-8000-000000000001"
OTHER_UID = "c0000000-0000-4000-8000-000000000002"
THIRD_UID = "c0000000-0000-4000-8000-000000000003"
NAMESPACE = "curie-launches"
POD = "pl-p-b0000000000040008000000000000001"
ABSENT = object()
TLS = object()


def peer(**changes: Any) -> identity.LaunchPeer:
    value: dict[str, Any] = {
        "authority": "commissioning",
        "launch_id": LAUNCH,
        "namespace": NAMESPACE,
        "pod_name": POD,
        "pod_uid": POD_UID,
        "peer_ip": "127.0.0.1",
    }
    value.update(changes)
    return identity.LaunchPeer(**value)


def pod(**changes: Any) -> dict[str, Any]:
    value: dict[str, Any] = {
        "metadata": {"name": POD, "namespace": NAMESPACE, "uid": POD_UID},
        "spec": {"hostNetwork": False},
        "status": {
            "phase": "Running",
            "podIP": "127.0.0.1",
            "podIPs": [{"ip": "127.0.0.1"}],
            "hostIP": "192.0.2.10",
        },
    }
    for path, replacement in changes.items():
        target = value
        *parents, leaf = path.split("__")
        for name in parents:
            target = target[name]
        if replacement is ABSENT:
            target.pop(leaf, None)
        else:
            target[leaf] = replacement
    return value


class Reader:
    """Synthetic Kubernetes read that records exactly how it was called."""

    def __init__(self, result: Any) -> None:
        self.result = result
        self.calls: list[tuple[str, str, str]] = []

    async def read(self, namespace: str, kind: str, name: str) -> Any:
        self.calls.append((namespace, kind, name))
        if isinstance(self.result, BaseException):
            raise self.result
        return self.result


class Facts:
    """A PeerFacts fake that records every peer it was asked about."""

    def __init__(self, refuse_for: identity.LaunchPeer | None = None) -> None:
        self.calls: list[identity.LaunchPeer] = []
        self.refuse_for = refuse_for
        self.refuse_at: int | None = None

    async def require(self, peer: identity.LaunchPeer) -> None:
        self.calls.append(peer)
        if self.refuse_for is not None and peer == self.refuse_for:
            raise identity.PeerIdentityRefused()
        if self.refuse_at is not None and len(self.calls) == self.refuse_at:
            raise identity.PeerIdentityRefused()


class Transport:
    """The narrow asyncio-transport surface ``peer_address`` and capture use."""

    def __init__(self, *, ssl_object: Any = TLS, peername: Any = ("127.0.0.1", 40000)) -> None:
        self.ssl_object = ssl_object
        self.peername = peername
        self.close_calls = 0

    def get_extra_info(self, name: str) -> Any:
        return {"ssl_object": self.ssl_object, "peername": self.peername}.get(name)

    def close(self) -> None:
        self.close_calls += 1


def refused() -> Any:
    return pytest.raises(identity.PeerIdentityRefused)


def run(coroutine: Any) -> Any:
    return asyncio.run(coroutine)


@pytest.mark.parametrize("value", [1])
def test_uuid_refuses_non_strings(value: Any) -> None:
    with refused():
        identity._uuid(value)


def test_the_registry_caps_are_the_documented_values() -> None:
    assert identity._MAX_PEERS == 256
    assert identity._MAX_CONNECTIONS == 1024


def test_a_launch_peer_has_value_semantics() -> None:
    assert peer() == peer()
    assert hash(peer()) == hash(peer())
    assert peer() != peer(pod_uid=OTHER_UID)
    assert len({peer(), peer()}) == 1


@pytest.mark.parametrize(
    "peer_ip",
    ["2001:0db8:0:0:0:0:0:1"],
)
def test_a_launch_peer_requires_the_canonical_registered_address(peer_ip: str) -> None:
    with refused():
        peer(peer_ip=peer_ip)


def test_peer_address_reads_the_ssl_peer_and_normalizes_it() -> None:
    assert identity.peer_address(Transport()) == "127.0.0.1"
    assert identity.peer_address(Transport(peername=("192.0.2.7", 1))) == "192.0.2.7"
    assert identity.peer_address(Transport(peername=("::ffff:127.0.0.1", 1))) == "127.0.0.1"
    assert identity.peer_address(Transport(peername=("2001:db8::1", 1, 0, 0))) == "2001:db8::1"
    assert identity.peer_address(Transport(peername=("127.0.0.1", 1, 2))) == "127.0.0.1"


@pytest.mark.parametrize(
    "transport",
    [
        Transport(peername=("127.0.0.1",)),
    ],
)
def test_peer_address_refuses_a_connection_that_is_not_a_tls_peer(transport: Any) -> None:
    with refused():
        identity.peer_address(transport)


def test_pod_facts_uses_a_five_second_timeout(monkeypatch: pytest.MonkeyPatch) -> None:
    deadlines: list[float] = []

    class RecordingTimeout:
        def __init__(self, seconds: float) -> None:
            self.seconds = seconds

        async def __aenter__(self) -> RecordingTimeout:
            deadlines.append(self.seconds)
            return self

        async def __aexit__(self, *_exc: Any) -> None:
            return None

    monkeypatch.setattr(identity.asyncio, "timeout", RecordingTimeout)
    with refused():
        run(identity.PodFacts(Reader(None)).require(peer()))
    assert deadlines == [5]


def test_pod_facts_accepts_the_defaulted_absent_fields() -> None:
    value = pod(metadata__deletionTimestamp=ABSENT)
    assert identity.PodFacts(Reader(value)) is not None
    run(identity.PodFacts(Reader(value)).require(peer()))
    # An absent hostNetwork defaults to the accepted false; a present true refuses.
    run(identity.PodFacts(Reader(pod(spec__hostNetwork=ABSENT))).require(peer()))
    with refused():
        run(identity.PodFacts(Reader(pod(spec__hostNetwork=True))).require(peer()))
    # The guard is identity to False, so an integer 0 is not hostNetwork=false.
    with refused():
        run(identity.PodFacts(Reader(pod(spec__hostNetwork=0))).require(peer()))


def test_register_enforces_the_peer_cap(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(identity, "_MAX_PEERS", 2)
    second = peer(launch_id=OTHER_LAUNCH, pod_uid=OTHER_UID, peer_ip="10.0.0.2")
    third = peer(launch_id=THIRD_LAUNCH, pod_uid=THIRD_UID, peer_ip="10.0.0.3")

    async def scenario() -> None:
        facts = Facts()
        registry = identity.PeerRegistry(facts)
        await registry.register(peer())
        await registry.register(second)
        with refused():
            await registry.register(third)
        # The facts read happens before the cap check, so the refused peer was
        # still observed even though it was not recorded.
        assert facts.calls == [peer(), second, third]
        # An identical repeat names an already-known launch, so it stays inert.
        await registry.register(peer())
        assert set(registry._by_launch) == {LAUNCH, OTHER_LAUNCH}
        await registry.recheck(peer())
        await registry.recheck(second)

    run(scenario())


def test_withdraw_forgets_only_the_named_launch_and_its_address() -> None:
    other = peer(launch_id=OTHER_LAUNCH, pod_uid=OTHER_UID, peer_ip="10.0.0.2")

    async def scenario() -> None:
        registry = identity.PeerRegistry(Facts())
        await registry.register(peer())
        await registry.register(other)
        registry.withdraw(LAUNCH)
        assert LAUNCH not in registry._by_launch
        assert "127.0.0.1" not in registry._by_address
        assert OTHER_LAUNCH in registry._by_launch
        with refused():
            await registry.recheck(peer())
        await registry.recheck(other)

    run(scenario())


def test_withdraw_of_an_unknown_or_replaced_launch_is_inert() -> None:
    replacement = peer(launch_id=OTHER_LAUNCH, pod_name="ordinary", pod_uid=OTHER_UID)

    async def scenario() -> None:
        registry = identity.PeerRegistry(Facts())
        await registry.register(peer())
        await registry.register(replacement)
        registry.withdraw(LAUNCH)  # already replaced, not present
        assert registry._by_address["127.0.0.1"] == replacement
        await registry.recheck(replacement)
        registry.withdraw("b0000000-0000-4000-8000-0000000000ff")
        assert registry._by_launch == {OTHER_LAUNCH: replacement}

    run(scenario())


def test_capture_enforces_the_connection_cap(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(identity, "_MAX_CONNECTIONS", 1)
    other = peer(launch_id=OTHER_LAUNCH, pod_uid=OTHER_UID, peer_ip="10.0.0.2")

    async def scenario() -> None:
        registry = identity.PeerRegistry(Facts())
        await registry.register(peer())
        await registry.register(other)

        first = Transport()
        registry.capture(first)
        assert first.close_calls == 0

        second = Transport(peername=("10.0.0.2", 1))
        registry.capture(second)
        assert second.close_calls == 1
        assert second not in registry._connections
        assert len(registry._connections) == 1
        # The bound connection is the only one and still resolves to its peer.
        assert registry._connections[first] == peer()

    run(scenario())


def test_owner_refuses_an_unbound_changed_or_replaced_connection() -> None:
    replacement = peer(launch_id=OTHER_LAUNCH, pod_name="ordinary", pod_uid=OTHER_UID)

    async def scenario() -> None:
        registry = identity.PeerRegistry(Facts())
        await registry.register(peer())

        # Never captured at all.
        with refused():
            await registry.owner(Transport())

        # Captured, then the peer address under the connection changes.
        moved = Transport()
        registry.capture(moved)
        moved.peername = ("10.0.0.2", 40000)
        with refused():
            await registry.owner(moved)

        # Captured, then the trusted registrar hands the address to a new owner.
        reused = Transport()
        registry.capture(reused)
        await registry.register(replacement)
        with refused():
            await registry.owner(reused)

    run(scenario())


def test_peer_bound_runner_wraps_the_server_with_the_same_registry() -> None:
    async def scenario() -> None:
        registry = identity.PeerRegistry(Facts())
        runner = identity.PeerBoundRunner(web.Application(), registry)
        try:
            server = await runner._make_server()
            assert type(server) is identity._PeerServer
            assert server._peers is registry
            assert server.request_handler == runner._app._handle
            assert server._kwargs.get("access_log") is None
            assert server._kwargs.get("auto_decompress") is False
        finally:
            await runner.cleanup()

    run(scenario())
