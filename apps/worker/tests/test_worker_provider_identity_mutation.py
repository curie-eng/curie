"""Mutation-killing unit tests for the provider gateway launch identity.

@spec PROTECTED-COMMISSIONING-8. These complement the real-TLS tests in
``test_provider_identity.py``: here every aiohttp server, TLS transport and
Kubernetes reader is a small hand-written fake, so the closed guards, the exact
constants, the call arguments and every refusal path can be asserted directly.
"""

from __future__ import annotations

import asyncio
import dataclasses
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


def test_a_refusal_is_one_fixed_anonymous_error() -> None:
    error = identity.PeerIdentityRefused()
    assert str(error) == "provider gateway peer identity refused"
    assert error.args == ("provider gateway peer identity refused",)
    assert error.__cause__ is None and error.__context__ is None

    with pytest.raises(identity.PeerIdentityRefused) as caught:
        identity._refuse()
    assert str(caught.value) == "provider gateway peer identity refused"
    assert caught.value.args == ("provider gateway peer identity refused",)
    assert caught.value.__cause__ is None and caught.value.__context__ is None


def test_authorities_are_the_closed_pair() -> None:
    assert identity.AUTHORITIES == ("production", "commissioning")


def test_the_public_surface_is_exactly_the_documented_names() -> None:
    assert identity.__all__ == [
        "AUTHORITIES",
        "LaunchPeer",
        "PeerBoundRunner",
        "PeerIdentityRefused",
        "PeerRegistry",
        "PodFacts",
        "PodReader",
        "peer_address",
    ]


@pytest.mark.parametrize("authority", ["production", "commissioning"])
def test_every_authority_is_accepted_by_a_launch_peer(authority: str) -> None:
    assert peer(authority=authority).authority == authority


@pytest.mark.parametrize("authority", ["", "Production", "commissioning ", "operator", "dev"])
def test_no_other_authority_spelling_is_accepted(authority: str) -> None:
    with refused():
        peer(authority=authority)


def test_require_only_passes_a_truthy_condition() -> None:
    assert identity._require(True) is None
    assert identity._require(1) is None
    with refused():
        identity._require(False)
    with refused():
        identity._require(0)
    with refused():
        identity._require(None)


@pytest.mark.parametrize(
    "value",
    [
        LAUNCH,
        OTHER_LAUNCH,
        "00000000-0000-0000-0000-000000000000",
    ],
)
def test_uuid_accepts_only_canonical_lowercase_text(value: str) -> None:
    assert identity._uuid(value) is None


@pytest.mark.parametrize(
    "value",
    [
        LAUNCH.upper(),
        LAUNCH.replace("-", ""),
        LAUNCH + "0",
        LAUNCH[:-1],
        "z" * 36,
        " " + LAUNCH[1:],
        "{" + LAUNCH[1:],
    ],
)
def test_uuid_refuses_non_canonical_spellings(value: str) -> None:
    with refused():
        identity._uuid(value)


@pytest.mark.parametrize("value", [None, 1, b"x" * 36, LAUNCH.encode(), 3.0])
def test_uuid_refuses_non_strings(value: Any) -> None:
    with refused():
        identity._uuid(value)


def test_address_normalizes_to_the_compressed_native_form() -> None:
    assert identity._address("127.0.0.1") == "127.0.0.1"
    assert identity._address("0.0.0.0") == "0.0.0.0"
    assert identity._address("2001:db8::1") == "2001:db8::1"
    assert identity._address("2001:0db8:0:0:0:0:0:1") == "2001:db8::1"
    # An IPv4-mapped IPv6 spelling is reduced to the native IPv4 form.
    assert identity._address("::ffff:127.0.0.1") == "127.0.0.1"
    assert identity._address("::ffff:192.0.2.7") == "192.0.2.7"


@pytest.mark.parametrize(
    "value",
    [
        "fe80::1%eth0",
        "127.0.0.1%lo",
        "not-an-ip",
        "127.000.000.001",
        "2001:db8::1::2",
        "",
    ],
)
def test_address_refuses_scoped_or_malformed_text(value: str) -> None:
    with refused():
        identity._address(value)


@pytest.mark.parametrize("value", [None, 1, b"127.0.0.1", ["127.0.0.1"]])
def test_address_refuses_non_strings(value: Any) -> None:
    with refused():
        identity._address(value)


@pytest.mark.parametrize(
    ("value", "accepted"),
    [
        ("a", True),
        ("0", True),
        ("a-b", True),
        ("a" * 63, True),
        ("a" * 64, False),
        ("A", False),
        ("a_b", False),
        ("-a", False),
        ("a-", False),
        ("", False),
    ],
)
def test_dns_label_shape(value: str, accepted: bool) -> None:
    matched = identity._DNS_LABEL.fullmatch(value) is not None
    assert matched is accepted


def test_the_registry_caps_are_the_documented_values() -> None:
    assert identity._MAX_PEERS == 256
    assert identity._MAX_CONNECTIONS == 1024


def test_a_launch_peer_is_frozen_and_never_echoes_its_fields() -> None:
    value = peer(authority="production", peer_ip="192.0.2.7")
    assert repr(value) == "LaunchPeer()"
    assert str(value) == repr(value)
    assert LAUNCH not in repr(value)
    assert POD_UID not in repr(value)
    assert dataclasses.is_dataclass(value)
    with pytest.raises(dataclasses.FrozenInstanceError):
        value.authority = "commissioning"  # type: ignore[misc]


def test_a_launch_peer_has_value_semantics() -> None:
    assert peer() == peer()
    assert hash(peer()) == hash(peer())
    assert peer() != peer(pod_uid=OTHER_UID)
    assert len({peer(), peer()}) == 1


@pytest.mark.parametrize(
    "changes",
    [
        {"namespace": "a"},
        {"pod_name": "a" * 63},
        {"pod_name": "pl-p-0"},
        {"peer_ip": "2001:db8::1"},
        {"launch_id": "00000000-0000-0000-0000-000000000000"},
    ],
)
def test_a_launch_peer_accepts_boundary_values(changes: dict[str, Any]) -> None:
    value = peer(**changes)
    for name, expected in changes.items():
        assert getattr(value, name) == expected


@pytest.mark.parametrize("changes", [{"launch_id": LAUNCH}, {"pod_uid": POD_UID}])
def test_a_launch_peer_validates_both_identifiers_by_uuid_shape(
    changes: dict[str, Any],
) -> None:
    # A non-uuid text of exactly 36 characters passes the length guard and has to
    # fail the UUID round-trip instead, for either identifier field.
    field = next(iter(changes))
    with refused():
        peer(**{field: "z" * 36})
    value = peer(**changes)
    assert getattr(value, field) == next(iter(changes.values()))


@pytest.mark.parametrize(
    "peer_ip",
    ["2001:0db8:0:0:0:0:0:1", "::ffff:192.0.2.7", "127.0.0.1 ", " 127.0.0.1", "127.0.0.1\n"],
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


def test_peer_address_reads_the_ssl_object_and_peername_exactly_once() -> None:
    class OneShot:
        def __init__(self) -> None:
            self.names: list[str] = []

        def get_extra_info(self, name: str) -> Any:
            assert name not in self.names, f"read {name} twice"
            self.names.append(name)
            return {"ssl_object": TLS, "peername": ("127.0.0.1", 1)}[name]

    transport = OneShot()
    assert identity.peer_address(transport) == "127.0.0.1"
    assert transport.names == ["ssl_object", "peername"]


@pytest.mark.parametrize(
    "transport",
    [
        None,
        Transport(ssl_object=None),
        Transport(peername="127.0.0.1"),
        Transport(peername=("127.0.0.1",)),
        Transport(peername=()),
        Transport(peername=(1, 2)),
        Transport(peername=(None, 2)),
        Transport(peername=("fe80::1%eth0", 2)),
        Transport(peername=("not-an-ip", 2)),
    ],
)
def test_peer_address_refuses_a_connection_that_is_not_a_tls_peer(transport: Any) -> None:
    with refused():
        identity.peer_address(transport)


def test_pod_facts_requires_a_callable_reader() -> None:
    class Missing:
        read = None

    for value in (object(), Missing(), type("Has", (), {"read": 3})()):
        with refused():
            identity.PodFacts(value)
    reader = Reader(None)
    facts = identity.PodFacts(reader)
    assert repr(facts) == "PodFacts()"
    assert facts._reader is reader


def test_pod_facts_reads_the_peer_namespace_and_name() -> None:
    reader = Reader(None)
    with refused():
        run(identity.PodFacts(reader).require(peer()))
    assert reader.calls == [(NAMESPACE, "pods", POD)]


def test_pod_facts_requires_the_exact_launch_peer_type() -> None:
    reader = Reader(pod())
    with refused():
        run(identity.PodFacts(reader).require(object()))
    assert reader.calls == []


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


def test_pod_facts_matches_the_pod_ips_set_and_the_distinct_host_ip() -> None:
    run(identity.PodFacts(Reader(pod(status__podIPs=[{"ip": "127.0.0.1"}]))).require(peer()))
    run(
        identity.PodFacts(
            Reader(pod(status__podIPs=[{"ip": "192.0.2.9"}, {"ip": "127.0.0.1"}]))
        ).require(peer())
    )
    # The mapped spelling is normalized in the set and still matches the peer.
    run(identity.PodFacts(Reader(pod(status__podIPs=[{"ip": "::ffff:127.0.0.1"}]))).require(peer()))
    # A podIPs set without the peer address refuses even when podIP agrees.
    with refused():
        run(identity.PodFacts(Reader(pod(status__podIPs=[{"ip": "192.0.2.9"}]))).require(peer()))
    # A missing or empty podIPs falls back to the status object itself, which
    # has no per-entry "ip", so neither is a usable observation.
    with refused():
        run(identity.PodFacts(Reader(pod(status__podIPs=ABSENT))).require(peer()))
    with refused():
        run(identity.PodFacts(Reader(pod(status__podIPs=[]))).require(peer()))
    # An absent podIPs with a top-level "ip" is the older single-address shape
    # the fallback accepts: the status object becomes the only entry.
    fallback = pod(status__podIPs=ABSENT, status__ip="::ffff:127.0.0.1")
    run(identity.PodFacts(Reader(fallback)).require(peer()))
    # podIP always has to agree with the peer address.
    with refused():
        run(identity.PodFacts(Reader(pod(status__podIP="127.0.0.2"))).require(peer()))
    with refused():
        run(identity.PodFacts(Reader(pod(status__podIP=ABSENT))).require(peer()))


@pytest.mark.parametrize(
    "host_ip",
    ["127.0.0.1", "::ffff:127.0.0.1"],
)
def test_pod_facts_refuses_a_host_ip_equal_to_the_peer(host_ip: str) -> None:
    with refused():
        run(identity.PodFacts(Reader(pod(status__hostIP=host_ip))).require(peer()))


@pytest.mark.parametrize(
    "broken",
    [
        [],
        {"metadata": {}, "spec": {}, "status": {}},
        {"metadata": {"name": POD, "namespace": NAMESPACE}, "spec": {}, "status": {}},
        {"metadata": {"uid": POD_UID, "name": POD, "namespace": NAMESPACE}, "spec": {}},
        {"metadata": {"uid": POD_UID, "name": POD, "namespace": NAMESPACE}, "status": {}},
        RuntimeError("secret detail"),
    ],
)
def test_pod_facts_refuses_a_malformed_pod(broken: Any) -> None:
    with refused() as caught:
        run(identity.PodFacts(Reader(broken)).require(peer()))
    assert "secret detail" not in str(caught.value)


def test_peer_registry_requires_callable_facts() -> None:
    class Missing:
        require = None

    for value in (object(), Missing(), type("Has", (), {"require": 3})()):
        with refused():
            identity.PeerRegistry(value)
    facts = Facts()
    registry = identity.PeerRegistry(facts)
    assert repr(registry) == "PeerRegistry()"
    assert registry._facts is facts


def test_register_refuses_a_non_peer_and_requires_current_facts() -> None:
    async def scenario() -> None:
        facts = Facts(refuse_for=peer())
        registry = identity.PeerRegistry(facts)
        with refused():
            await registry.register(object())
        assert facts.calls == []
        with refused():
            await registry.register(peer())
        assert facts.calls == [peer()]
        assert registry._by_launch == {}
        assert registry._by_address == {}

    run(scenario())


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


def test_register_replaces_the_previous_address_owner() -> None:
    replacement = peer(launch_id=OTHER_LAUNCH, pod_name="ordinary", pod_uid=OTHER_UID)

    async def scenario() -> None:
        registry = identity.PeerRegistry(Facts())
        await registry.register(peer())
        await registry.register(replacement)
        assert LAUNCH not in registry._by_launch
        assert registry._by_address["127.0.0.1"] == replacement
        with refused():
            await registry.recheck(peer())
        await registry.recheck(replacement)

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


def test_capture_binds_a_registered_owner_and_closes_everything_else() -> None:
    async def scenario() -> None:
        registry = identity.PeerRegistry(Facts())
        await registry.register(peer())

        bound = Transport()
        registry.capture(bound)
        assert bound.close_calls == 0
        assert registry._connections[bound] == peer()

        unregistered = Transport(peername=("10.9.9.9", 1))
        registry.capture(unregistered)
        assert unregistered.close_calls == 1
        assert unregistered not in registry._connections

        # No TLS object, so not a peer at all.
        plaintext = Transport(ssl_object=None)
        registry.capture(plaintext)
        assert plaintext.close_calls == 1
        assert plaintext not in registry._connections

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


def test_recheck_requires_the_registered_identity_and_current_facts() -> None:
    async def scenario() -> None:
        facts = Facts()
        registry = identity.PeerRegistry(facts)
        await registry.register(peer())
        await registry.recheck(peer())
        assert facts.calls == [peer(), peer()]
        with refused():
            await registry.recheck(peer(launch_id=OTHER_LAUNCH, pod_uid=OTHER_UID))
        with refused():
            await registry.recheck(object())

        facts = Facts()
        facts.refuse_at = 2  # the register observation passes, the recheck does not
        registry = identity.PeerRegistry(facts)
        await registry.register(peer())
        with refused():
            await registry.recheck(peer())
        assert facts.calls == [peer(), peer()]

    run(scenario())


def test_owner_returns_the_captured_peer_after_reobservation() -> None:
    async def scenario() -> None:
        facts = Facts()
        registry = identity.PeerRegistry(facts)
        await registry.register(peer())
        transport = Transport()
        registry.capture(transport)

        owner = await registry.owner(transport)
        assert owner == peer()
        # The very object captured for this connection is returned, not a fresh
        # equivalent peer re-resolved from the registry.
        assert owner is registry._connections[transport]
        assert facts.calls == [peer(), peer()]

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


def test_peer_server_captures_the_connection_and_forwards_configuration() -> None:
    async def handler(request: web.Request) -> web.Response:  # pragma: no cover - never called
        return web.Response()

    async def factory(*_args: Any) -> Any:  # pragma: no cover - never called
        return None

    async def scenario() -> None:
        registry = identity.PeerRegistry(Facts())
        await registry.register(peer())

        original = web.Server(handler, request_factory=factory, handler_cancellation=True)
        server = identity._PeerServer(original, registry)
        assert server._peers is registry
        assert server.request_handler is handler
        assert server.request_factory is factory
        assert server.handler_cancellation is True
        assert server._kwargs.get("access_log") is None
        assert server._kwargs.get("auto_decompress") is False

        plain = web.Server(handler)
        plain_server = identity._PeerServer(plain, registry)
        assert plain_server.request_factory == plain.request_factory
        assert plain_server.handler_cancellation is False

        bound = Transport()
        marker = object()
        server.connection_made(marker, bound)
        assert bound.close_calls == 0
        # capture ran and bound the connection to the registered owner.
        assert registry._connections[bound] == peer()
        assert server.connections == [marker]

        unregistered = Transport(peername=("10.9.9.9", 1))
        refused_handler = object()
        server.connection_made(refused_handler, unregistered)
        assert unregistered.close_calls == 1
        assert unregistered not in registry._connections
        # Capture refuses the address, yet base connection_made still tracks it;
        # the capture always runs first, before the base bookkeeping.
        assert server.connections == [marker, refused_handler]

    run(scenario())


def test_peer_bound_runner_requires_a_registry() -> None:
    application = web.Application()
    with refused():
        identity.PeerBoundRunner(application, object())  # type: ignore[arg-type]
    registry = identity.PeerRegistry(Facts())
    runner = identity.PeerBoundRunner(application, registry)
    assert runner._peers is registry
    assert runner._kwargs.get("access_log") is None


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
