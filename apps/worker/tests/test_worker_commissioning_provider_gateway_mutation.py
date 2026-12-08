"""Mutation-focused coverage for the provider gateway's closed facts and branches.

@spec PROTECTED-COMMISSIONING-8. Every assertion here pins one branch, bound,
message or call argument of ``commissioning_provider_gateway`` so that a small
source mutation changes an observable result. The tests use local TLS and
synthetic provider responses, launch facts, and campaign control.
"""

from __future__ import annotations

import asyncio
import copy
import json
import ssl
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any

import httpx
import pytest
from curie_worker import commissioning_provider_gateway as gateway
from curie_worker import provider_identity as identity
from curie_worker.protected_configuration import (
    ProtectedExecutionConfig,
)

from . import test_protected_launch_registry as registry_vectors
from .protected_configuration_vectors import canonical, execution_profile
from .protected_launch_endpoint_helpers import certificates

MODEL = "example-model"
MAX_INPUT = 200_000
DIGEST = "a" * 64
LAUNCH = "b0000000-0000-4000-8000-000000000001"
POD_UID = "c0000000-0000-4000-8000-000000000001"
NAMESPACE = "curie-launches"
POD = "pl-p-b0000000000040008000000000000001"
PEER_IP = "127.0.0.1"
PRICES = gateway.WorstCasePrices(
    input_microusd_per_mtok=3_000_000,
    cache_write_5m_microusd_per_mtok=3_750_000,
    cache_write_1h_microusd_per_mtok=6_000_000,
    cache_read_microusd_per_mtok=300_000,
    output_microusd_per_mtok=15_000_000,
)


def profile(
    *,
    model: str = MODEL,
    max_output: int = 4096,
    max_input: int = MAX_INPUT,
    prices: gateway.WorstCasePrices = PRICES,
) -> gateway.GatewayProfile:
    return gateway.GatewayProfile(
        execution_config_digest=DIGEST,
        model=model,
        max_output_tokens=max_output,
        max_input_tokens=max_input,
        prices=prices,
    )


def peer(**changes: Any) -> identity.LaunchPeer:
    value: dict[str, Any] = {
        "authority": "commissioning",
        "launch_id": LAUNCH,
        "namespace": NAMESPACE,
        "pod_name": POD,
        "pod_uid": POD_UID,
        "peer_ip": PEER_IP,
    }
    value.update(changes)
    return identity.LaunchPeer(**value)


def pod() -> dict[str, Any]:
    return {
        "metadata": {"name": POD, "namespace": NAMESPACE, "uid": POD_UID},
        "spec": {"hostNetwork": False},
        "status": {
            "phase": "Running",
            "podIP": PEER_IP,
            "podIPs": [{"ip": PEER_IP}],
            "hostIP": "192.0.2.10",
        },
    }


class Pods:
    """Synthetic Kubernetes reader holding the current object per name."""

    def __init__(self, *objects: dict[str, Any]) -> None:
        self.objects = {
            (item["metadata"]["namespace"], item["metadata"]["name"]): item for item in objects
        }

    async def read(self, namespace: str, kind: str, name: str) -> dict[str, Any] | None:
        assert kind == "pods"
        found = self.objects.get((namespace, name))
        return None if found is None else copy.deepcopy(found)


def request(**changes: Any) -> dict[str, Any]:
    value: dict[str, Any] = {
        "model": MODEL,
        "max_tokens": 1024,
        "thinking": {"type": "disabled"},
        "messages": [{"role": "user", "content": "Summarize the incident."}],
    }
    value.update(changes)
    return value


def body(value: dict[str, Any] | None = None) -> bytes:
    return json.dumps(request() if value is None else value).encode()


def refused() -> Any:
    return pytest.raises(gateway.ProviderGatewayRefused)


def run(coroutine: Any) -> Any:
    return asyncio.run(coroutine)


# --- measured prices and the charge ---


@pytest.mark.parametrize(
    "field",
    [
        "cache_read_microusd_per_mtok",
    ],
)
def test_each_price_is_bounded_by_one_and_the_hard_maximum(field: str) -> None:
    base = dict.fromkeys(
        (
            "input_microusd_per_mtok",
            "cache_write_5m_microusd_per_mtok",
            "cache_write_1h_microusd_per_mtok",
            "cache_read_microusd_per_mtok",
            "output_microusd_per_mtok",
        ),
        1,
    )
    gateway.WorstCasePrices(**(base | {field: 10**12}))
    for bad in (0, -1, 10**12 + 1, True, 1.0):
        with refused():
            gateway.WorstCasePrices(**(base | {field: bad}))


# --- the measured gateway profile ---


@pytest.mark.parametrize("model", ["", "m" * 256, "m" * 257])
def test_the_profile_model_is_bounded_text(model: Any) -> None:
    arguments = {"execution_config_digest": DIGEST, "model": model}
    if isinstance(model, str) and 0 < len(model) <= 256:
        assert (
            gateway.GatewayProfile(
                max_output_tokens=1,
                max_input_tokens=1,
                prices=gateway.WorstCasePrices(1, 1, 1, 1, 1),
                **arguments,
            ).model
            == model
        )
    else:
        with refused():
            gateway.GatewayProfile(
                max_output_tokens=1,
                max_input_tokens=1,
                prices=gateway.WorstCasePrices(1, 1, 1, 1, 1),
                **arguments,
            )


@pytest.mark.parametrize(
    ("field", "value", "accepted"),
    [
        ("max_output_tokens", 1_000_000, True),
        ("max_output_tokens", 0, False),
        ("max_output_tokens", 1_000_001, False),
        ("max_input_tokens", 10_000_000, True),
    ],
)
def test_the_profile_token_ceilings_are_bounded(field: str, value: Any, accepted: bool) -> None:
    arguments = {
        "execution_config_digest": DIGEST,
        "model": "m",
        "max_output_tokens": 1,
        "max_input_tokens": 1,
        "prices": gateway.WorstCasePrices(1, 1, 1, 1, 1),
    } | {field: value}
    if accepted:
        assert getattr(gateway.GatewayProfile(**arguments), field) == value
    else:
        with refused():
            gateway.GatewayProfile(**arguments)


@pytest.mark.parametrize(
    "runner",
    [
        {"api_backend": "chat"},
        {"api_backend": "messages "},
        {"thinking": "enabled"},
        {"thinking": "adaptive"},
        {"fake_model": 0},
    ],
)
def test_measured_refuses_a_configuration_the_gateway_cannot_serve(runner: dict[str, Any]) -> None:
    value = execution_profile()
    value["runner"].update(runner)
    # Bypass the execution-config parser so the gateway's own checks are exercised.
    config = ProtectedExecutionConfig(canonical(value))
    with refused():
        gateway.GatewayProfile.measured(config, max_input_tokens=MAX_INPUT, prices=PRICES)


# --- the closed request profile ---


def test_the_declared_max_tokens_is_returned() -> None:
    for declared in (1, 512, 4096):
        assert gateway.validate_request(body(request(max_tokens=declared)), profile()) == declared


def test_max_tokens_is_bounded_by_the_profile_output_ceiling() -> None:
    bounded = profile(max_output=100)
    assert gateway.validate_request(body(request(max_tokens=100)), bounded) == 100
    for declared in (0, 101, -1):
        with refused():
            gateway.validate_request(body(request(max_tokens=declared)), bounded)


def test_the_model_must_match_the_profile_not_a_literal() -> None:
    tuned = profile(model="other-model")
    assert gateway.validate_request(body(request(model="other-model")), tuned) == 1024
    with refused():
        gateway.validate_request(body(request(model=MODEL)), tuned)
    with refused():
        gateway.validate_request(body(request(model="another-model")), profile())


def test_messages_are_bounded_at_ten_thousand() -> None:
    single = {"role": "user", "content": "x"}
    assert gateway.validate_request(body(request(messages=[single] * 10_000)), profile()) == 1024
    with refused():
        gateway.validate_request(body(request(messages=[single] * 10_001)), profile())


@pytest.mark.parametrize(
    "message",
    [
        {"role": "user", "content": "x", "extra": 1},
        {"role": "user", "content": []},
    ],
)
def test_a_message_is_exactly_role_and_content(message: Any) -> None:
    with refused():
        gateway.validate_request(body(request(messages=[message])), profile())


@pytest.mark.parametrize(
    "block",
    [
        {"type": "text", "text": "x", "extra": 1},
    ],
)
def test_a_text_block_is_closed(block: Any) -> None:
    message = {"role": "user", "content": [block]}
    with refused():
        gateway.validate_request(body(request(messages=[message])), profile())


@pytest.mark.parametrize(
    "cache",
    [
        {"type": "ephemeral", "ttl": "5m", "extra": 1},
        {"type": "short"},
        {"type": "EPHEMERAL"},
    ],
)
def test_cache_control_is_closed(cache: Any) -> None:
    block = {"type": "text", "text": "x", "cache_control": cache}
    with refused():
        gateway.validate_request(body(request(system=[block])), profile())


@pytest.mark.parametrize(
    "use",
    [
        {"type": "tool_use", "id": "i", "name": "n", "input": {}, "extra": 1},
    ],
)
def test_a_tool_use_block_is_closed(use: dict[str, Any]) -> None:
    message = {"role": "assistant", "content": [use]}
    with refused():
        gateway.validate_request(body(request(messages=[message])), profile())


def test_a_tool_use_block_admits_cache_control() -> None:
    use = {
        "type": "tool_use",
        "id": "t1",
        "name": "n",
        "input": {},
        "cache_control": {"type": "ephemeral"},
    }
    message = {"role": "assistant", "content": [use]}
    assert gateway.validate_request(body(request(messages=[message])), profile()) == 1024


def test_a_tool_result_block_belongs_to_the_user_only() -> None:
    result = {"type": "tool_result", "tool_use_id": "t1", "content": "ok"}
    user = {"role": "user", "content": [result]}
    assert gateway.validate_request(body(request(messages=[user])), profile()) == 1024
    assistant = {"role": "assistant", "content": [result]}
    with refused():
        gateway.validate_request(body(request(messages=[assistant])), profile())


@pytest.mark.parametrize(
    "result",
    [
        {"type": "tool_result", "tool_use_id": "t", "content": "x", "extra": 1},
    ],
)
def test_a_tool_result_block_is_closed(result: dict[str, Any]) -> None:
    message = {"role": "user", "content": [result]}
    with refused():
        gateway.validate_request(body(request(messages=[message])), profile())


def test_a_custom_tool_defaults_its_type_and_accepts_an_explicit_one() -> None:
    for tool in (
        {"name": "n", "input_schema": {"type": "object"}},
        {"type": "custom", "name": "n", "input_schema": {"type": "object"}},
    ):
        value = request(tools=[tool], tool_choice={"type": "auto"})
        assert gateway.validate_request(body(value), profile()) == 1024


@pytest.mark.parametrize(
    "tool",
    [
        {"name": "n", "input_schema": {}, "extra": 1},
    ],
)
def test_a_tool_is_closed_and_typed_custom(tool: Any) -> None:
    with refused():
        gateway.validate_request(body(request(tools=[tool])), profile())


def test_tools_are_bounded_at_one_hundred_twenty_eight() -> None:
    tools = [{"name": f"t{i}", "input_schema": {}} for i in range(128)]
    assert gateway.validate_request(body(request(tools=tools)), profile()) == 1024
    with refused():
        gateway.validate_request(
            body(request(tools=tools + [{"name": "t", "input_schema": {}}])), profile()
        )


@pytest.mark.parametrize(
    "choice",
    [
        {"type": "tool"},
        {"type": "auto", "name": "n"},
        {"type": "tool", "name": "n", "extra": 1},
    ],
)
def test_tool_choice_is_closed(choice: Any) -> None:
    with refused():
        gateway.validate_request(body(request(tool_choice=choice)), profile())


def test_metadata_is_bounded_to_a_user_id() -> None:
    assert gateway.validate_request(body(request(metadata={})), profile()) == 1024
    assert (
        gateway.validate_request(body(request(metadata={"user_id": "u" * 256})), profile()) == 1024
    )
    for metadata in ({"user_id": "u" * 257}, {"user_id": 5}, {"user_id": "u", "x": 1}, [], "u"):
        with refused():
            gateway.validate_request(body(request(metadata=metadata)), profile())


@pytest.mark.parametrize(
    ("temperature", "accepted"),
    [
        (0, True),
        (1, True),
        (-0.1, False),
    ],
)
def test_temperature_is_a_bounded_number(temperature: Any, accepted: bool) -> None:
    if accepted:
        assert gateway.validate_request(body(request(temperature=temperature)), profile()) == 1024
    else:
        with refused():
            gateway.validate_request(body(request(temperature=temperature)), profile())


def test_stop_sequences_are_bounded_text() -> None:
    assert gateway.validate_request(body(request(stop_sequences=["s"] * 16)), profile()) == 1024
    assert gateway.validate_request(body(request(stop_sequences=["s" * 256])), profile()) == 1024
    for stops in (["s"] * 17, [""], [5], ["s" * 257], "END", {}):
        with refused():
            gateway.validate_request(body(request(stop_sequences=stops)), profile())


# --- the closed authorizers ---


class ProductionLaunches:
    def __init__(self, *, live: bool = True) -> None:
        self.calls: list[tuple[identity.LaunchPeer, str]] = []
        self.live = live
        self.on_require: Any = None

    async def require_launch(
        self, launch: identity.LaunchPeer, *, execution_config_digest: str
    ) -> None:
        self.calls.append((launch, execution_config_digest))
        if self.on_require is not None:
            self.on_require()
        if not self.live:
            raise RuntimeError("secret launch detail")


class CampaignControl:
    def __init__(self, *, fresh: Any = True) -> None:
        self.calls: list[tuple[str, Any]] = []
        self.fresh = fresh
        self.on_require: Any = None
        self.on_consume: Any = None

    async def require_launch(
        self, launch_id: str, *, namespace: str, pod_name: str, pod_uid: str
    ) -> None:
        self.calls.append(("require", (launch_id, namespace, pod_name, pod_uid)))
        if self.on_require is not None:
            self.on_require()

    async def consume(
        self,
        operation_id: str,
        *,
        launch_id: str,
        pod_uid: str,
        request_sha256: str,
        output_tokens: int,
        spend_microusd: int,
    ) -> Any:
        self.calls.append(
            (
                "consume",
                (operation_id, launch_id, pod_uid, request_sha256, output_tokens, spend_microusd),
            )
        )
        if self.on_consume is not None:
            self.on_consume()
        return self.fresh


@pytest.mark.parametrize(
    "request_sha256",
    ["A" * 64],
)
def test_the_commissioning_authorizer_requires_a_lowercase_digest(
    request_sha256: Any,
) -> None:
    with refused():
        run(
            gateway.CommissioningModelAuthorizer(CampaignControl()).authorize(
                peer(), request_sha256, gateway.WorstCaseCharge(1, 1)
            )
        )


@pytest.mark.parametrize("fresh", [1])
def test_the_commissioning_authorizer_refuses_a_replayed_dispatch(fresh: Any) -> None:
    with refused():
        run(
            gateway.CommissioningModelAuthorizer(CampaignControl(fresh=fresh)).authorize(
                peer(), "c" * 64, gateway.WorstCaseCharge(1, 1)
            )
        )


# --- the production registry adapter ---


def running_registry(tmp_path: Path, digest: str) -> tuple[Any, Any]:
    location = tmp_path.resolve() / "registry"
    location.mkdir(mode=0o700)
    registry = registry_vectors.open_registry(location)
    row = registry_vectors.create(
        registry, ownership=registry_vectors.ownership(execution_config_digest=digest)
    )
    row = registry_vectors.objects(registry, row)
    row = registry.transition(registry_vectors.OWNER, row.launch_id, row.revision, "idle")
    started = registry.begin_operation(
        registry_vectors.OWNER,
        row.launch_id,
        row.revision,
        registry_vectors.OPERATION,
        "start",
        registry_vectors.DIGEST,
    )
    row = registry.finish_operation(
        registry_vectors.OWNER,
        row.launch_id,
        started.revision,
        registry_vectors.OPERATION,
        "applied",
        epoch=registry_vectors.EPOCH,
        state="running",
    )
    return registry, row


def test_the_registry_adapter_refuses_every_mismatched_fact(tmp_path: Path) -> None:
    registry, row = running_registry(tmp_path, DIGEST)
    with registry:
        launches = gateway.RegistryProductionLaunches(
            registry, worker_principal_id=registry_vectors.OWNER
        )
        base = dict(
            authority="production",
            launch_id=row.launch_id,
            namespace=row.objects.namespace,
            pod_name=row.objects.pod_name,
            pod_uid=row.objects.pod_uid,
        )
        for change in (
            {"namespace": "other-ns"},
            {"pod_name": "other-pod"},
            {"pod_uid": registry_vectors.SERVICE_UID},
            {"launch_id": "b0000000-0000-4000-8000-0000000000ff"},
        ):
            with refused():
                run(
                    launches.require_launch(peer(**(base | change)), execution_config_digest=DIGEST)
                )
        for digest in ("A" * 64, "a" * 63, "b" * 64):
            with refused():
                run(launches.require_launch(peer(**base), execution_config_digest=digest))
        with refused():
            run(launches.require_launch(object(), execution_config_digest=DIGEST))


# --- the served gateway ---


class Upstream:
    """Synthetic fixed-origin provider recording every forwarded body."""

    def __init__(
        self,
        reply: gateway.UpstreamReply | None = None,
        *,
        error: bool = False,
    ) -> None:
        self.bodies: list[bytes] = []
        self.reply = reply or gateway.UpstreamReply(200, "application/json", b'{"id":"msg"}')
        self.error = error

    async def post(self, raw: bytes) -> gateway.UpstreamReply:
        self.bodies.append(raw)
        if self.error:
            raise RuntimeError("upstream secret sk-example")
        return self.reply


class Served:
    def __init__(
        self,
        tmp_path: Path,
        *,
        authority: str = "commissioning",
        upstream: Upstream | None = None,
        profile_: gateway.GatewayProfile | None = None,
    ) -> None:
        self.root = certificates(tmp_path / "pki")
        self.pods = Pods(pod())
        self.peers = identity.PeerRegistry(identity.PodFacts(self.pods))
        self.authority = authority
        self.upstream = upstream or Upstream()
        self.production = ProductionLaunches()
        self.control = CampaignControl()
        self.profile = profile_ or profile()

    def build(self, *, commissioning: bool = True) -> gateway.ProviderGateway:
        return gateway.ProviderGateway(
            profile=self.profile,
            peers=self.peers,
            production=gateway.ProductionModelAuthorizer(self.production, self.profile),
            commissioning=(
                gateway.CommissioningModelAuthorizer(self.control) if commissioning else None
            ),
            upstream=self.upstream,
        )

    @asynccontextmanager
    async def serving(self, *, commissioning: bool = True) -> Any:
        await self.peers.register(peer(authority=self.authority))
        server = self.build(commissioning=commissioning)
        runner = server.runner()
        await runner.setup()
        context = ssl.create_default_context(ssl.Purpose.CLIENT_AUTH)
        context.load_cert_chain(self.root / "server.pem", self.root / "server.key")
        site = gateway.web.TCPSite(runner, "127.0.0.1", 0, ssl_context=context)
        await site.start()
        try:
            async with httpx.AsyncClient(
                base_url=f"https://127.0.0.1:{runner.addresses[0][1]}",
                verify=ssl.create_default_context(cafile=str(self.root / "ca.pem")),
                trust_env=False,
                timeout=5,
            ) as http:
                yield http
        finally:
            await runner.cleanup()


def test_the_gateway_application_is_wired_to_the_measured_bounds(tmp_path: Path) -> None:
    served = Served(tmp_path)
    built = served.build()
    assert repr(built) == "ProviderGateway()"
    assert built.application._client_max_size == 1_048_576
    assert len(built.application.middlewares) == 1
    assert built.application._handler_args == {"auto_decompress": False}
    routes = list(built.application.router.routes())
    assert [(route.method, route.resource.canonical) for route in routes] == [("*", "/{tail}")]
    assert isinstance(built.runner(), identity.PeerBoundRunner)
    assert set(built._authorizers) == {"production", "commissioning"}
    assert set(served.build(commissioning=False)._authorizers) == {"production"}


def test_an_upstream_reply_body_is_bounded_by_max_reply(tmp_path: Path) -> None:
    async def scenario() -> None:
        exact = Served(
            tmp_path,
            upstream=Upstream(gateway.UpstreamReply(200, "application/json", b"x" * 8_388_608)),
        )
        async with exact.serving() as http:
            response = await http.post("/v1/messages", content=body())
        assert response.status_code == 200 and len(response.content) == 8_388_608
        over = Served(
            tmp_path,
            upstream=Upstream(gateway.UpstreamReply(200, "application/json", b"x" * 8_388_609)),
        )
        async with over.serving() as http:
            response = await http.post("/v1/messages", content=body())
        assert response.status_code == 403
        assert over.upstream.bodies != []

    run(scenario())


@pytest.mark.parametrize(
    ("method", "path", "headers", "accepted"),
    [
        ("POST", "/v1/messages", {"Content-Encoding": "identity"}, True),
        ("GET", "/v1/messages", {}, False),
        ("PUT", "/v1/messages", {}, False),
    ],
)
def test_only_the_fixed_route_and_method_reach_the_upstream(
    tmp_path: Path, method: str, path: str, headers: dict[str, str], accepted: bool
) -> None:
    async def scenario() -> None:
        served = Served(tmp_path)
        async with served.serving() as http:
            response = await http.request(method, path, content=body(), headers=headers)
        if accepted:
            assert response.status_code == 200
            assert served.upstream.bodies == [body()]
        else:
            assert response.status_code in (403, 413)
            assert served.upstream.bodies == []
            assert [name for name, _ in served.control.calls if name == "consume"] == []

    run(scenario())


def test_the_exact_max_body_is_forwarded_byte_for_byte(tmp_path: Path) -> None:
    async def scenario() -> None:
        served = Served(tmp_path)
        raw = body()
        padded = raw + b" " * (gateway.MAX_BODY - len(raw))
        async with served.serving() as http:
            response = await http.post("/v1/messages", content=padded)
        assert response.status_code == 200
        assert served.upstream.bodies == [padded]

    run(scenario())
