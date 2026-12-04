"""Mutation-killing tests for ``curie_worker.reply_sink``.

The module is the neutral egress seam: one ``emit``, one place ``kind`` is
switched, and four small pieces below it -- the observation decorator, the
local tracker sink, the disconnected cluster-message relay and the router that
wires them. These tests pin the branches the behavioural suite in
``test_reply_sink.py`` leaves unasserted: constructor validation, the fixed
relay URL, status-class boundaries, acknowledgement matching, the per-sink
hook fallbacks, the failure-notice rewrite and the exact ``build_reply_sink``
wiring.

No network is used. The cluster relay's ``ClientSession.post`` is replaced with
an in-memory recorder whose response is a minimal async context manager, so
"what left the adapter" is asserted from the arguments rather than from a
live socket.

Async tests run inside ``asyncio.run`` bodies; the repo has no pytest-asyncio
plugin.
"""

from __future__ import annotations

import asyncio
import json
import logging
from typing import Any

import aiohttp
import pytest
from channel_protocol.reply import REPLY_WIRE_VERSION, ReplyAck, ReplyTarget, ReplyUpdate
from curie_channel_gateway.gateway_reply import (
    GatewayReplySink,
    UnconfiguredGatewayReplySink,
)
from curie_channel_gateway.reply_errors import (
    InvalidReplyTargetError,
    MissingAdapterCredentialError,
    RedirectedAdapterEndpointError,
    RejectedAdapterResponseError,
)
from curie_channel_gateway.reply_transport import (
    ADAPTER_SECRET_HEADER,
    REPLY_OBSERVATION_DEPTH,
    BestEffortUnreachableAck,
    HttpReplyAdapter,
)
from curie_worker import failure_notice
from curie_worker import reply_sink as reply_sink_module
from curie_worker.config import WorkerConfig
from curie_worker.reply_sink import (
    CLUSTER_MESSAGE_ADAPTER,
    SLACK_KIND,
    TRACKER_KINDS,
    ObservedReplySink,
    ReplySinkRouter,
    TargetRoute,
    TrackerReplySink,
    _ClusterMessageReplyAdapter,
    build_reply_sink,
)

VALID_REF = "123e4567-e89b-42d3-a456-426614174000"
API_BASE = "http://api.example:8123/api/paper/"
WORKER_TOKEN = "worker-only-cluster-message-token"
RELAY_PATH = "/v1/internal/cluster-message-replies"


# --- fakes -------------------------------------------------------------------


class _FakeContent:
    def __init__(self, chunks: list[bytes]) -> None:
        self._chunks = chunks

    async def iter_any(self):  # noqa: ANN201 - mirrors aiohttp's StreamReader
        for chunk in self._chunks:
            yield chunk


class _FakeResponse:
    """The slice of ``aiohttp.ClientResponse`` the relay reads."""

    def __init__(self, status: int = 200, chunks: list[bytes] | None = None) -> None:
        self.status = status
        self.content = _FakeContent(chunks if chunks is not None else [b"{}"])

    async def __aenter__(self) -> _FakeResponse:
        return self

    async def __aexit__(self, *exc: object) -> bool:
        return False


def _install_post(monkeypatch: pytest.MonkeyPatch, result: object) -> list[dict[str, Any]]:
    """Replace ``ClientSession.post`` and record every call."""

    calls: list[dict[str, Any]] = []

    def fake_post(
        self: aiohttp.ClientSession,
        url: str,
        *,
        data: object = None,
        headers: object = None,
        allow_redirects: bool = True,
        **kwargs: object,
    ) -> object:
        calls.append(
            {
                "url": url,
                "data": data,
                "headers": dict(headers or {}),  # type: ignore[arg-type]
                "allow_redirects": allow_redirects,
                "extra": kwargs,
            }
        )
        if isinstance(result, BaseException):
            raise result
        return result

    monkeypatch.setattr(aiohttp.ClientSession, "post", fake_post)
    return calls


class _BareSink:
    """A reply sink with nothing beyond the one required verb."""

    def __init__(self, ack: ReplyAck | None = None) -> None:
        self.calls: list[tuple[object, object, bool]] = []
        self._ack = ack if ack is not None else ReplyAck(ref="bare")

    async def emit(
        self,
        event: object,
        *,
        route: object,
        best_effort_unreachable: bool = False,
    ) -> ReplyAck:
        self.calls.append((event, route, best_effort_unreachable))
        return self._ack


class _ReasonSink(_BareSink):
    def __init__(self, reason: str | None) -> None:
        super().__init__()
        self.reason = reason
        self.reason_calls: list[tuple[str, object]] = []

    def undeliverable_reason(self, kind: str, route: object) -> str | None:
        self.reason_calls.append((kind, route))
        return self.reason


class _EditsSink(_BareSink):
    def __init__(self, edits: object) -> None:
        super().__init__()
        self.edits = edits
        self.edit_calls: list[tuple[str, object]] = []

    def edits_in_place(self, kind: str, route: object) -> object:
        self.edit_calls.append((kind, route))
        return self.edits


class _FullSink(_BareSink):
    """Both hooks plus the teardown verb, each independently observable."""

    def __init__(
        self,
        *,
        ack: ReplyAck | None = None,
        reason: str | None = "a reason",
        edits: object = False,
    ) -> None:
        super().__init__(ack)
        self.reason = reason
        self.edits = edits
        self.reason_calls: list[tuple[str, object]] = []
        self.edit_calls: list[tuple[str, object]] = []
        self.closed = 0

    def undeliverable_reason(self, kind: str, route: object) -> str | None:
        self.reason_calls.append((kind, route))
        return self.reason

    def edits_in_place(self, kind: str, route: object) -> object:
        self.edit_calls.append((kind, route))
        return self.edits

    async def aclose(self) -> None:
        self.closed += 1


class _ClosableSink(_BareSink):
    def __init__(self) -> None:
        super().__init__()
        self.closed = 0

    async def aclose(self) -> None:
        self.closed += 1


# --- helpers -----------------------------------------------------------------


def _target(kind: str, reply_ref: str | None = "ref-1") -> ReplyTarget:
    return ReplyTarget(
        kind=kind,
        address="agent@example.test",
        conversation_id="thread-1",
        reply_ref=reply_ref,
    )


def _update(kind: str, text: str = "the answer", reply_ref: str | None = "ref-1") -> ReplyUpdate:
    return ReplyUpdate(
        version=REPLY_WIRE_VERSION,
        event="reply.update",
        target=_target(kind, reply_ref=reply_ref),
        text=text,
    )


def _adapter(
    base: str = API_BASE, token: str = WORKER_TOKEN, **kwargs: Any
) -> _ClusterMessageReplyAdapter:
    return _ClusterMessageReplyAdapter(base, token, **kwargs)


# --- constants ---------------------------------------------------------------


def test_kind_constants_are_exact() -> None:
    assert SLACK_KIND == "slack"
    assert TRACKER_KINDS == ("github", "gitlab", "jira")
    assert CLUSTER_MESSAGE_ADAPTER == "curie-cluster-message"


def test_adapter_secret_header_is_the_documented_name() -> None:
    assert ADAPTER_SECRET_HEADER == "X-Curie-Adapter-Secret"


# --- TargetRoute -------------------------------------------------------------


def test_target_route_defaults_to_no_endpoint_and_no_adapter() -> None:
    route = TargetRoute()
    assert route.endpoint is None
    assert route.adapter is None


def test_target_route_is_frozen_and_rejects_extra_fields() -> None:
    route = TargetRoute(endpoint="http://x", adapter="a")
    from pydantic import ValidationError

    with pytest.raises(ValidationError):
        route.adapter = "b"  # type: ignore[misc]
    with pytest.raises(ValidationError):
        TargetRoute(unknown="x")  # type: ignore[call-arg]
    assert route.endpoint == "http://x"
    assert route.adapter == "a"


# --- TrackerReplySink --------------------------------------------------------


def test_tracker_sink_acks_without_a_ref_and_ignores_flags() -> None:
    async def go() -> None:
        sink = TrackerReplySink()
        ack = await sink.emit(
            _update("github", text="streamed text"),
            route=TargetRoute(adapter="some-adapter"),
            best_effort_unreachable=True,
        )
        assert type(ack) is ReplyAck
        assert ack.ref is None
        assert ack.channel is None

    asyncio.run(go())


# --- ObservedReplySink -------------------------------------------------------


def test_observed_sink_wraps_emit_in_observation_at_depth_zero(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    recorded: list[dict[str, Any]] = []

    async def fake_observe(event, *, best_effort_unreachable, call):  # noqa: ANN001, ANN202
        recorded.append(
            {"event": event, "best_effort_unreachable": best_effort_unreachable, "call": call}
        )
        return ReplyAck(ref="observed")

    monkeypatch.setattr(reply_sink_module, "observe_reply", fake_observe)
    inner = _BareSink(ReplyAck(ref="inner"))
    sink = ObservedReplySink(inner)
    event = _update("email")
    route = TargetRoute(adapter="a")

    async def go() -> None:
        ack = await sink.emit(event, route=route, best_effort_unreachable=True)

        assert ack.ref == "observed"
        assert inner.calls == [], "the wrapped sink must go through observation"
        assert len(recorded) == 1
        assert recorded[0]["event"] is event
        assert recorded[0]["best_effort_unreachable"] is True
        # The call thunk forwards the same route and flag to the wrapped sink.
        ack2 = await recorded[0]["call"]()
        assert ack2.ref == "inner"
        assert inner.calls == [(event, route, True)]

    asyncio.run(go())


def test_observed_sink_bypasses_observation_when_depth_is_nonzero(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def fake_observe(*args: object, **kwargs: object) -> ReplyAck:
        raise AssertionError("nested delivery must not re-observe")

    monkeypatch.setattr(reply_sink_module, "observe_reply", fake_observe)
    inner = _BareSink(ReplyAck(ref="inner"))
    sink = ObservedReplySink(inner)
    event = _update("email")
    route = TargetRoute(adapter="a")

    async def go() -> None:
        token = REPLY_OBSERVATION_DEPTH.set(1)
        try:
            ack = await sink.emit(event, route=route, best_effort_unreachable=True)
        finally:
            REPLY_OBSERVATION_DEPTH.reset(token)
        assert ack.ref == "inner"
        assert inner.calls == [(event, route, True)]

    asyncio.run(go())


def test_observed_sink_undeliverable_reason_is_none_without_hook() -> None:
    assert ObservedReplySink(_BareSink()).undeliverable_reason("email", TargetRoute()) is None


def test_observed_sink_undeliverable_reason_forwards_to_the_wrapped_sink() -> None:
    inner = _ReasonSink("gateway identity is unconfigured")
    route = TargetRoute(adapter="a")
    sink = ObservedReplySink(inner)
    assert sink.undeliverable_reason("slack", route) == "gateway identity is unconfigured"
    assert inner.reason_calls == [("slack", route)]


def test_observed_sink_edits_in_place_is_false_without_hook() -> None:
    assert ObservedReplySink(_BareSink()).edits_in_place("slack", TargetRoute()) is False


@pytest.mark.parametrize(
    ("edits", "expected"), [("yes", True), (1, True), (0, False), (None, False)]
)
def test_observed_sink_edits_in_place_coerces_the_hook_to_bool(
    edits: object, expected: bool
) -> None:
    inner = _EditsSink(edits)
    route = TargetRoute(adapter="a")
    result = ObservedReplySink(inner).edits_in_place("slack", route)
    assert result is expected
    assert inner.edit_calls == [("slack", route)]


# --- _ClusterMessageReplyAdapter construction --------------------------------


@pytest.mark.parametrize(
    "base",
    [
        "ftp://api.example",
        "http://",
        "http://api.example/path?x=1",
        "http://api.example/path#frag",
        "not-a-url",
    ],
)
def test_cluster_adapter_refuses_a_bad_api_base(base: str) -> None:
    with pytest.raises(ValueError) as caught:
        _adapter(base)
    assert str(caught.value) == (
        "worker API base URL must be an HTTP(S) URL without query or fragment"
    )


def test_cluster_adapter_strips_trailing_slashes_from_the_base_path() -> None:
    adapter = _adapter("http://api.example:8123/api/paper///")
    try:
        url, canonical = adapter._endpoint_for(VALID_REF)
    finally:
        asyncio.run(adapter.aclose())
    assert url == f"http://api.example:8123/api/paper{RELAY_PATH}/{VALID_REF}"
    assert canonical == VALID_REF


def test_cluster_adapter_stores_the_worker_token_and_timeout() -> None:
    adapter = _adapter(timeout_s=12.5)
    try:
        assert adapter._internal_worker_token == WORKER_TOKEN
        assert adapter._api_base.scheme == "http"
        assert adapter._api_base.netloc == "api.example:8123"
        assert adapter._api_base.path == "/api/paper"
        assert adapter._timeout.total == 12.5
    finally:
        asyncio.run(adapter.aclose())


def test_cluster_adapter_default_timeout_is_thirty_seconds() -> None:
    adapter = _adapter()
    try:
        assert adapter._timeout.total == 30.0
    finally:
        asyncio.run(adapter.aclose())


# --- _endpoint_for -----------------------------------------------------------


@pytest.mark.parametrize(
    ("base", "expected"),
    [
        ("http://api.example", f"http://api.example{RELAY_PATH}/{VALID_REF}"),
        ("http://api.example/", f"http://api.example{RELAY_PATH}/{VALID_REF}"),
        (
            "http://api.example:8123/api/paper",
            f"http://api.example:8123/api/paper{RELAY_PATH}/{VALID_REF}",
        ),
    ],
)
def test_endpoint_for_builds_the_fixed_relay_path(base: str, expected: str) -> None:
    adapter = _adapter(base)
    try:
        url, canonical = adapter._endpoint_for(VALID_REF)
    finally:
        asyncio.run(adapter.aclose())
    assert url == expected
    assert canonical == VALID_REF


def test_endpoint_for_names_a_missing_ref_rather_than_a_bad_uuid() -> None:
    adapter = _adapter()
    try:
        with pytest.raises(InvalidReplyTargetError) as caught:
            adapter._endpoint_for(None)
    finally:
        asyncio.run(adapter.aclose())
    assert str(caught.value) == "cluster message reply_ref is required"
    assert "canonical lowercase UUIDv4" not in str(caught.value)


@pytest.mark.parametrize(
    "reply_ref",
    [
        "http://evil.example",
        "../",
        "a/b",
        VALID_REF.upper(),
        "123e4567-e89b-12d3-a456-426614174000",
        "123e4567e89b42d3a456426614174000",
        "not-a-uuid",
    ],
)
def test_endpoint_for_rejects_any_noncanonical_uuid4(reply_ref: str) -> None:
    adapter = _adapter()
    try:
        with pytest.raises(InvalidReplyTargetError) as caught:
            adapter._endpoint_for(reply_ref)
    finally:
        asyncio.run(adapter.aclose())
    assert str(caught.value) == ("cluster message reply_ref must be a canonical lowercase UUIDv4")


def test_endpoint_for_refuses_without_an_internal_worker_token() -> None:
    adapter = _adapter(token="")
    try:
        with pytest.raises(MissingAdapterCredentialError) as caught:
            adapter._endpoint_for(VALID_REF)
    finally:
        asyncio.run(adapter.aclose())
    assert str(caught.value) == (
        "cluster message relay has no internal worker token; refusing to deliver"
    )


def test_endpoint_for_validates_the_ref_before_the_credential() -> None:
    adapter = _adapter(token="")
    try:
        with pytest.raises(InvalidReplyTargetError):
            adapter._endpoint_for(None)
    finally:
        asyncio.run(adapter.aclose())


# --- _emit over the wire -----------------------------------------------------


def test_emit_posts_the_serialized_event_with_the_worker_token(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls = _install_post(
        monkeypatch, _FakeResponse(chunks=[json.dumps({"ref": VALID_REF}).encode()])
    )
    adapter = _adapter()
    event = _update("slack", text="cluster answer", reply_ref=VALID_REF)

    async def go() -> None:
        try:
            ack = await adapter.emit(event, route=TargetRoute(adapter=CLUSTER_MESSAGE_ADAPTER))
        finally:
            await adapter.aclose()
        assert ack.ref == VALID_REF
        assert len(calls) == 1
        call = calls[0]
        assert call["url"] == f"http://api.example:8123/api/paper{RELAY_PATH}/{VALID_REF}"
        assert call["data"] == event.model_dump_json()
        assert call["headers"] == {
            "Content-Type": "application/json",
            ADAPTER_SECRET_HEADER: WORKER_TOKEN,
        }
        assert call["allow_redirects"] is False

    asyncio.run(go())


@pytest.mark.parametrize("status", [300, 301, 307, 399])
def test_emit_refuses_a_redirect_and_keeps_the_token(
    monkeypatch: pytest.MonkeyPatch, status: int
) -> None:
    _install_post(monkeypatch, _FakeResponse(status=status))
    adapter = _adapter()

    async def go() -> None:
        try:
            with pytest.raises(RedirectedAdapterEndpointError) as caught:
                await adapter.emit(
                    _update("slack", reply_ref=VALID_REF),
                    route=TargetRoute(adapter=CLUSTER_MESSAGE_ADAPTER),
                )
        finally:
            await adapter.aclose()
        message = str(caught.value)
        assert f"answered {status} (redirect)" in message
        assert "internal worker token" in message

    asyncio.run(go())


@pytest.mark.parametrize("status", [400, 404, 410, 500, 599])
def test_emit_refuses_a_rejected_status(monkeypatch: pytest.MonkeyPatch, status: int) -> None:
    _install_post(monkeypatch, _FakeResponse(status=status, chunks=[b"nope"]))
    adapter = _adapter()

    async def go() -> None:
        try:
            with pytest.raises(RejectedAdapterResponseError) as caught:
                await adapter.emit(
                    _update("slack", reply_ref=VALID_REF),
                    route=TargetRoute(adapter=CLUSTER_MESSAGE_ADAPTER),
                )
        finally:
            await adapter.aclose()
        assert type(caught.value) is RejectedAdapterResponseError
        assert str(caught.value) == (
            f"cluster message relay answered {status}; the delivery failed"
        )

    asyncio.run(go())


@pytest.mark.parametrize(
    "payload",
    [
        b'{"ref": "00000000-0000-4000-8000-000000000000"}',
        b"not json",
        b'{"ref": ""}',
        b"[]",
    ],
)
def test_emit_rejects_an_acknowledgement_that_does_not_match(
    monkeypatch: pytest.MonkeyPatch, payload: bytes
) -> None:
    _install_post(monkeypatch, _FakeResponse(chunks=[payload]))
    adapter = _adapter()

    async def go() -> None:
        try:
            with pytest.raises(RejectedAdapterResponseError) as caught:
                await adapter.emit(
                    _update("slack", reply_ref=VALID_REF),
                    route=TargetRoute(adapter=CLUSTER_MESSAGE_ADAPTER),
                )
        finally:
            await adapter.aclose()
        assert type(caught.value) is RejectedAdapterResponseError
        assert str(caught.value) == (
            "cluster message relay acknowledgement did not match the requested reply ref"
        )

    asyncio.run(go())


@pytest.mark.parametrize("error", [aiohttp.ClientConnectionError("refused"), TimeoutError()])
def test_emit_raises_an_unreachable_endpoint_without_the_flag(
    monkeypatch: pytest.MonkeyPatch, error: BaseException
) -> None:
    _install_post(monkeypatch, error)
    adapter = _adapter()

    async def go() -> None:
        try:
            with pytest.raises(type(error)):
                await adapter.emit(
                    _update("slack", reply_ref=VALID_REF),
                    route=TargetRoute(adapter=CLUSTER_MESSAGE_ADAPTER),
                )
        finally:
            await adapter.aclose()

    asyncio.run(go())


def test_emit_completes_best_effort_and_logs_when_unreachable(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    _install_post(monkeypatch, aiohttp.ClientConnectionError("down"))
    adapter = _adapter()
    event = _update("slack", reply_ref=VALID_REF)
    caplog.set_level(logging.WARNING, logger="curie_worker.reply_sink")

    async def go() -> None:
        try:
            ack = await adapter.emit(
                event,
                route=TargetRoute(adapter=CLUSTER_MESSAGE_ADAPTER),
                best_effort_unreachable=True,
            )
        finally:
            await adapter.aclose()
        assert type(ack) is BestEffortUnreachableAck
        assert ack.ref is None

    asyncio.run(go())
    assert "cluster message relay is unreachable" in caplog.text
    assert "reply.update" in caplog.text
    assert "best-effort" in caplog.text


def test_emit_bypasses_observation_when_depth_is_nonzero(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def fake_observe(*args: object, **kwargs: object) -> ReplyAck:
        raise AssertionError("nested delivery must not re-observe")

    monkeypatch.setattr(reply_sink_module, "observe_reply", fake_observe)
    calls = _install_post(
        monkeypatch, _FakeResponse(chunks=[json.dumps({"ref": VALID_REF}).encode()])
    )
    adapter = _adapter()

    async def go() -> None:
        token = REPLY_OBSERVATION_DEPTH.set(1)
        try:
            ack = await adapter.emit(
                _update("slack", reply_ref=VALID_REF),
                route=TargetRoute(adapter=CLUSTER_MESSAGE_ADAPTER),
                best_effort_unreachable=True,
            )
        finally:
            REPLY_OBSERVATION_DEPTH.reset(token)
            await adapter.aclose()
        assert ack.ref == VALID_REF
        assert len(calls) == 1

    asyncio.run(go())


def test_emit_wraps_in_observation_at_depth_zero(monkeypatch: pytest.MonkeyPatch) -> None:
    recorded: list[dict[str, Any]] = []

    async def fake_observe(event, *, best_effort_unreachable, call):  # noqa: ANN001, ANN202
        recorded.append(
            {"event": event, "best_effort_unreachable": best_effort_unreachable, "call": call}
        )
        return ReplyAck(ref="observed")

    monkeypatch.setattr(reply_sink_module, "observe_reply", fake_observe)
    calls = _install_post(monkeypatch, _FakeResponse())
    adapter = _adapter()

    async def go() -> None:
        try:
            ack = await adapter.emit(
                _update("slack", reply_ref=VALID_REF),
                route=TargetRoute(adapter=CLUSTER_MESSAGE_ADAPTER),
                best_effort_unreachable=True,
            )
        finally:
            await adapter.aclose()
        assert ack.ref == "observed"
        assert calls == [], "observation wrapper owns the wire call here"
        assert len(recorded) == 1
        assert recorded[0]["best_effort_unreachable"] is True

    asyncio.run(go())


def test_the_session_is_cached_and_recreated_once_closed() -> None:
    adapter = _adapter()

    async def go() -> None:
        try:
            first = adapter._ensure_session()
            assert adapter._ensure_session() is first
            await first.close()
            second = adapter._ensure_session()
            assert second is not first
            assert second.closed is False
            await adapter.aclose()
            assert adapter._session is None
            await adapter.aclose()
        finally:
            await adapter.aclose()

    asyncio.run(go())


# --- ReplySinkRouter: emit ---------------------------------------------------


def test_router_routes_a_known_kind_to_its_adapter() -> None:
    routed = _BareSink(ReplyAck(ref="gh"))
    default = _BareSink(ReplyAck(ref="default"))
    router = ReplySinkRouter(adapters={"github": routed}, default=default)
    event = _update("github")
    route = TargetRoute(adapter="a")

    async def go() -> None:
        ack = await router.emit(event, route=route)
        assert ack.ref == "gh"
        assert default.calls == []
        assert len(routed.calls) == 1
        assert routed.calls[0][0] is event
        assert routed.calls[0][1] is route
        assert routed.calls[0][2] is False

    asyncio.run(go())


def test_router_routes_an_unknown_kind_to_the_default() -> None:
    routed = _BareSink(ReplyAck(ref="gh"))
    default = _BareSink(ReplyAck(ref="default"))
    router = ReplySinkRouter(adapters={"github": routed}, default=default)
    event = _update("discord")

    async def go() -> None:
        ack = await router.emit(event, route=TargetRoute(adapter="a"))
        assert ack.ref == "default"
        assert routed.calls == []
        assert default.calls[0][0] is event

    asyncio.run(go())


def test_router_copies_the_adapter_map_at_construction() -> None:
    original = _BareSink(ReplyAck(ref="original"))
    replacement = _BareSink(ReplyAck(ref="replacement"))
    adapters: dict[str, Any] = {"github": original}
    router = ReplySinkRouter(adapters=adapters, default=_BareSink())
    adapters["github"] = replacement

    async def go() -> None:
        ack = await router.emit(_update("github"), route=TargetRoute())
        assert ack.ref == "original"
        assert replacement.calls == []

    asyncio.run(go())


def test_router_reserved_adapter_uses_the_cluster_sink_without_rewriting() -> None:
    cluster = _BareSink(ReplyAck(ref="relay"))
    default = _BareSink()
    router = ReplySinkRouter(adapters={"slack": default}, default=default, cluster_message=cluster)
    marked = _update("slack", text="curie-turn-failure: runner-timeout\nthe operator record")

    async def go() -> None:
        ack = await router.emit(marked, route=TargetRoute(adapter=CLUSTER_MESSAGE_ADAPTER))
        assert ack.ref == "relay"
        assert default.calls == []
        # A relay reader is an API key holder and keeps the marked record.
        assert cluster.calls[0][0] is marked
        assert cluster.calls[0][0].text.startswith("curie-turn-failure:")

    asyncio.run(go())


def test_router_reserved_adapter_without_a_cluster_sink_refuses() -> None:
    default = _BareSink()
    router = ReplySinkRouter(adapters={"slack": default}, default=default)

    async def go() -> None:
        with pytest.raises(MissingAdapterCredentialError) as caught:
            await router.emit(
                _update("slack", reply_ref=VALID_REF),
                route=TargetRoute(adapter=CLUSTER_MESSAGE_ADAPTER),
            )
        assert str(caught.value) == ("cluster message relay is not configured; refusing to deliver")
        assert default.calls == []

    asyncio.run(go())


def test_router_replaces_a_failed_turns_record_for_a_person() -> None:
    default = _BareSink()
    router = ReplySinkRouter(adapters={}, default=default)
    marked = _update("email", text="curie-turn-failure: runner-timeout\nthe operator record")

    async def go() -> None:
        await router.emit(marked, route=TargetRoute(adapter="a"))
        delivered = default.calls[0][0]
        assert delivered is not marked
        assert delivered.text == failure_notice.TOO_LONG
        assert "curie-turn-failure" not in delivered.text

    asyncio.run(go())


def test_router_leaves_a_normal_reply_untouched() -> None:
    default = _BareSink()
    router = ReplySinkRouter(adapters={}, default=default)
    normal = _update("email", text="the answer")

    async def go() -> None:
        await router.emit(normal, route=TargetRoute(adapter="a"))
        assert default.calls[0][0] is normal

    asyncio.run(go())


def test_router_forwards_the_best_effort_flag() -> None:
    default = _BareSink()
    router = ReplySinkRouter(adapters={}, default=default)
    route = TargetRoute(adapter="a")

    async def go() -> None:
        await router.emit(_update("email"), route=route, best_effort_unreachable=True)
        assert default.calls[0][1] is route
        assert default.calls[0][2] is True

    asyncio.run(go())


# --- ReplySinkRouter: undeliverable_reason / edits_in_place -------------------


def test_router_undeliverable_reason_is_none_for_the_cluster_route() -> None:
    cluster = _FullSink(reason="must not be consulted")
    router = ReplySinkRouter(
        adapters={"github": _BareSink()}, default=_BareSink(), cluster_message=cluster
    )
    route = TargetRoute(adapter=CLUSTER_MESSAGE_ADAPTER)
    assert router.undeliverable_reason("github", route) is None
    assert cluster.reason_calls == []


def test_router_undeliverable_reason_is_none_without_a_hook() -> None:
    router = ReplySinkRouter(adapters={"email": _BareSink()}, default=_BareSink())
    assert router.undeliverable_reason("email", TargetRoute()) is None


def test_router_undeliverable_reason_forwards_kind_and_route() -> None:
    email = _FullSink(reason="no identity")
    default = _FullSink(reason="default reason")
    router = ReplySinkRouter(adapters={"email": email}, default=default)
    route = TargetRoute(adapter="a")
    assert router.undeliverable_reason("email", route) == "no identity"
    assert email.reason_calls == [("email", route)]
    assert default.reason_calls == []
    # An unknown kind resolves through the default sink.
    assert router.undeliverable_reason("discord", route) == "default reason"
    assert default.reason_calls == [("discord", route)]


def test_router_edits_in_place_is_false_for_the_cluster_route() -> None:
    cluster = _FullSink(edits=True)
    router = ReplySinkRouter(
        adapters={"slack": _FullSink(edits=True)},
        default=_BareSink(),
        cluster_message=cluster,
    )
    route = TargetRoute(adapter=CLUSTER_MESSAGE_ADAPTER)
    assert router.edits_in_place("slack", route) is False
    assert cluster.edit_calls == []


def test_router_edits_in_place_is_false_without_a_hook() -> None:
    router = ReplySinkRouter(adapters={"email": _BareSink()}, default=_BareSink())
    assert router.edits_in_place("email", TargetRoute()) is False


@pytest.mark.parametrize(("edits", "expected"), [("yes", True), (1, True), (0, False)])
def test_router_edits_in_place_forwards_and_coerces(edits: object, expected: bool) -> None:
    email = _FullSink(edits=edits)
    router = ReplySinkRouter(adapters={"email": email}, default=_BareSink())
    route = TargetRoute(adapter="a")
    assert router.edits_in_place("email", route) is expected
    assert email.edit_calls == [("email", route)]


# --- ReplySinkRouter: aclose -------------------------------------------------


def test_router_aclose_closes_every_sink_it_holds() -> None:
    github = _ClosableSink()
    email = _ClosableSink()
    default = _ClosableSink()
    cluster = _ClosableSink()
    router = ReplySinkRouter(
        adapters={"github": github, "email": email},
        default=default,
        cluster_message=cluster,
    )

    async def go() -> None:
        await router.aclose()

    asyncio.run(go())
    assert github.closed == 1
    assert email.closed == 1
    assert default.closed == 1
    assert cluster.closed == 1


def test_router_aclose_skips_a_sink_without_the_verb() -> None:
    router = ReplySinkRouter(adapters={"email": _BareSink()}, default=_BareSink())

    async def go() -> None:
        await router.aclose()

    asyncio.run(go())


def test_router_aclose_without_a_cluster_sink_still_closes_the_rest() -> None:
    github = _ClosableSink()
    default = _ClosableSink()
    router = ReplySinkRouter(adapters={"github": github}, default=default)

    async def go() -> None:
        await router.aclose()

    asyncio.run(go())
    assert github.closed == 1
    assert default.closed == 1


# --- build_reply_sink --------------------------------------------------------


def _config(**overrides: object) -> WorkerConfig:
    base: dict[str, object] = {
        "adapter_credentials": {"a": "secret-a"},
        "channel_gateway_url": "",
        "channel_gateway_token": "",
        "slack_identities": (),
        "api_base_url": "http://api.example:8123/api/paper/",
        "internal_worker_token": WORKER_TOKEN,
    }
    base.update(overrides)
    return WorkerConfig(**base)  # type: ignore[arg-type]


def _identities() -> str:
    return json.dumps(
        [
            {
                "name": "default",
                "app_token_env": "SLACK_APP_TOKEN",
                "bot_token_env": "SLACK_BOT_TOKEN",
            },
            {
                "name": "support",
                "app_token_env": "CURIE_SLACK_APP_TOKEN__1",
                "bot_token_env": "CURIE_SLACK_BOT_TOKEN__1",
            },
        ]
    )


def test_build_without_a_gateway_uses_the_unconfigured_slack_refusal() -> None:
    sink = build_reply_sink(_config())

    async def go() -> None:
        await sink.aclose()

    asyncio.run(go())
    assert type(sink._adapters[SLACK_KIND]) is UnconfiguredGatewayReplySink


def test_build_with_a_gateway_uses_it_with_the_default_identity() -> None:
    sink = build_reply_sink(
        _config(
            channel_gateway_url="http://127.0.0.1:9/gw/",
            channel_gateway_token="gateway-token",
            channel_gateway_allow_insecure=True,
        )
    )

    async def go() -> None:
        await sink.aclose()

    asyncio.run(go())
    gateway = sink._adapters[SLACK_KIND]
    assert type(gateway) is GatewayReplySink
    assert gateway._endpoint == "http://127.0.0.1:9/gw"
    assert gateway._token == "gateway-token"
    assert gateway._identities == ("default",)


def test_build_passes_the_declared_slack_identity_names() -> None:
    sink = build_reply_sink(
        _config(
            channel_gateway_url="http://127.0.0.1:9/gw",
            channel_gateway_token="gateway-token",
            channel_gateway_allow_insecure=True,
            slack_identities=_identities(),
        )
    )

    async def go() -> None:
        await sink.aclose()

    asyncio.run(go())
    assert sink._adapters[SLACK_KIND]._identities == ("default", "support")


def test_build_wires_trackers_default_credentials_and_cluster_relay() -> None:
    sink = build_reply_sink(_config())

    async def go() -> None:
        await sink.aclose()

    asyncio.run(go())
    for kind in TRACKER_KINDS:
        assert type(sink._adapters[kind]) is TrackerReplySink
    assert set(sink._adapters) == {*TRACKER_KINDS, SLACK_KIND}
    assert type(sink._default) is HttpReplyAdapter
    assert sink._default._credentials == {"a": "secret-a"}
    relay = sink._cluster_message
    assert type(relay) is _ClusterMessageReplyAdapter
    assert relay._internal_worker_token == WORKER_TOKEN
    assert relay._api_base.path == "/api/paper"
