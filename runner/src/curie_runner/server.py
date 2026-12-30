"""aiohttp server exposing the ACI channel over HTTP.

Productizes the prototype's aiohttp ``/run`` into the ACI session channel:

- ``GET  /healthz``      liveness (always ok once the process is up)
- ``GET  /status``       session status: done / idle-awaiting-input /
                         classified-failure, plus readiness and turn state
- ``POST /v1/event``     open a turn: body is an ACI ``event`` frame; the
                         response streams outbound NDJSON, ending in a final
- ``POST /v1/steer``     inject a follow-up ACI ``event`` frame into the live
                         turn (same frame type as ``/v1/event``); 409 when no turn
                         is active (the finish-race boundary F1 owns), so the
                         caller falls back to a fresh ``/v1/event``
- ``POST /v1/interrupt`` hard-stop the live turn: body is an ACI ``interrupt``
                         frame; the open turn's final is reclassified to idle
- ``POST /v1/timeout``   mark the exact open turn as timed out and stop it; the
                         opaque epoch is carried only in a response/request header
- ``POST /v1/reset``     discard the conversation and start a fresh model
                         session (eval isolation, #550); 409 while a turn is
                         active. Not an ACI wire frame -- a runner control route,
                         like /status and /healthz, so it takes no body
- ``POST /v1/checkpoint`` capture the managed checkout against a worker-named
                         trusted base commit as a patch plus manifest (ADR
                         0251); optional and runner-private, carries no ACI frame
- ``POST /v1/ui-evidence/index`` the validated index of the optional gitignored UI
                         screenshot evidence, bound to the worker-named base
- ``POST /v1/ui-evidence/image`` the raw bytes of one indexed, unchanged image

One turn consumes the SDK generator at a time (enforced by the runner's turn
lock); steer and interrupt are side-channel injections whose output surfaces on
the open ``/v1/event`` stream, exactly as the PT-2 steering proof showed.
"""

from __future__ import annotations

import asyncio
import contextlib
import hmac
import inspect
import json
import re
import secrets
import time
from collections.abc import Awaitable, Callable, Mapping
from pathlib import Path
from types import MappingProxyType
from typing import TypedDict, cast

from aci_protocol import (
    ATTACHMENT_ACCESS_STATUS_FIELD,
    CHANNEL_READ_STATUS_FIELD,
    TOOL_ACCESS_STATUS_FIELD,
    Event,
    Interrupt,
    SessionStatus,
    parse_inbound,
)
from aiohttp import web
from aiohttp.typedefs import Handler, Middleware
from curie_internal.turn_correlation import TURN_USAGE_FRAME
from curie_telemetry import TRACEPARENT_STREAM_FIELD
from opentelemetry.context import Context
from opentelemetry.trace.propagation.tracecontext import TraceContextTextMapPropagator
from pydantic import ValidationError

from . import ui_evidence
from .executor import EXECUTOR_MODE, ExecuteRefusal, Executor
from .executor import RUNNER_MODE_ENV as RUNNER_MODE_ENV
from .final_answer import FINAL_ANSWER_HEADER
from .memory_rules_context import CONTEXT_PATH as MEMORY_RULES_CONTEXT_PATH
from .memory_rules_context import MAX_ENVELOPE_BYTES as MEMORY_RULES_MAX_ENVELOPE_BYTES
from .memory_rules_context import NOT_SERVED as MEMORY_RULES_NOT_SERVED
from .memory_rules_context import MemoryRulesContextGate
from .memory_rules_context import attached_gate as attached_memory_rules_gate
from .requester_context import (
    CONTEXT_PATH,
    MAX_ENVELOPE_BYTES,
    RequesterContextGate,
    attached_gate,
)
from .session import SessionRunner
from .turn_progress import ProgressCapability
from .workspace_checkpoint import (
    CheckpointRefusal,
    capture_workspace_checkpoint,
    parse_checkpoint_request,
)
from .workspace_snapshot import WorkspaceSnapshot, WorkspaceSnapshotError

_NDJSON = "application/x-ndjson"
_TURN_EPOCH_HEADER = "X-Curie-Turn-Epoch"
_CAPACITY_ADMISSION_HEADER = "X-Curie-Capacity-Admission"
_TURN_EPOCH_MIN_LENGTH = 32
_TURN_EPOCH_MAX_LENGTH = 256

# Authenticated control routes. /healthz and the probe-oriented /status stay
# open so chart probes keep working; the worker reads replacement authority
# from /v1/status with the per-claim bearer token.
_GATED_PATHS = frozenset(
    {
        "/v1/event",
        "/v1/steer",
        "/v1/interrupt",
        "/v1/timeout",
        "/v1/turn-admit",
        "/v1/reset",
        "/v1/snapshot",
        "/v1/checkpoint",
        "/v1/ui-evidence/index",
        "/v1/ui-evidence/image",
        "/v1/status",
        # ADR 0278: the worker's requester context envelope.
        CONTEXT_PATH,
        # #5798: the worker's learned rules envelope.
        MEMORY_RULES_CONTEXT_PATH,
        # @spec ACTION-EXECUTOR-6: served only in executor mode; an ordinary
        # runner answers 404 behind the same bearer.
        "/v1/execute",
    }
)

# Typed app key so aiohttp resolves the runner without the string-key warning.
RUNNER: web.AppKey[SessionRunner] = web.AppKey("runner", SessionRunner)
# Called with the prepared base commit the worker named in the request.
Snapshotter = Callable[[str], WorkspaceSnapshot | Awaitable[WorkspaceSnapshot]]
SNAPSHOTTER: web.AppKey[object] = web.AppKey("snapshotter", object)
# The managed checkout the UI evidence routes read, set by the process entrypoint.
UI_EVIDENCE_WORKSPACE: web.AppKey[object] = web.AppKey("ui_evidence_workspace", object)
_SNAPSHOT_BASE = re.compile(r"[0-9a-f]{40}(?:[0-9a-f]{24})?")
_SNAPSHOT_REQUEST_REFUSAL = "snapshot request must name the prepared base_sha"
STATUS_ATTESTATION: web.AppKey[object] = web.AppKey("status_attestation", object)
# The checkpoint route's authority: whether a bearer is enforced, and the
# managed workspace from the runner-held attestation (never from a request).
CHECKPOINT_AUTHENTICATED: web.AppKey[bool] = web.AppKey("checkpoint_authenticated", bool)
CHECKPOINT_WORKSPACE: web.AppKey[object] = web.AppKey("checkpoint_workspace", object)
# The process's one requester context gate (ADR 0278), or None: route answers 404.
REQUESTER_CONTEXT: web.AppKey[object] = web.AppKey("requester_context", object)
# The process's one learned rules context gate (#5798), or None: route answers 404.
MEMORY_RULES_CONTEXT: web.AppKey[object] = web.AppKey("memory_rules_context", object)


class _StatusAttestation(TypedDict):
    session_id: str
    sandbox_id: str
    managed_workspace: bool
    cwd: str | None


_STATUS_ATTESTATION_ATTR = "_curie_control_status_attestation"


def bind_status_attestation(
    runner: SessionRunner,
    *,
    session_id: str,
    sandbox_id: str,
    cwd: str | None,
) -> SessionRunner:
    """Bind credential-free boot facts for the authenticated worker status."""

    attestation: _StatusAttestation = {
        "session_id": session_id,
        "sandbox_id": sandbox_id,
        "managed_workspace": cwd is not None,
        "cwd": cwd,
    }
    setattr(runner, _STATUS_ATTESTATION_ATTR, MappingProxyType(attestation))
    return runner


def _bound_status_attestation(runner: SessionRunner) -> Mapping[str, object] | None:
    value = getattr(runner, _STATUS_ATTESTATION_ATTR, None)
    return cast("Mapping[str, object]", value) if isinstance(value, Mapping) else None


def _auth_middleware(token: str) -> Middleware:
    """Require ``Authorization: Bearer <token>`` on the gated control routes.

    Runs before body parsing so an authenticated call keeps the route's existing
    400/409 semantics unchanged. The presented token is compared with the
    configured one via ``hmac.compare_digest`` (no timing oracle).
    """

    # The configured token is invariant for the process, so encode it once here
    # rather than on every gated request.
    token_bytes = token.encode("utf-8")

    @web.middleware
    async def middleware(request: web.Request, handler: Handler) -> web.StreamResponse:
        if request.path in _GATED_PATHS:
            header = request.headers.get("Authorization", "")
            scheme = "Bearer "
            if not header.startswith(scheme):
                return web.json_response({"error": "missing bearer token"}, status=401)
            presented = header[len(scheme) :]
            # Compare UTF-8 bytes: hmac.compare_digest raises TypeError on a
            # non-ASCII str, which aiohttp would surface as a 500 instead of a
            # 401. Bytes keep a crafted non-ASCII token a clean 401.
            if not hmac.compare_digest(presented.encode("utf-8"), token_bytes):
                return web.json_response({"error": "invalid token"}, status=401)
        return await handler(request)

    return middleware


def create_app(
    runner: SessionRunner,
    token: str | None = None,
    snapshotter: Snapshotter | None = None,
    *,
    ui_evidence_workspace: Path | None = None,
    requester_context: RequesterContextGate | None = None,
    memory_rules_context: MemoryRulesContextGate | None = None,
) -> web.Application:
    """Build the aiohttp application that starts ``runner`` in the background.

    Startup schedules the runner's initialization without awaiting it, so the
    listener binds and ``/healthz`` answers while a declared verification
    preflight runs (#4777); a turn waits for that initialization itself.
    Cleanup closes the runner, cancelling an initialization still in flight.

    When ``token`` is set, the runner control routes require a matching bearer
    token. A ``None`` token builds an unauthenticated app, which exists only for
    in-process tests and for a process booted with the explicit
    ``CURIE_RUNNER_ALLOW_TOKENLESS`` dev flag: the process entrypoint refuses to
    boot tokenless otherwise (``curie_runner.config.require_serving_token``,
    #3821).

    ``ui_evidence_workspace`` is the checkout the UI evidence routes read;
    ``None`` makes both answer 409 ``no_managed_workspace``.
    """

    # A falsy token (None or empty string) means no enforcement, which
    # production never reaches: ``_serve`` refuses a blank token unless the dev
    # flag is set. An empty token would make ``Bearer `` with an empty value
    # compare-equal, so treat it as pass-through rather than an unusable
    # enforce-on state.
    middlewares = [_auth_middleware(token)] if token else []
    app = web.Application(middlewares=middlewares)
    app[RUNNER] = runner
    app[SNAPSHOTTER] = snapshotter
    app[UI_EVIDENCE_WORKSPACE] = ui_evidence_workspace
    app[REQUESTER_CONTEXT] = (
        requester_context if requester_context is not None else attached_gate(runner)
    )
    app[MEMORY_RULES_CONTEXT] = (
        memory_rules_context
        if memory_rules_context is not None
        else attached_memory_rules_gate(runner)
    )
    # An identity-bearing response exists only when middleware above enforces a
    # non-empty bearer. Tokenless apps (dev flag or in-process tests) keep both
    # status routes probe-only.
    attestation = _bound_status_attestation(runner) if token else None
    app[STATUS_ATTESTATION] = attestation
    app[CHECKPOINT_AUTHENTICATED] = bool(token)
    app[CHECKPOINT_WORKSPACE] = _checkpoint_workspace(attestation)
    app.add_routes(
        [
            web.get("/healthz", _healthz),
            web.get("/status", _status),
            web.get("/v1/status", _status),
            web.post("/v1/event", _event),
            web.post("/v1/steer", _steer),
            web.post("/v1/interrupt", _interrupt),
            web.post("/v1/timeout", _timeout),
            web.post("/v1/turn-admit", _turn_admit),
            web.post("/v1/reset", _reset),
            web.post("/v1/snapshot", _snapshot),
            web.post("/v1/checkpoint", _checkpoint),
            web.post("/v1/ui-evidence/index", _ui_evidence_index),
            web.post("/v1/ui-evidence/image", _ui_evidence_image),
            web.post("/v1/requester-context", _requester_context),
            web.post("/v1/memory-rules-context", _memory_rules_context),
        ]
    )
    app.on_startup.append(_on_startup)
    app.on_cleanup.append(_on_cleanup)
    return app


EXECUTOR: web.AppKey[Executor] = web.AppKey("executor", Executor)
# The control routes an executor-mode runner refuses, naming its mode.
_EXECUTOR_REFUSED_ROUTES = (
    "/v1/event",
    "/v1/steer",
    "/v1/interrupt",
    "/v1/timeout",
    "/v1/turn-admit",
    "/v1/reset",
    "/v1/snapshot",
    "/v1/checkpoint",
    "/v1/ui-evidence/index",
    "/v1/ui-evidence/image",
    CONTEXT_PATH,
    MEMORY_RULES_CONTEXT_PATH,
)


def create_executor_app(
    connectors: Mapping[str, Mapping[str, object]],
    token: str | None = None,
    attestation: Mapping[str, object] | None = None,
) -> web.Application:
    """Build the executor-mode application (ACTION-EXECUTOR-6).

    @spec ACTION-EXECUTOR-4 @spec ACTION-EXECUTOR-6. ``connectors`` are the
    connector MCP entries an ordinary boot derives (name to entry, headers
    already materialized); ``attestation`` the credential-free boot facts
    ``/v1/status`` carries behind the bearer. Serves ``/healthz``, ``/status``,
    ``/v1/status`` and ``POST /v1/execute``; every other control route answers
    409 naming the mode. No SessionRunner, harness or model session exists.
    """

    middlewares = [_auth_middleware(token)] if token else []
    app = web.Application(middlewares=middlewares)
    app[EXECUTOR] = Executor(connectors)
    app[STATUS_ATTESTATION] = (
        MappingProxyType(dict(attestation)) if token and attestation is not None else None
    )
    app.add_routes(
        [
            web.get("/healthz", _healthz),
            web.get("/status", _executor_status),
            web.get("/v1/status", _executor_status),
            web.post("/v1/execute", _execute),
            # The ordinary app's own routes, refused here; not new endpoints.
            *(web.route("POST", path, _executor_refused) for path in _EXECUTOR_REFUSED_ROUTES),
        ]
    )
    return app


async def _executor_status(request: web.Request) -> web.Response:
    executor = request.app[EXECUTOR]
    # No turn epoch or capacity admission: an executor sandbox admits no turn.
    body: dict[str, object] = {
        "mode": EXECUTOR_MODE,
        "status": SessionStatus.IDLE_AWAITING_INPUT.value,
        "ready": True,
        "turn_active": executor.turn_active,
        "history_durable": False,
    }
    if request.path == "/v1/status":
        attestation = cast("Mapping[str, object] | None", request.app[STATUS_ATTESTATION])
        if attestation is not None:
            body.update(attestation)
    return web.json_response(body)


async def _executor_refused(_request: web.Request) -> web.Response:
    return web.json_response(
        {"error": "runner is in executor mode", "mode": EXECUTOR_MODE}, status=409
    )


async def _execute(request: web.Request) -> web.Response:
    executor = request.app[EXECUTOR]
    try:
        try:
            body: object = await request.json()
        except ValueError as exc:
            raise ExecuteRefusal("invalid_request") from exc
        answer = await executor.handle(body)
    except ExecuteRefusal as refusal:
        return web.json_response(refusal.body(), status=refusal.status)
    return web.json_response(answer)


async def _on_startup(app: web.Application) -> None:
    # Scheduled, not awaited: binding must not wait for the preflight (#4777).
    app[RUNNER].begin_start()


async def _on_cleanup(app: web.Application) -> None:
    await app[RUNNER].close()


async def _healthz(_request: web.Request) -> web.Response:
    return web.json_response({"ok": True})


async def _status(request: web.Request) -> web.Response:
    runner: SessionRunner = request.app[RUNNER]
    body: dict[str, object] = {
        "status": runner.status.value,
        "ready": runner.ready,
        "turn_active": runner.turn_active,
        "history_durable": runner.history_durable,
        # @spec RUNNER-TOOL-ACCESS-5: credential-free, so on both status routes.
        TOOL_ACCESS_STATUS_FIELD: list(runner.enforced_tool_access),
    }
    if runner.enforces_attachment_access:
        body[ATTACHMENT_ACCESS_STATUS_FIELD] = True
    if runner.enforces_channel_read:
        # Literal true only when curie-slack is mounted and the holder is live
        # (ADR 0100); credential free, so on both status routes. An absent key
        # tells the kernel to refuse a granted turn.
        body[CHANNEL_READ_STATUS_FIELD] = True
    if request.path == "/v1/status":
        body["turn_epoch"] = runner.active_turn_epoch
        body["side_effect_emitted"] = runner.side_effect_emitted
        body["capacity_admission"] = True
        admission_epoch = request.headers.get(_TURN_EPOCH_HEADER)
        if admission_epoch is not None:
            if not _valid_turn_epoch(admission_epoch):
                return web.json_response({"error": "invalid turn epoch"}, status=400)
            body["capacity_admission_result"] = runner.admission_result(admission_epoch)
        attestation = cast("Mapping[str, object] | None", request.app[STATUS_ATTESTATION])
        if attestation is not None:
            body.update(attestation)
    return web.json_response(body)


async def _snapshot(request: web.Request) -> web.Response:
    """Capture the managed checkout for the bearer-authenticated worker."""

    snapshotter = cast("Snapshotter | None", request.app[SNAPSHOTTER])
    if snapshotter is None:
        return web.json_response(
            {
                "error": (
                    "this session has no managed repository workspace; deploy with "
                    "workspace support before requesting publication"
                )
            },
            status=409,
        )
    base_sha = _snapshot_base(await request.read())
    if base_sha is None:
        return web.json_response({"error": _SNAPSHOT_REQUEST_REFUSAL}, status=400)
    try:
        if inspect.iscoroutinefunction(snapshotter):
            captured = cast("WorkspaceSnapshot", await snapshotter(base_sha))
        else:
            # Synchronous snapshotters run git and workspace hashing off the event loop.
            sync_result: WorkspaceSnapshot | Awaitable[WorkspaceSnapshot] = await asyncio.to_thread(
                snapshotter, base_sha
            )
            captured = await sync_result if inspect.isawaitable(sync_result) else sync_result
    except WorkspaceSnapshotError as exc:
        return web.json_response({"error": str(exc)}, status=422)
    return web.json_response(captured.to_json())


async def _serve_ui_evidence(
    request: web.Request, serve: Callable[[Path, bytes], Awaitable[web.Response]]
) -> web.Response:
    workspace = cast("Path | None", request.app[UI_EVIDENCE_WORKSPACE])
    if workspace is None:
        return web.json_response(
            {"error": "this session has no managed workspace", "code": "no_managed_workspace"},
            status=409,
        )
    try:
        return await serve(workspace, await request.read())
    except ui_evidence.EvidenceRefusal as refusal:
        return web.json_response(refusal.body(), status=refusal.status)


async def _ui_evidence_index(request: web.Request) -> web.Response:
    async def serve(workspace: Path, raw: bytes) -> web.Response:
        base_sha, budget_seconds = ui_evidence.parse_index_request(raw)
        end = time.monotonic() + budget_seconds
        # Git and the bounded file reads stay off the event loop.
        index = await asyncio.to_thread(ui_evidence.build_index, workspace, base_sha, deadline=end)
        return web.json_response(index)

    return await _serve_ui_evidence(request, serve)


async def _ui_evidence_image(request: web.Request) -> web.Response:
    async def serve(workspace: Path, raw: bytes) -> web.Response:
        index, sha256 = ui_evidence.parse_image_request(raw)
        data = await asyncio.to_thread(ui_evidence.read_image, workspace, index, sha256)
        headers = {"X-Curie-Evidence-Sha256": sha256}
        return web.Response(body=data, content_type="image/png", headers=headers)

    return await _serve_ui_evidence(request, serve)


def _checkpoint_workspace(attestation: Mapping[str, object] | None) -> Path | None:
    """The managed workspace a checkpoint may read, from the bound attestation."""

    if attestation is None or attestation.get("managed_workspace") is not True:
        return None
    cwd = attestation.get("cwd")
    return Path(cwd) if isinstance(cwd, str) else None


async def _checkpoint(request: web.Request) -> web.Response:
    """Capture the managed checkout against a worker-supplied trusted base."""

    if not request.app[CHECKPOINT_AUTHENTICATED]:
        return web.json_response(
            {"error": "this runner serves no bearer token", "code": "no_serving_token"},
            status=409,
        )
    workspace = cast("Path | None", request.app[CHECKPOINT_WORKSPACE])
    if workspace is None:
        return web.json_response(
            {"error": "this session has no managed workspace", "code": "no_managed_workspace"},
            status=409,
        )
    try:
        try:
            body: object = json.loads(await request.read())
        except (ValueError, RecursionError):
            raise CheckpointRefusal("invalid_request", 400, "body is not JSON") from None
        base_sha, budget_seconds = parse_checkpoint_request(body)
        if request.app[RUNNER].turn_active:
            raise CheckpointRefusal("turn_active", 409, "cannot checkpoint while a turn is active")
        # Encoding and hashing the bounded result also stay off the event loop.
        answer = await asyncio.to_thread(
            lambda: capture_workspace_checkpoint(
                workspace, base_sha=base_sha, budget_seconds=budget_seconds
            ).to_json()
        )
    except CheckpointRefusal as refusal:
        return web.json_response(refusal.body(), status=refusal.status)
    return web.json_response(answer)


def _snapshot_base(raw: bytes) -> str | None:
    """The prepared base from a body of exactly ``{"base_sha": <full object id>}``."""

    try:
        body = json.loads(raw)
    except (ValueError, RecursionError):
        return None
    if not isinstance(body, dict) or set(body) != {"base_sha"}:
        return None
    base_sha = body["base_sha"]
    if not isinstance(base_sha, str) or not _SNAPSHOT_BASE.fullmatch(base_sha):
        return None
    return base_sha


def _parse(body: object) -> Event | Interrupt:
    # parse_inbound validates against the frozen InboundMessage union; the
    # runtime type is always Event | Interrupt though the signature is Any.
    return cast("Event | Interrupt", parse_inbound(cast("dict[str, object]", body)))


def _frame_error(exc: Exception) -> str:
    """Why a frame was refused, without repeating any input value.

    A rejected frame may carry a secret (``Event.memory_token``, MEMORY-TOKEN-3),
    and pydantic's default message echoes each failing field's input, which for
    a whole-object error is the whole frame. So a validation error is rendered
    as location and reason only, and anything else as its type name."""

    if isinstance(exc, ValidationError):
        parts = [
            f"{'.'.join(str(p) for p in err.get('loc', ())) or '<frame>'}: {err.get('msg', '')}"
            for err in exc.errors(include_input=False, include_url=False, include_context=False)
        ]
        return "; ".join(parts) or "validation failed"
    if isinstance(exc, json.JSONDecodeError):
        return f"body is not JSON: {exc.msg}"
    return type(exc).__name__


async def _event(request: web.Request) -> web.StreamResponse:
    runner: SessionRunner = request.app[RUNNER]
    support = request.headers.getall(FINAL_ANSWER_HEADER, [])
    if (support and support != ["1"]) or (runner.final_answer_required and support != ["1"]):
        return web.json_response(
            {"error": "final answer publication support version 1 required"}, status=400
        )
    admission_header = request.headers.get(_CAPACITY_ADMISSION_HEADER)
    if admission_header not in (None, "wait"):
        return web.json_response({"error": "invalid capacity admission mode"}, status=400)
    try:
        frame = _parse(await request.json())
    except Exception as exc:  # noqa: BLE001 - map any decode/validation error to 400
        return web.json_response(
            {"error": f"invalid event frame: {_frame_error(exc)}"}, status=400
        )
    if not isinstance(frame, Event):
        return web.json_response(
            {"error": "expected an event frame; use /v1/interrupt for interrupts"},
            status=400,
        )

    turn_epoch = secrets.token_urlsafe(32)
    response = web.StreamResponse(
        status=200,
        headers={"Content-Type": _NDJSON, _TURN_EPOCH_HEADER: turn_epoch},
    )
    if runner.final_answer_required:
        response.headers[FINAL_ANSWER_HEADER] = "1"
    await response.prepare(request)
    # aclosing guarantees the generator is finalized on THIS driving task. On a
    # client disconnect, response.write() raises from this frame; without
    # aclosing the suspended generator would instead be closed later by the
    # asyncgen GC on a different task, releasing the turn lock cross-task (see
    # SessionRunner._turn_lock). aclosing keeps the teardown -- and the turn
    # interrupt in run_turn's finally -- on the task that opened it.
    carrier: dict[str, str] = {}
    traceparent = request.headers.get(TRACEPARENT_STREAM_FIELD)
    if traceparent is not None:
        carrier[TRACEPARENT_STREAM_FIELD] = traceparent
    tracestate = request.headers.get("tracestate")
    if tracestate is not None:
        carrier["tracestate"] = tracestate
    parent = TraceContextTextMapPropagator().extract(carrier, context=Context())
    # The turn's deliberate progress capability (ADR 0130): two runner control
    # headers, like the admission one above, and never ACI fields.
    progress = ProgressCapability.from_headers(request.headers)
    async with contextlib.aclosing(
        runner.run_turn(
            frame, parent=parent, turn_epoch=turn_epoch,
            admission_required=admission_header == "wait",
            progress=progress,
            turn_correlation=request.headers,
        )
    ) as stream:
        async for line in stream:
            await response.write(line.encode("utf-8"))
        usage = runner.take_channel_usage()
        if usage:
            payload = {"type": TURN_USAGE_FRAME, **usage}
            await response.write((json.dumps(payload, separators=(",", ":")) + "\n").encode())
    await response.write_eof()
    return response


async def _steer(request: web.Request) -> web.Response:
    runner: SessionRunner = request.app[RUNNER]
    try:
        frame = _parse(await request.json())
    except Exception as exc:  # noqa: BLE001
        return web.json_response(
            {"error": f"invalid steer frame: {_frame_error(exc)}"}, status=400
        )
    if not isinstance(frame, Event):
        return web.json_response({"error": "expected an event frame"}, status=400)

    if runner.turn_active and (
        frame.tool_access is not None or runner.live_tool_access is not None
    ):
        # @spec RUNNER-TOOL-ACCESS-4: a restricted turn takes no steer, and a
        # restricted steer joins no turn; the caller opens its own turn instead.
        return web.json_response(
            {"error": "a restricted turn takes no steer; open a new /v1/event"},
            status=409,
        )
    delivered = await runner.steer(frame.text, event=frame, tool_access=frame.tool_access)
    if not delivered:
        return web.json_response(
            {"error": "no active turn to steer; open a new /v1/event"}, status=409
        )
    return web.json_response({"ok": True})


async def _interrupt(request: web.Request) -> web.Response:
    runner: SessionRunner = request.app[RUNNER]
    try:
        frame = _parse(await request.json())
    except Exception as exc:  # noqa: BLE001
        return web.json_response(
            {"error": f"invalid interrupt frame: {_frame_error(exc)}"}, status=400
        )
    if not isinstance(frame, Interrupt):
        return web.json_response({"error": "expected an interrupt frame"}, status=400)

    await runner.interrupt(frame.reason)
    return web.json_response({"ok": True})


def _valid_turn_epoch(epoch: str | None) -> bool:
    """Whether an epoch header has the bounded opaque token shape we mint."""

    return (
        epoch is not None
        and _TURN_EPOCH_MIN_LENGTH <= len(epoch) <= _TURN_EPOCH_MAX_LENGTH
        and epoch.isascii()
        and all(character.isalnum() or character in "-_" for character in epoch)
    )


async def _timeout(request: web.Request) -> web.Response:
    """Stop only the currently open turn named by its private response epoch."""

    runner: SessionRunner = request.app[RUNNER]
    turn_epoch = request.headers.get(_TURN_EPOCH_HEADER)
    if not _valid_turn_epoch(turn_epoch):
        return web.json_response({"error": "invalid turn epoch"}, status=400)
    assert turn_epoch is not None
    if not await runner.timeout(turn_epoch):
        return web.json_response({"error": "turn epoch is not active"}, status=409)
    return web.json_response({"ok": True})


async def _turn_admit(request: web.Request) -> web.Response:
    """Resolve the exact capacity turn waiting behind its runner lock."""

    epoch = request.headers.get(_TURN_EPOCH_HEADER)
    if not _valid_turn_epoch(epoch):
        return web.json_response({"error": "invalid turn epoch"}, status=400)
    try:
        body = await request.json()
    except Exception:  # noqa: BLE001 - existing broad catch retained
        return web.json_response({"error": "invalid admission body"}, status=400)
    if not isinstance(body, dict) or type(body.get("allow")) is not bool:
        return web.json_response({"error": "invalid admission decision"}, status=400)
    assert epoch is not None
    runner: SessionRunner = request.app[RUNNER]
    if not runner.admit_turn(epoch, allow=body["allow"]):
        return web.json_response({"error": "turn epoch is not pending"}, status=409)
    return web.json_response({"ok": True})


async def _requester_context(request: web.Request) -> web.Response:
    """Decide the worker's requester context envelope (ADR 0278, #5592).

    Answers the version 1 acknowledgment; a refused envelope is still a 200
    with outcome ``failed`` and its reason, and the start then blocks offline.
    """

    gate = request.app[REQUESTER_CONTEXT]
    if not isinstance(gate, RequesterContextGate):
        return web.json_response({"error": "requester_context_not_served"}, status=404)
    raw = bytearray()
    oversized = request.content_length is not None and request.content_length > MAX_ENVELOPE_BYTES
    if not oversized:
        async for chunk in request.content.iter_any():
            raw.extend(chunk)
            if len(raw) > MAX_ENVELOPE_BYTES:
                oversized = True
                break
    status, body = await gate.deliver(bytes(raw), oversized=oversized)
    return web.json_response(body, status=status)


async def _memory_rules_context(request: web.Request) -> web.Response:
    """Decide the worker's learned rules context envelope (#5798).

    Answers the version 1 acknowledgment; a refused envelope is still a 200
    with outcome ``failed`` and its reason, and the start then blocks offline.
    """

    gate = request.app[MEMORY_RULES_CONTEXT]
    if not isinstance(gate, MemoryRulesContextGate):
        return web.json_response({"error": MEMORY_RULES_NOT_SERVED}, status=404)
    raw = bytearray()
    oversized = (
        request.content_length is not None
        and request.content_length > MEMORY_RULES_MAX_ENVELOPE_BYTES
    )
    if not oversized:
        async for chunk in request.content.iter_any():
            raw.extend(chunk)
            if len(raw) > MEMORY_RULES_MAX_ENVELOPE_BYTES:
                oversized = True
                break
    status, body = await gate.deliver(bytes(raw), oversized=oversized)
    return web.json_response(body, status=status)


async def _reset(request: web.Request) -> web.Response:
    runner: SessionRunner = request.app[RUNNER]
    # Refuse to reset a session mid-turn: tearing the SDK session down under a
    # live turn would strand the open /v1/event stream. 409 mirrors the steer
    # finish-race boundary -- the caller resets once the turn has completed.
    if runner.turn_active:
        return web.json_response({"error": "cannot reset while a turn is active"}, status=409)
    await runner.reset()
    return web.json_response({"ok": True})
