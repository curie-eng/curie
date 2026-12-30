"""Run the API with service-owned logging configuration and optional internal TLS."""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import signal
import ssl
from collections.abc import Iterator
from typing import Any

import uvicorn
from fastapi import FastAPI
from starlette.types import ASGIApp, Receive, Scope, Send

from .config import get_settings

TLS_LISTENER_SCOPE_KEY = "curie.connector_proof_tls_listener"
_EXCHANGE_PATH = "/v1/connector-proofs/exchange"
_HTTPS_REQUIRED_BODY = b'{"detail":"https_required"}'


class _ListenerApp:
    """Tag each HTTP request with whether it arrived on the internal TLS listener.

    The plain HTTP listener refuses ``/v1/connector-proofs/exchange`` at the
    ASGI boundary before routing or header inspection so spoofed forwarding
    headers can never reach the workload proof exchange over cleartext HTTP.
    """

    def __init__(self, app: ASGIApp, *, is_tls: bool) -> None:
        self._app = app
        self._is_tls = is_tls

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self._app(scope, receive, send)
            return
        if not self._is_tls and str(scope.get("path", "")).rstrip("/") == _EXCHANGE_PATH:
            await send(
                {
                    "type": "http.response.start",
                    "status": 403,
                    "headers": [
                        (b"content-type", b"application/json"),
                        (b"cache-control", b"no-store"),
                        (b"content-length", str(len(_HTTPS_REQUIRED_BODY)).encode("ascii")),
                    ],
                }
            )
            await send({"type": "http.response.body", "body": _HTTPS_REQUIRED_BODY})
            return
        tagged: dict[str, Any] = dict(scope)
        tagged[TLS_LISTENER_SCOPE_KEY] = self._is_tls
        await self._app(tagged, receive, send)


class _NoSignalServer(uvicorn.Server):
    """Uvicorn server whose signal handling is coordinated by serve_dual."""

    @contextlib.contextmanager
    def capture_signals(self) -> Iterator[None]:
        yield


def _tls_server_config(
    app: ASGIApp,
    *,
    host: str,
    tls_port: int,
    tls_certfile: str,
    tls_keyfile: str,
) -> uvicorn.Config:
    return uvicorn.Config(
        _ListenerApp(app, is_tls=True),
        host=host,
        port=tls_port,
        ssl_certfile=tls_certfile,
        ssl_keyfile=tls_keyfile,
        ssl_version=ssl.PROTOCOL_TLS_SERVER,
        log_config=None,
        lifespan="off",
    )


async def serve_dual(
    app: FastAPI,
    *,
    host: str,
    port: int,
    tls_port: int,
    tls_certfile: str,
    tls_keyfile: str,
    stop_event: asyncio.Event | None = None,
    ready_event: asyncio.Event | None = None,
) -> None:
    """Serve HTTP (owning FastAPI lifespan) and internal HTTPS on one event loop."""

    http_server = _NoSignalServer(
        uvicorn.Config(
            _ListenerApp(app, is_tls=False),
            host=host,
            port=port,
            log_config=None,
            lifespan="on",
        )
    )
    https_server = _NoSignalServer(
        _tls_server_config(
            app,
            host=host,
            tls_port=tls_port,
            tls_certfile=tls_certfile,
            tls_keyfile=tls_keyfile,
        )
    )

    internal_stop = stop_event or asyncio.Event()
    loop = asyncio.get_running_loop()
    installed_signals: list[signal.Signals] = []
    if stop_event is None:
        for sig in (signal.SIGINT, signal.SIGTERM):
            try:
                loop.add_signal_handler(sig, internal_stop.set)
                installed_signals.append(sig)
            except NotImplementedError:
                pass

    async def _watch_stop() -> None:
        await internal_stop.wait()
        https_server.should_exit = True
        http_server.should_exit = True

    watcher = asyncio.create_task(_watch_stop())
    http_task = asyncio.create_task(http_server.serve())
    https_task: asyncio.Task[None] | None = None
    ready_task: asyncio.Task[None] | None = None
    try:
        while not http_server.started and not http_task.done() and not internal_stop.is_set():
            await asyncio.sleep(0.02)
        if http_server.started and not internal_stop.is_set():
            https_task = asyncio.create_task(https_server.serve())
            if ready_event is not None:

                async def _signal_ready(task: asyncio.Task[None], event: asyncio.Event) -> None:
                    while (
                        not https_server.started
                        and not task.done()
                        and not internal_stop.is_set()
                    ):
                        await asyncio.sleep(0.01)
                    if https_server.started:
                        event.set()

                ready_task = asyncio.create_task(_signal_ready(https_task, ready_event))
            done, _pending = await asyncio.wait(
                (http_task, https_task), return_when=asyncio.FIRST_COMPLETED
            )
            internal_stop.set()
            await asyncio.gather(http_task, https_task, return_exceptions=False)
            for task in done:
                task.result()
        else:
            internal_stop.set()
            await http_task
    finally:
        internal_stop.set()
        watcher.cancel()
        if ready_task is not None:
            ready_task.cancel()
        await asyncio.gather(
            watcher,
            *([ready_task] if ready_task is not None else []),
            return_exceptions=True,
        )
        for pending_task in (https_task, http_task):
            if pending_task is not None and not pending_task.done():
                await asyncio.gather(pending_task, return_exceptions=True)
        for sig in installed_signals:
            loop.remove_signal_handler(sig)


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--host", default="0.0.0.0")
    parser.add_argument("--port", type=int, default=8000)
    args = parser.parse_args()
    settings = get_settings()
    if settings.api_tls_port is not None:
        from .main import app

        asyncio.run(
            serve_dual(
                app,
                host=args.host,
                port=args.port,
                tls_port=settings.api_tls_port,
                tls_certfile=settings.api_tls_cert_file.strip(),
                tls_keyfile=settings.api_tls_key_file.strip(),
            )
        )
        return
    # Preserve the shared service logging handlers instead of Uvicorn's defaults.
    from .main import app

    server = uvicorn.Server(
        uvicorn.Config(
            _ListenerApp(app, is_tls=False),
            host=args.host,
            port=args.port,
            log_config=None,
        )
    )
    server.run()


if __name__ == "__main__":
    main()
