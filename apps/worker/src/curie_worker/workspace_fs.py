"""Local filesystem backing for ``WorkspaceObjectPort`` (single-host dev).

Stores private workspace archives, ownership ledgers, and parked attachments
under ``<root>/<bucket>/<prefix>/...`` without requiring S3 or RustFS.

``presign_get`` serves each minted token from a lazily started, loopback-only
(``127.0.0.1:0``) HTTP server on a daemon thread inside the worker process.
Both ``DockerSandboxClient`` and ``StaticPoolSandboxClient`` redeem presigned
URLs inside the worker via ``ClaimInputStaging``, so ``WorkspaceRef.decode``
and ``decode_attachment_refs`` keep their strict HTTP(S)-only scheme contract
and runner containers on the isolated bridge network never see or reach the
loopback server.
"""

from __future__ import annotations

import os
import secrets
import tempfile
import threading
import time
from collections.abc import Callable, Iterable, Iterator
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path, PurePosixPath
from typing import Any

_CHUNK_BYTES = 1024 * 1024
_TMP_PREFIX = ".tmp-"


class LocalFilesystemWorkspaceStore:
    """Single-host filesystem implementation of ``WorkspaceObjectPort``."""

    def __init__(
        self,
        *,
        root: str | Path,
        bucket: str,
        prefix: str = "private/workspaces",
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        clean_bucket = bucket.strip("/")
        if not clean_bucket or "/" in clean_bucket or clean_bucket in (".", ".."):
            raise ValueError(f"invalid workspace bucket: {bucket!r}")
        clean_prefix = prefix.strip("/")
        if not clean_prefix or ".." in PurePosixPath(clean_prefix).parts:
            raise ValueError(f"invalid workspace prefix: {prefix!r}")
        self._prefix_root = (Path(root).resolve() / clean_bucket / clean_prefix).resolve()
        self._clock = clock
        self._lock = threading.Lock()
        self._tokens: dict[str, tuple[Path, float]] = {}
        self._server: ThreadingHTTPServer | None = None
        self._thread: threading.Thread | None = None
        self._port: int = 0

    def _resolve(self, key: str) -> Path:
        if not key or key.startswith("/") or "\\" in key or "\x00" in key:
            raise ValueError("workspace object key escapes its private prefix")
        rel = PurePosixPath(key)
        if any(part in ("", ".", "..") for part in rel.parts):
            raise ValueError("workspace object key escapes its private prefix")
        resolved = (self._prefix_root / rel).resolve()
        if resolved == self._prefix_root or not resolved.is_relative_to(self._prefix_root):
            raise ValueError("workspace object key escapes its private prefix")
        return resolved

    def put_stream(self, key: str, chunks: Iterable[bytes]) -> None:
        target = self._resolve(key)
        target.parent.mkdir(parents=True, exist_ok=True)
        fd, tmp_name = tempfile.mkstemp(prefix=_TMP_PREFIX, dir=target.parent)
        try:
            with os.fdopen(fd, "wb") as handle:
                for chunk in chunks:
                    if chunk:
                        handle.write(chunk)
            os.replace(tmp_name, target)
        except Exception:
            if os.path.exists(tmp_name):
                os.unlink(tmp_name)
            raise

    def get_stream(self, key: str) -> Iterator[bytes]:
        target = self._resolve(key)
        with target.open("rb") as handle:
            while chunk := handle.read(_CHUNK_BYTES):
                yield chunk

    def delete(self, key: str) -> None:
        target = self._resolve(key)
        target.unlink(missing_ok=True)

    def list_keys(self, prefix: str) -> Iterator[str]:
        logical_prefix = prefix.strip("/")
        if logical_prefix:
            search_root = self._resolve(logical_prefix)
        else:
            search_root = self._prefix_root
        if not search_root.is_dir():
            return
        for path in sorted(search_root.rglob("*")):
            if not path.is_file() or path.name.startswith(_TMP_PREFIX):
                continue
            resolved = path.resolve()
            if not resolved.is_relative_to(self._prefix_root):
                continue
            yield resolved.relative_to(self._prefix_root).as_posix()

    def _lookup_token(self, token: str) -> tuple[int, Path | None]:
        now = self._clock()
        with self._lock:
            entry = self._tokens.get(token)
            if entry is None:
                return 404, None
            target, expires_at = entry
            if now >= expires_at:
                self._tokens.pop(token, None)
                return 403, None
            return 200, target

    def _ensure_server_locked(self) -> int:
        if self._server is not None:
            return self._port
        store = self

        class _Handler(BaseHTTPRequestHandler):
            def do_GET(self) -> None:  # noqa: N802
                raw_path = self.path
                if not raw_path.startswith("/") or "?" in raw_path:
                    self.send_error(404)
                    return
                token = raw_path[1:]
                if not token or "/" in token:
                    self.send_error(404)
                    return
                status, target = store._lookup_token(token)
                if status != 200 or target is None:
                    self.send_error(status)
                    return
                try:
                    size = target.stat().st_size
                    handle = target.open("rb")
                except OSError:
                    self.send_error(404)
                    return
                with handle:
                    self.send_response(200)
                    self.send_header("Content-Type", "application/octet-stream")
                    self.send_header("Content-Length", str(size))
                    self.end_headers()
                    while chunk := handle.read(_CHUNK_BYTES):
                        self.wfile.write(chunk)

            def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
                del format, args

        server = ThreadingHTTPServer(("127.0.0.1", 0), _Handler)
        server.daemon_threads = True
        port = int(server.server_address[1])
        thread = threading.Thread(
            target=server.serve_forever,
            name="curie-workspace-fs-presign",
            daemon=True,
        )
        thread.start()
        self._server = server
        self._thread = thread
        self._port = port
        return port

    def presign_get(self, key: str, *, expires_seconds: int) -> str:
        target = self._resolve(key)
        now = self._clock()
        expires_at = now + max(0, expires_seconds)
        token = secrets.token_urlsafe(32)
        with self._lock:
            expired = [tok for tok, (_, exp) in self._tokens.items() if now >= exp]
            for tok in expired:
                self._tokens.pop(tok, None)
            self._tokens[token] = (target, expires_at)
            port = self._ensure_server_locked()
        return f"http://127.0.0.1:{port}/{token}"

    def close(self) -> None:
        with self._lock:
            server = self._server
            thread = self._thread
            self._server = None
            self._thread = None
            self._port = 0
            self._tokens.clear()
        if server is not None:
            server.shutdown()
            server.server_close()
        if thread is not None and thread.is_alive():
            thread.join(timeout=2.0)
