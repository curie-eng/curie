"""Real-filesystem tests for LocalFilesystemWorkspaceStore."""

from __future__ import annotations

import hashlib
import io
import tarfile
import time
import urllib.error
import urllib.request
from pathlib import Path

import pytest
from curie_worker.bundle_store import LocalFilesystemBundleReader
from curie_worker.sandbox.staging import ClaimInputStaging
from curie_worker.workspace import WorkspaceRef
from curie_worker.workspace_fs import LocalFilesystemWorkspaceStore


class _FakeClock:
    def __init__(self, start: float = 1000.0) -> None:
        self.now = start

    def __call__(self) -> float:
        return self.now

    def advance(self, seconds: float) -> None:
        self.now += seconds


class _TestStaging(ClaimInputStaging):
    def __init__(self, root: Path) -> None:
        self._init_staging(
            bundle_store=LocalFilesystemBundleReader(root, "curie-bundles"),
            bundle_max_uncompressed_bytes=10 * 1024 * 1024,
            bundle_max_compression_ratio=100.0,
            bundle_max_members=1000,
            workspace_limits=None,
            attachment_limits=None,
        )


def test_put_get_list_delete_round_trip(tmp_path: Path) -> None:
    store = LocalFilesystemWorkspaceStore(
        root=tmp_path, bucket="curie-workspaces", prefix="private/workspaces"
    )
    try:
        assert list(store.list_keys("")) == []
        assert list(store.list_keys("ownership")) == []

        store.put_stream("ownership/thread-1.json", [b'{"owner":', b'"w1"}'])
        store.put_stream("ownership/thread-2.json", [b'{"owner":"w2"}'])
        store.put_stream("archives/a.tar.gz", [b"abc"])

        assert b"".join(store.get_stream("ownership/thread-1.json")) == b'{"owner":"w1"}'
        assert list(store.list_keys("ownership")) == [
            "ownership/thread-1.json",
            "ownership/thread-2.json",
        ]
        assert list(store.list_keys("")) == [
            "archives/a.tar.gz",
            "ownership/thread-1.json",
            "ownership/thread-2.json",
        ]

        # Mutable overwrite works atomically (unlike write-once bundles).
        store.put_stream("ownership/thread-1.json", [b'{"owner":"w3"}'])
        assert b"".join(store.get_stream("ownership/thread-1.json")) == b'{"owner":"w3"}'

        # Idempotent delete.
        store.delete("ownership/thread-1.json")
        store.delete("ownership/thread-1.json")
        with pytest.raises(FileNotFoundError):
            list(store.get_stream("ownership/thread-1.json"))
    finally:
        store.close()


@pytest.mark.parametrize(
    "bad_key",
    ["", "/abs", "../escape", "a/../../b", "a\\b", "a\x00b", "."],
)
def test_rejects_traversal_and_invalid_keys(tmp_path: Path, bad_key: str) -> None:
    store = LocalFilesystemWorkspaceStore(root=tmp_path, bucket="curie-workspaces")
    try:
        with pytest.raises(ValueError, match="escapes its private prefix"):
            store.put_stream(bad_key, [b"x"])
        with pytest.raises(ValueError, match="escapes its private prefix"):
            list(store.get_stream(bad_key))
        with pytest.raises(ValueError, match="escapes its private prefix"):
            store.delete(bad_key)
        with pytest.raises(ValueError, match="escapes its private prefix"):
            store.presign_get(bad_key, expires_seconds=60)
    finally:
        store.close()


def test_presign_get_serves_once_and_enforces_expiry_and_deletion(tmp_path: Path) -> None:
    clock = _FakeClock()
    store = LocalFilesystemWorkspaceStore(root=tmp_path, bucket="curie-workspaces", clock=clock)
    try:
        store.put_stream("archives/repo.tar.gz", [b"hello-", b"world"])
        url = store.presign_get("archives/repo.tar.gz", expires_seconds=30)
        assert url.startswith("http://127.0.0.1:")

        with urllib.request.urlopen(url, timeout=5) as resp:
            assert resp.status == 200
            assert resp.read() == b"hello-world"

        # Unknown token returns 404.
        base = url.rsplit("/", 1)[0]
        with pytest.raises(urllib.error.HTTPError) as exc_info:
            urllib.request.urlopen(f"{base}/not-a-real-token", timeout=5)
        assert exc_info.value.code == 404

        # Deleting the file causes subsequent reads to return 404.
        store.put_stream("archives/gone.tar.gz", [b"bye"])
        gone_url = store.presign_get("archives/gone.tar.gz", expires_seconds=30)
        store.delete("archives/gone.tar.gz")
        with pytest.raises(urllib.error.HTTPError) as exc_info:
            urllib.request.urlopen(gone_url, timeout=5)
        assert exc_info.value.code == 404

        # Advancing clock past expiry returns 403.
        clock.advance(31.0)
        with pytest.raises(urllib.error.HTTPError) as exc_info:
            urllib.request.urlopen(url, timeout=5)
        assert exc_info.value.code == 403
    finally:
        store.close()


def test_claim_input_staging_prepares_workspace_from_local_store(tmp_path: Path) -> None:
    buf = io.BytesIO()
    with tarfile.open(fileobj=buf, mode="w:gz") as tar:
        content = b"print('hi')\n"
        info = tarfile.TarInfo(name="main.py")
        info.size = len(content)
        tar.addfile(info, io.BytesIO(content))
    archive_bytes = buf.getvalue()
    sha256 = hashlib.sha256(archive_bytes).hexdigest()

    store = LocalFilesystemWorkspaceStore(root=tmp_path, bucket="curie-workspaces")
    staging = _TestStaging(tmp_path)
    try:
        store.put_stream("archives/sample.tar.gz", [archive_bytes])
        url = store.presign_get("archives/sample.tar.gz", expires_seconds=60)
        encoded = WorkspaceRef(
            url=url,
            sha256=sha256,
            expires_at_epoch=int(time.time()) + 60,
        ).encode()

        checkout = staging._prepare_workspace("claim-1", encoded, sha256)
        assert (Path(checkout) / "main.py").read_bytes() == b"print('hi')\n"
    finally:
        staging._cleanup_staged_inputs("claim-1")
        store.close()
