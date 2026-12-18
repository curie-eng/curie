"""Real-filesystem tests for LocalFilesystemBundleReader and worker wiring."""

from __future__ import annotations

import asyncio
from pathlib import Path

import pytest
from curie_worker.bundle_store import (
    BundleReader,
    BundleStore,
    LocalFilesystemBundleReader,
    build_bundle_reader,
)
from curie_worker.config import WorkerConfig
from curie_worker.run import (
    _UnavailableWorkspaceObjectStore,
    build,
    refuse_filesystem_object_store_on_kubernetes,
)
from pydantic import ValidationError


def test_local_filesystem_reader_reads_written_bundle(tmp_path: Path) -> None:
    bundle_file = tmp_path / "curie-bundles" / "acme-bot" / "1.0.0" / "bundle.tar.gz"
    bundle_file.parent.mkdir(parents=True)
    bundle_file.write_bytes(b"tar-bytes")

    reader = LocalFilesystemBundleReader(tmp_path, "curie-bundles")
    assert isinstance(reader, BundleReader)
    assert reader.get("acme-bot/1.0.0/bundle.tar.gz") == b"tar-bytes"


def test_local_filesystem_reader_missing_key_raises(tmp_path: Path) -> None:
    reader = LocalFilesystemBundleReader(tmp_path, "curie-bundles")
    with pytest.raises(FileNotFoundError):
        reader.get("acme-bot/missing.tar.gz")


@pytest.mark.parametrize(
    "bad_key",
    ["", "/abs/path", "../escape", "a/../../b", "a\\b", "a\x00b", "."],
)
def test_local_filesystem_reader_rejects_invalid_keys(tmp_path: Path, bad_key: str) -> None:
    reader = LocalFilesystemBundleReader(tmp_path, "curie-bundles")
    with pytest.raises(ValueError, match="bundle key"):
        reader.get(bad_key)


def test_worker_config_filesystem_requires_path() -> None:
    with pytest.raises(ValidationError, match="CURIE_OBJECT_STORE_PATH"):
        WorkerConfig(CURIE_OBJECT_STORE="filesystem", CURIE_OBJECT_STORE_PATH="")


def test_build_bundle_reader_selects_configured_backend(tmp_path: Path) -> None:
    fs_cfg = WorkerConfig(
        CURIE_OBJECT_STORE="filesystem",
        CURIE_OBJECT_STORE_PATH=str(tmp_path),
    )
    assert isinstance(build_bundle_reader(fs_cfg), LocalFilesystemBundleReader)

    s3_cfg = WorkerConfig(CURIE_OBJECT_STORE="s3")
    assert isinstance(build_bundle_reader(s3_cfg), BundleStore)


def test_refuse_filesystem_object_store_on_kubernetes(tmp_path: Path) -> None:
    cfg = WorkerConfig(
        CURIE_OBJECT_STORE="filesystem",
        CURIE_OBJECT_STORE_PATH=str(tmp_path),
    )
    with pytest.raises(ValueError, match="filesystem_object_store_requires_local_substrate"):
        refuse_filesystem_object_store_on_kubernetes(cfg, {"CURIE_SANDBOX_SUBSTRATE": "kubernetes"})

    # Allowed on docker substrate.
    refuse_filesystem_object_store_on_kubernetes(cfg, {"CURIE_SANDBOX_SUBSTRATE": "docker"})


def test_unavailable_workspace_object_store_raises_clear_error() -> None:
    store = _UnavailableWorkspaceObjectStore()
    with pytest.raises(RuntimeError, match="CURIE_OBJECT_STORE=s3"):
        store.put_stream("k", [b"x"])
    with pytest.raises(RuntimeError, match="CURIE_OBJECT_STORE=s3"):
        store.get_stream("k")
    with pytest.raises(RuntimeError, match="CURIE_OBJECT_STORE=s3"):
        store.presign_get("k", expires_seconds=60)
    with pytest.raises(RuntimeError, match="CURIE_OBJECT_STORE=s3"):
        store.delete("k")
    with pytest.raises(RuntimeError, match="CURIE_OBJECT_STORE=s3"):
        store.list_keys("p")


def test_worker_build_with_filesystem_skips_s3_client(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def _boom(*args: object, **kwargs: object) -> object:
        raise AssertionError("build_s3_client must not be called in filesystem mode")

    monkeypatch.setattr("curie_worker.run.build_s3_client", _boom)
    monkeypatch.setattr("curie_worker.run.build_recovery_s3_client", _boom)
    monkeypatch.setattr("curie_worker.run.WorkspaceClaimCoordinator", _boom)

    cfg = WorkerConfig(
        CURIE_OBJECT_STORE="filesystem",
        CURIE_OBJECT_STORE_PATH=str(tmp_path),
        fake_model=True,
    )

    async def _run() -> None:
        runtime = build(cfg, {"CURIE_SANDBOX_SUBSTRATE": "docker"})
        assert runtime.workspace_recovery_gc is None
        assert runtime.publication_candidates_gc is None
        await runtime.runner.close()

    asyncio.run(_run())
