"""Real-filesystem tests for LocalFilesystemBundleStore and build_bundle_store."""

from __future__ import annotations

import asyncio
from pathlib import Path

import pytest
from curie_api.config import Settings
from curie_api.storage import (
    BundleStore,
    LocalFilesystemBundleStore,
    ObjectStore,
    build_bundle_store,
)
from pydantic import ValidationError


def test_local_filesystem_store_satisfies_object_store_protocol(tmp_path: Path) -> None:
    store = LocalFilesystemBundleStore(tmp_path, "curie-bundles")
    assert isinstance(store, ObjectStore)


def test_local_filesystem_store_round_trip_and_idempotent_bucket(tmp_path: Path) -> None:
    async def _run() -> None:
        store = LocalFilesystemBundleStore(tmp_path, "curie-bundles")
        await store.ensure_bucket()
        await store.ensure_bucket()

        key = "acme-bot/1.0.0/bundle.tar.gz"
        payload = b"immutable-bundle-bytes"
        assert await store.exists(key) is False

        await store.put(key, payload, "application/gzip")
        assert await store.exists(key) is True
        assert await store.get(key) == payload

        # No stray temp files remain after atomic write.
        parent = (tmp_path / "curie-bundles" / "acme-bot" / "1.0.0").resolve()
        assert sorted(p.name for p in parent.iterdir()) == ["bundle.tar.gz"]

    asyncio.run(_run())


def test_local_filesystem_store_enforces_write_once(tmp_path: Path) -> None:
    async def _run() -> None:
        store = LocalFilesystemBundleStore(tmp_path, "curie-bundles")
        await store.ensure_bucket()
        key = "acme-bot/1.0.0/bundle.tar.gz"
        await store.put(key, b"first", "application/gzip")
        with pytest.raises(FileExistsError):
            await store.put(key, b"second", "application/gzip")
        assert await store.get(key) == b"first"

    asyncio.run(_run())


def test_local_filesystem_store_missing_key_raises(tmp_path: Path) -> None:
    async def _run() -> None:
        store = LocalFilesystemBundleStore(tmp_path, "curie-bundles")
        await store.ensure_bucket()
        with pytest.raises(FileNotFoundError):
            await store.get("acme-bot/missing/bundle.tar.gz")

    asyncio.run(_run())


@pytest.mark.parametrize(
    "bad_key",
    [
        "",
        "/etc/passwd",
        "../escape.tar.gz",
        "acme-bot/../../escape.tar.gz",
        "acme-bot\\windows.tar.gz",
        "acme-bot/\x00null.tar.gz",
        ".",
    ],
)
def test_local_filesystem_store_rejects_invalid_keys(tmp_path: Path, bad_key: str) -> None:
    async def _run() -> None:
        store = LocalFilesystemBundleStore(tmp_path, "curie-bundles")
        await store.ensure_bucket()
        with pytest.raises(ValueError, match="bundle key"):
            await store.exists(bad_key)
        with pytest.raises(ValueError, match="bundle key"):
            await store.put(bad_key, b"data", "application/gzip")
        with pytest.raises(ValueError, match="bundle key"):
            await store.get(bad_key)

    asyncio.run(_run())


def test_settings_filesystem_object_store_requires_path() -> None:
    with pytest.raises(ValidationError, match="CURIE_OBJECT_STORE_PATH"):
        Settings(CURIE_OBJECT_STORE="filesystem", CURIE_OBJECT_STORE_PATH="")


def test_build_bundle_store_selects_configured_backend(tmp_path: Path) -> None:
    fs_settings = Settings(
        CURIE_OBJECT_STORE="filesystem",
        CURIE_OBJECT_STORE_PATH=str(tmp_path),
    )
    assert isinstance(build_bundle_store(fs_settings), LocalFilesystemBundleStore)

    s3_settings = Settings(CURIE_OBJECT_STORE="s3")
    assert isinstance(build_bundle_store(s3_settings), BundleStore)
