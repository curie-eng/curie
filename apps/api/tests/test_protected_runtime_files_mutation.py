"""Mutation-killing tests for the descriptor reads, @spec PROTECTED-HOOK-SOURCE-6/9.

Each test below fails if one small edit to ``_read_file`` is applied while the
unmodified loader passes it:

* the regular-file and size condition joined with ``or`` instead of ``and``;
* the read request one byte short of the bound (``MAX_FILE_BYTES - 1 - total``);
* chunks joined with a separator instead of ``b""``.

Four further edits to the same loop are not observably different and are
deliberately not covered: ``MAX_FILE_BYTES + 1 + total``, ``MAX_FILE_BYTES + 2 -
total``, ``total = len(chunk)`` and ``total -= len(chunk)``. ``os.fstat`` refuses
any file larger than ``MAX_FILE_BYTES`` before a byte is read, so a regular file
that reaches the loop is complete in the first read; every one of those edits
still requests at least the remaining bytes, and ``total`` can therefore never
change the bytes returned, the refusals raised or the termination of the loop.
"""

from __future__ import annotations

import importlib
import json
import os
from pathlib import Path
from typing import Any

import pytest
from test_hook_source_support_broker import manifest_value, standalone_ca_pem

loader = importlib.import_module("curie_api.protected_runtime_files")

READER = "reader-fixture"
WRITER = "writer-fixture"
READER_SECRET = "reader-fixture-secret-0123456789"
WRITER_SECRET = "writer-fixture-secret-0123456789"
BOUND = 65536


def canonical(value: Any) -> bytes:
    """@spec PROTECTED-HOOK-SOURCE-9."""
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=True).encode()


class Directory:
    """One private provisioner directory, @spec PROTECTED-HOOK-SOURCE-6/9."""

    def __init__(self, root: Path) -> None:
        """@spec PROTECTED-HOOK-SOURCE-6/9."""
        self.path = root / "runtime"
        self.path.mkdir(mode=0o700)
        self.files: dict[str, bytes] = {
            "manifest.json": canonical(manifest_value(port=6379, pin="a" * 64, run_id="b" * 40)),
            "ca.pem": standalone_ca_pem().encode("ascii"),
            "bootstrap.json": json.dumps(
                {
                    "schema_version": 1,
                    "max_readiness_ms": "60000",
                    "control_reader": {"username": READER, "password": READER_SECRET},
                }
            ).encode(),
            "source_writer.json": json.dumps(
                {
                    "schema_version": 1,
                    "source_writer": {"username": WRITER, "password": WRITER_SECRET},
                }
            ).encode(),
        }
        self.write()

    def write(self) -> None:
        """@spec PROTECTED-HOOK-SOURCE-6/9."""
        for name, payload in self.files.items():
            path = self.path / name
            path.write_bytes(payload)
            path.chmod(0o600)


@pytest.fixture
def runtime(tmp_path: Path) -> Any:
    """@spec PROTECTED-HOOK-SOURCE-6/9."""
    return Directory(tmp_path)


def test_non_regular_file_is_refused_even_when_its_bytes_are_valid(runtime: Any) -> None:
    """A FIFO holding a valid writer payload is still not a regular file.

    The bytes delivered through the FIFO are exactly the bytes a passing
    ``load_administration`` accepts, so a condition that let a non-regular file
    through would return a writer instead of refusing.
    @spec PROTECTED-HOOK-SOURCE-6 @spec PROTECTED-HOOK-SOURCE-9.
    """
    payload = runtime.files["source_writer.json"]
    assert loader.load_administration(str(runtime.path)).writer.username == WRITER
    fifo = runtime.path / "source_writer.json"
    fifo.unlink()
    os.mkfifo(fifo, 0o600)
    holder = os.open(fifo, os.O_RDONLY | os.O_NONBLOCK)
    try:
        writer = os.open(fifo, os.O_WRONLY | os.O_NONBLOCK)
        assert os.write(writer, payload) == len(payload)
        os.close(writer)
        with pytest.raises(loader.RuntimeFilesInvalid):
            loader.load_administration(str(runtime.path))
    finally:
        os.close(holder)


def test_file_of_exactly_the_bound_is_returned_whole(runtime: Any) -> None:
    """A 64 KiB file is read to its final byte, not one byte short.

    The padding sits inside the password, so the last byte closes the JSON
    document: a read that stopped at ``MAX_FILE_BYTES - 1`` loses it and the
    writer file becomes unparsable.
    @spec PROTECTED-HOOK-SOURCE-6 @spec PROTECTED-HOOK-SOURCE-9.
    """
    bare = json.dumps(
        {"schema_version": 1, "source_writer": {"username": WRITER, "password": "p" * 10}}
    ).encode()
    password = "p" * (10 + BOUND - len(bare))
    payload = json.dumps(
        {"schema_version": 1, "source_writer": {"username": WRITER, "password": password}}
    ).encode()
    assert len(payload) == BOUND and payload[-2:] == b"}}"
    runtime.files["source_writer.json"] = payload
    runtime.write()
    loaded = loader.load_administration(str(runtime.path))
    assert (loaded.writer.username, loaded.writer.password) == (WRITER, password)


class ShortReadOS:
    """The module's ``os`` with reads capped, as a pipe may return them."""

    def __init__(self, chunk: int) -> None:
        """@spec PROTECTED-HOOK-SOURCE-9."""
        self.chunk = chunk
        self.chunks_read: list[int] = []

    def __getattr__(self, name: str) -> Any:
        """@spec PROTECTED-HOOK-SOURCE-9."""
        return getattr(os, name)

    def read(self, descriptor: int, count: int) -> bytes:
        """@spec PROTECTED-HOOK-SOURCE-9."""
        chunk = os.read(descriptor, min(count, self.chunk))
        self.chunks_read.append(len(chunk))
        return chunk


def test_chunks_are_joined_into_the_exact_file_bytes(runtime: Any, monkeypatch: Any) -> None:
    """Successive chunks concatenate with nothing between them.

    A regular file this size arrives in one read, so the reads are capped to
    force several chunks and prove the join keeps every byte and adds none.
    @spec PROTECTED-HOOK-SOURCE-6 @spec PROTECTED-HOOK-SOURCE-9.
    """
    source = runtime.files["source_writer.json"]
    shim = ShortReadOS(4)
    monkeypatch.setattr(loader, "os", shim)
    loaded = loader.load_administration(str(runtime.path))
    assert len([size for size in shim.chunks_read if size]) > 1
    assert (loaded.writer.username, loaded.writer.password) == (WRITER, WRITER_SECRET)
    assert loaded.bootstrap.credential.username == READER
    assert len(source) > shim.chunk
