"""Branch and boundary tests for ``curie_api.protected_runtime_files``.

The module owns the provisioner directory reads: the descriptor flags, one
bounded regular file read relative to the opened directory, and three loaders
(``load_bootstrap``, ``load_administration``, ``load_ingress``) that each open
exactly their own files and turn every defect into one ``RuntimeFilesInvalid``
with no cause, no context and no detail.

These tests drive the real loader over real private files, and drive the read
primitive over a scripted descriptor fake so chunk arithmetic, the size bound,
the regular file rule and the close-on-every-path rule are asserted exactly.
No broker, database, network or container is involved.
"""

from __future__ import annotations

import json
import os
import stat
import time
from collections.abc import Callable
from dataclasses import FrozenInstanceError, fields
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
from curie_api import protected_runtime_files as loader
from curie_protected_hooks.broker_transport import EnqueueCredential, SourceWriterCredential
from curie_protected_hooks.runtime_directory import RuntimeBootstrap
from test_hook_source_support_broker import manifest_value, standalone_ca_pem

READER = "mut-reader-fixture"
READER_SECRET = "mut-reader-secret-0123456789"
WRITER = "mut-writer-fixture"
WRITER_SECRET = "mut-writer-secret-0123456789"
ENQUEUE = "mut-enqueue-fixture"
ENQUEUE_SECRET = "mut-enqueue-secret-0123456789"
ENQUEUE_REF = {"id": "credential/example-enqueue", "generation": "1"}
MAX = loader.MAX_FILE_BYTES

LOADERS = ("load_bootstrap", "load_administration", "load_ingress")


def _canonical(value: Any) -> bytes:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=True).encode()


def _bootstrap_bytes() -> bytes:
    return json.dumps(
        {
            "schema_version": 1,
            "max_readiness_ms": "60000",
            "control_reader": {"username": READER, "password": READER_SECRET},
        }
    ).encode()


def _writer_bytes() -> bytes:
    return json.dumps(
        {
            "schema_version": 1,
            "source_writer": {"username": WRITER, "password": WRITER_SECRET},
        }
    ).encode()


def _enqueue_bytes() -> bytes:
    return json.dumps(
        {
            "schema_version": 1,
            "credential_ref": dict(ENQUEUE_REF),
            "enqueue": {"username": ENQUEUE, "password": ENQUEUE_SECRET},
        }
    ).encode()


@pytest.fixture(scope="module")
def ca_pem() -> str:
    return standalone_ca_pem()


class RuntimeDir:
    """One private provisioner directory holding all five runtime files."""

    def __init__(self, root: Path, ca_pem: str) -> None:
        self.path = root / "runtime"
        self.path.mkdir(mode=0o700)
        self.ca_pem = ca_pem
        self.manifest = manifest_value(port=6379, pin="a" * 64, run_id="b" * 40)
        self.files: dict[str, bytes] = {
            "manifest.json": _canonical(self.manifest),
            "ca.pem": ca_pem.encode("ascii"),
            "bootstrap.json": _bootstrap_bytes(),
            "source_writer.json": _writer_bytes(),
            "enqueue.json": _enqueue_bytes(),
        }
        self.write()

    def write(self) -> None:
        self.files["manifest.json"] = _canonical(self.manifest)
        for name, payload in self.files.items():
            path = self.path / name
            if path.exists() or path.is_symlink():
                path.unlink()
            path.write_bytes(payload)
            path.chmod(0o600)

    def put(self, name: str, payload: bytes) -> None:
        self.files[name] = payload
        path = self.path / name
        if path.exists() or path.is_symlink():
            path.unlink()
        path.write_bytes(payload)
        path.chmod(0o600)

    def drop(self, name: str) -> None:
        (self.path / name).unlink()


@pytest.fixture
def runtime(tmp_path: Path, ca_pem: str) -> RuntimeDir:
    return RuntimeDir(tmp_path, ca_pem)


def refusal(
    call: Callable[[], Any], forbidden: tuple[str, ...] = (), *, from_none: bool = True
) -> BaseException:
    """Assert the module's single safe refusal and return it."""
    with pytest.raises(loader.RuntimeFilesInvalid) as caught:
        call()
    error = caught.value
    assert type(error) is loader.RuntimeFilesInvalid
    assert error.args == ()
    assert str(error) == ""
    assert error.__cause__ is None
    if from_none:
        assert error.__suppress_context__ is True
    else:
        assert error.__context__ is None
    text = repr(error) + str(error)
    for value in forbidden:
        assert value not in text
    return error


def _call(name: str, path: Path) -> Any:
    return getattr(loader, name)(str(path))


# -- shared grammar constants and refusal surface ------------------------------


def test_descriptor_flags_are_the_declared_read_only_set() -> None:
    assert loader._FILE_FLAGS == os.O_RDONLY | os.O_NONBLOCK | os.O_CLOEXEC
    assert loader._DIRECTORY_FLAGS == (os.O_RDONLY | os.O_DIRECTORY | os.O_NONBLOCK | os.O_CLOEXEC)
    for flags in (loader._FILE_FLAGS, loader._DIRECTORY_FLAGS):
        assert flags & (os.O_WRONLY | os.O_RDWR) == 0
        assert flags & (os.O_CREAT | os.O_TRUNC | os.O_APPEND) == 0
    assert loader._DIRECTORY_FLAGS & os.O_DIRECTORY
    assert loader._FILE_FLAGS & os.O_DIRECTORY == 0
    assert loader._FILE_FLAGS & os.O_CLOEXEC and loader._DIRECTORY_FLAGS & os.O_CLOEXEC
    assert loader._FILE_FLAGS & os.O_NONBLOCK and loader._DIRECTORY_FLAGS & os.O_NONBLOCK


def test_require_accepts_truthy_and_refuses_falsy() -> None:
    assert loader._require(True) is None
    assert loader._require(1) is None
    assert loader._require("x") is None
    for falsy in (False, 0, "", None, []):
        with pytest.raises(loader.RuntimeFilesInvalid):
            loader._require(falsy)


def test_public_surface_is_the_shared_grammar_types() -> None:
    assert loader.RuntimeBootstrap is RuntimeBootstrap
    assert loader.RuntimeFilesInvalid.__bases__ == (Exception,)
    assert issubclass(loader.RuntimeFilesInvalid, Exception)


# -- scripted descriptor fake --------------------------------------------------


class FakeRuntimeFS:
    """Serve runtime files from memory through the os descriptor primitives."""

    def __init__(self, directory: Path, files: dict[str, bytes]) -> None:
        self.directory = str(directory)
        self.files = dict(files)
        self.dir_fd = 900
        self._next = 901
        self._names: dict[int, str | None] = {self.dir_fd: None}
        self._offsets: dict[int, int] = {}
        self.open_calls: list[tuple[Any, int, Any]] = []
        self.file_open_calls: list[tuple[str, int, int]] = []
        self.fstat_calls: list[int] = []
        self.read_calls: list[tuple[int, int]] = []
        self.closed: list[int] = []
        self.modes: dict[str, int] = {}
        self.sizes: dict[str, int] = {}
        self.max_chunk: int | None = None
        self.read_override: Callable[[int, int], bytes] | None = None

    def install(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setattr(
            loader,
            "os",
            SimpleNamespace(open=self.open, fstat=self.fstat, read=self.read, close=self.close),
        )

    def open(self, path: Any, flags: int, *, dir_fd: int | None = None) -> int:
        self.open_calls.append((path, flags, dir_fd))
        if dir_fd is None:
            if path != self.directory:
                raise FileNotFoundError(path)
            return self.dir_fd
        if path not in self.files:
            raise FileNotFoundError(path)
        descriptor = self._next
        self._next += 1
        self._names[descriptor] = path
        self._offsets[descriptor] = 0
        self.file_open_calls.append((path, flags, dir_fd))
        return descriptor

    def fstat(self, descriptor: int) -> SimpleNamespace:
        self.fstat_calls.append(descriptor)
        name = self._names[descriptor]
        assert name is not None
        return SimpleNamespace(
            st_mode=self.modes.get(name, stat.S_IFREG | 0o600),
            st_size=self.sizes.get(name, len(self.files[name])),
        )

    def read(self, descriptor: int, size: int) -> bytes:
        self.read_calls.append((descriptor, size))
        if self.read_override is not None:
            return self.read_override(descriptor, size)
        name = self._names[descriptor]
        assert name is not None
        start = self._offsets[descriptor]
        limit = size if self.max_chunk is None else min(size, self.max_chunk)
        chunk = self.files[name][start : start + limit]
        self._offsets[descriptor] = start + len(chunk)
        return chunk

    def close(self, descriptor: int) -> None:
        self.closed.append(descriptor)


def _fake_files() -> dict[str, bytes]:
    return {
        "manifest.json": b"M",
        "ca.pem": b"C",
        "bootstrap.json": b"B",
        "source_writer.json": b"W",
        "enqueue.json": b"E",
    }


class Recorder:
    def __init__(self, result: Any) -> None:
        self.result = result
        self.calls: list[tuple[Any, ...]] = []

    def __call__(self, *args: Any) -> Any:
        self.calls.append(args)
        return self.result


# -- _read_file: descriptor use, bounds and cleanup ----------------------------


def test_read_file_opens_relative_to_the_directory_and_closes(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    fs = FakeRuntimeFS(tmp_path, {"probe.bin": b"abc"})
    fs.install(monkeypatch)
    assert loader._read_file(fs.dir_fd, "probe.bin") == b"abc"
    assert fs.file_open_calls == [("probe.bin", loader._FILE_FLAGS, fs.dir_fd)]
    assert fs.open_calls == [("probe.bin", loader._FILE_FLAGS, fs.dir_fd)]
    assert fs.fstat_calls == [901]
    assert fs.read_calls == [(901, MAX + 1), (901, MAX - 2)]
    assert fs.closed == [901]


def test_read_file_returns_empty_for_an_empty_file(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    fs = FakeRuntimeFS(tmp_path, {"empty": b""})
    fs.install(monkeypatch)
    assert loader._read_file(fs.dir_fd, "empty") == b""
    assert fs.read_calls == [(901, MAX + 1)]
    assert fs.closed == [901]


def test_read_file_accumulates_partial_chunks_with_shrinking_requests(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    fs = FakeRuntimeFS(tmp_path, {"probe.bin": b"abcdef"})
    fs.max_chunk = 2
    fs.install(monkeypatch)
    assert loader._read_file(fs.dir_fd, "probe.bin") == b"abcdef"
    assert fs.read_calls == [
        (901, MAX + 1),
        (901, MAX - 1),
        (901, MAX - 3),
        (901, MAX - 5),
    ]
    assert fs.closed == [901]


@pytest.mark.parametrize(
    "mode",
    [stat.S_IFIFO, stat.S_IFDIR, stat.S_IFCHR, stat.S_IFBLK, stat.S_IFSOCK],
    ids=["fifo", "directory", "character", "block", "socket"],
)
def test_read_file_refuses_every_non_regular_mode_before_reading(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, mode: int
) -> None:
    fs = FakeRuntimeFS(tmp_path, {"probe.bin": b"payload"})
    fs.modes["probe.bin"] = mode | 0o600
    fs.install(monkeypatch)
    refusal(lambda: loader._read_file(fs.dir_fd, "probe.bin"), from_none=False)
    assert fs.read_calls == []
    assert fs.closed == [901]


def test_read_file_accepts_a_file_of_exactly_the_size_bound(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    fs = FakeRuntimeFS(tmp_path, {"probe.bin": b"x" * MAX})
    fs.install(monkeypatch)
    payload = loader._read_file(fs.dir_fd, "probe.bin")
    assert payload == b"x" * MAX
    assert fs.read_calls == [(901, MAX + 1), (901, 1)]
    assert fs.closed == [901]


def test_read_file_refuses_an_fstat_size_over_the_bound_without_reading(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    fs = FakeRuntimeFS(tmp_path, {"probe.bin": b""})
    fs.sizes["probe.bin"] = MAX + 1
    fs.install(monkeypatch)
    refusal(lambda: loader._read_file(fs.dir_fd, "probe.bin"), from_none=False)
    assert fs.read_calls == []
    assert fs.closed == [901]


def test_read_file_refuses_a_file_that_grows_past_the_bound_after_fstat(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    fs = FakeRuntimeFS(tmp_path, {"probe.bin": b""})
    fs.sizes["probe.bin"] = 1
    chunks = iter([b"a" * MAX, b"b"])
    fs.read_override = lambda _descriptor, _size: next(chunks, b"")
    fs.install(monkeypatch)
    refusal(lambda: loader._read_file(fs.dir_fd, "probe.bin"), from_none=False)
    assert fs.read_calls == [(901, MAX + 1), (901, 1)]
    assert fs.closed == [901]


def test_read_file_leaves_no_descriptor_when_open_itself_fails(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    fs = FakeRuntimeFS(tmp_path, {})
    fs.install(monkeypatch)
    with pytest.raises(FileNotFoundError):
        loader._read_file(fs.dir_fd, "absent.json")
    assert fs.closed == []


# -- loaders: argument plumbing into the shared parsers ------------------------


def test_load_bootstrap_passes_the_three_raw_files_in_order_to_the_parser(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    fs = FakeRuntimeFS(tmp_path, _fake_files())
    fs.install(monkeypatch)
    bootstrap = object()
    parse = Recorder(bootstrap)
    monkeypatch.setattr(loader, "parse_bootstrap", parse)
    assert loader.load_bootstrap(str(tmp_path)) is bootstrap
    assert parse.calls == [(b"M", b"C", b"B")]
    assert [name for name, _flags, _fd in fs.file_open_calls] == [
        "manifest.json",
        "ca.pem",
        "bootstrap.json",
    ]
    assert fs.open_calls[0] == (str(tmp_path), loader._DIRECTORY_FLAGS, None)
    assert all(fd == fs.dir_fd for _name, _flags, fd in fs.file_open_calls)
    assert fs.closed[-1] == fs.dir_fd
    assert sorted(fs.closed) == [fs.dir_fd, 901, 902, 903]


def test_load_administration_passes_the_writer_file_and_the_reader_credential(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    fs = FakeRuntimeFS(tmp_path, _fake_files())
    fs.install(monkeypatch)
    bootstrap = SimpleNamespace(credential=object())
    writer = object()
    parse_bootstrap = Recorder(bootstrap)
    parse_writer = Recorder(writer)
    monkeypatch.setattr(loader, "parse_bootstrap", parse_bootstrap)
    monkeypatch.setattr(loader, "parse_source_writer", parse_writer)
    loaded = loader.load_administration(str(tmp_path))
    assert type(loaded) is loader.AdministrationRuntime
    assert loaded.bootstrap is bootstrap
    assert loaded.writer is writer
    assert parse_bootstrap.calls == [(b"M", b"C", b"B")]
    assert parse_writer.calls == [(b"W", bootstrap.credential)]
    assert [name for name, _flags, _fd in fs.file_open_calls] == [
        "manifest.json",
        "ca.pem",
        "bootstrap.json",
        "source_writer.json",
    ]
    assert fs.closed[-1] == fs.dir_fd
    assert sorted(fs.closed) == [fs.dir_fd, 901, 902, 903, 904]


def test_load_ingress_passes_the_enqueue_file_and_the_bootstrap(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    fs = FakeRuntimeFS(tmp_path, _fake_files())
    fs.install(monkeypatch)
    bootstrap = SimpleNamespace(credential=object())
    enqueue = object()
    parse_bootstrap = Recorder(bootstrap)
    parse_enqueue = Recorder(enqueue)
    monkeypatch.setattr(loader, "parse_bootstrap", parse_bootstrap)
    monkeypatch.setattr(loader, "parse_enqueue", parse_enqueue)
    loaded = loader.load_ingress(str(tmp_path))
    assert type(loaded) is loader.IngressRuntime
    assert loaded.bootstrap is bootstrap
    assert loaded.enqueue is enqueue
    assert parse_bootstrap.calls == [(b"M", b"C", b"B")]
    assert parse_enqueue.calls == [(b"E", bootstrap)]
    assert [name for name, _flags, _fd in fs.file_open_calls] == [
        "manifest.json",
        "ca.pem",
        "bootstrap.json",
        "enqueue.json",
    ]
    assert fs.closed[-1] == fs.dir_fd
    assert sorted(fs.closed) == [fs.dir_fd, 901, 902, 903, 904]


@pytest.mark.parametrize("name", LOADERS)
def test_directory_descriptor_is_closed_when_a_required_file_is_missing(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, name: str
) -> None:
    fs = FakeRuntimeFS(tmp_path, {"manifest.json": b"M"})
    fs.install(monkeypatch)
    refusal(lambda: _call(name, tmp_path))
    assert fs.closed.count(fs.dir_fd) == 1
    assert fs.closed[-1] == fs.dir_fd
    assert safely_closed_file_descriptors(fs) == 1


def safely_closed_file_descriptors(fs: FakeRuntimeFS) -> int:
    return len([fd for fd in fs.closed if fd != fs.dir_fd])


@pytest.mark.parametrize("name", LOADERS)
def test_directory_descriptor_is_closed_when_the_parser_refuses(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, name: str
) -> None:
    fs = FakeRuntimeFS(tmp_path, _fake_files())
    fs.install(monkeypatch)

    def explode(*_args: Any) -> Any:
        raise ValueError("top-secret-parser-detail")

    monkeypatch.setattr(loader, "parse_bootstrap", explode)
    refusal(lambda: _call(name, tmp_path), forbidden=("top-secret-parser-detail",))
    assert fs.closed.count(fs.dir_fd) == 1
    assert fs.closed[-1] == fs.dir_fd
    expected_reads = {"load_bootstrap": 3, "load_administration": 4, "load_ingress": 4}
    assert safely_closed_file_descriptors(fs) == expected_reads[name]


@pytest.mark.parametrize("exc", [KeyboardInterrupt, SystemExit])
@pytest.mark.parametrize("name", LOADERS)
def test_base_exceptions_are_never_converted_to_a_refusal(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, name: str, exc: type[BaseException]
) -> None:
    fs = FakeRuntimeFS(tmp_path, _fake_files())
    fs.install(monkeypatch)

    def explode(*_args: Any) -> Any:
        raise exc()

    monkeypatch.setattr(loader, "parse_bootstrap", explode)
    with pytest.raises(exc):
        _call(name, tmp_path)
    assert fs.closed[-1] == fs.dir_fd


# -- loaders over real private files -------------------------------------------


def test_load_bootstrap_parses_the_three_bootstrap_files(runtime: RuntimeDir) -> None:
    bootstrap = loader.load_bootstrap(str(runtime.path))
    assert type(bootstrap) is RuntimeBootstrap
    assert bootstrap.ca_pem == runtime.ca_pem
    assert bootstrap.max_readiness_ms == 60000
    assert (bootstrap.credential.username, bootstrap.credential.password) == (
        READER,
        READER_SECRET,
    )
    manifest = bootstrap.manifest.as_dict()
    assert manifest["runtime_id"] == runtime.manifest["runtime_id"]
    assert manifest["credential_refs"] == runtime.manifest["credential_refs"]


def test_load_administration_returns_the_bootstrap_and_the_writer(
    runtime: RuntimeDir,
) -> None:
    loaded = loader.load_administration(str(runtime.path))
    assert type(loaded) is loader.AdministrationRuntime
    assert type(loaded.writer) is SourceWriterCredential
    assert (loaded.writer.username, loaded.writer.password) == (WRITER, WRITER_SECRET)
    assert loaded.bootstrap.credential.username == READER
    assert loaded.bootstrap.ca_pem == runtime.ca_pem


def test_load_ingress_returns_the_bootstrap_and_the_enqueue_credential(
    runtime: RuntimeDir,
) -> None:
    loaded = loader.load_ingress(str(runtime.path))
    assert type(loaded) is loader.IngressRuntime
    assert type(loaded.enqueue) is EnqueueCredential
    assert (loaded.enqueue.username, loaded.enqueue.password) == (ENQUEUE, ENQUEUE_SECRET)
    assert loaded.bootstrap.credential.username == READER
    assert loaded.bootstrap.manifest.as_dict()["credential_refs"]["enqueue"] == ENQUEUE_REF


@pytest.mark.parametrize(
    ("name", "expected"),
    [
        ("load_bootstrap", ["manifest.json", "ca.pem", "bootstrap.json"]),
        (
            "load_administration",
            ["manifest.json", "ca.pem", "bootstrap.json", "source_writer.json"],
        ),
        ("load_ingress", ["manifest.json", "ca.pem", "bootstrap.json", "enqueue.json"]),
    ],
    ids=LOADERS,
)
def test_each_loader_opens_exactly_its_declared_files(
    monkeypatch: pytest.MonkeyPatch, runtime: RuntimeDir, name: str, expected: list[str]
) -> None:
    real_open = os.open
    calls: list[tuple[Any, int, Any]] = []

    def recording_open(path: Any, flags: int, *, dir_fd: int | None = None) -> int:
        calls.append((path, flags, dir_fd))
        if dir_fd is None:
            return real_open(path, flags)
        return real_open(path, flags, dir_fd=dir_fd)

    monkeypatch.setattr(
        loader,
        "os",
        SimpleNamespace(open=recording_open, fstat=os.fstat, read=os.read, close=os.close),
    )
    _call(name, runtime.path)
    assert calls[0] == (str(runtime.path), loader._DIRECTORY_FLAGS, None)
    file_calls = calls[1:]
    assert [call[0] for call in file_calls] == expected
    assert all(call[1] == loader._FILE_FLAGS for call in file_calls)
    assert all(isinstance(call[2], int) for call in file_calls)


def test_bootstrap_path_never_reads_the_writer_or_enqueue_file(
    runtime: RuntimeDir,
) -> None:
    runtime.put("source_writer.json", b"not json and not a credential")
    runtime.put("enqueue.json", b"also not json")
    bootstrap = loader.load_bootstrap(str(runtime.path))
    assert bootstrap.credential.username == READER


def test_administration_path_never_reads_the_enqueue_file(runtime: RuntimeDir) -> None:
    runtime.put("enqueue.json", b"not json")
    loaded = loader.load_administration(str(runtime.path))
    assert loaded.writer.username == WRITER


def test_ingress_path_never_reads_the_writer_file(runtime: RuntimeDir) -> None:
    runtime.put("source_writer.json", b"not json")
    loaded = loader.load_ingress(str(runtime.path))
    assert loaded.enqueue.username == ENQUEUE


@pytest.mark.parametrize("name", LOADERS)
def test_a_missing_directory_is_one_refusal(tmp_path: Path, name: str) -> None:
    refusal(lambda: _call(name, tmp_path / "absent"))


@pytest.mark.parametrize("name", LOADERS)
def test_a_directory_path_that_is_a_regular_file_is_one_refusal(tmp_path: Path, name: str) -> None:
    target = tmp_path / "runtime"
    target.write_bytes(b"not a directory")
    refusal(lambda: _call(name, target))


@pytest.mark.parametrize("name", LOADERS)
@pytest.mark.parametrize(
    ("file_name", "payload"),
    [
        ("manifest.json", b"{}"),
        ("manifest.json", b"not json"),
        ("manifest.json", b""),
        ("ca.pem", b"not a certificate"),
        ("ca.pem", b""),
        ("bootstrap.json", b"{}"),
        ("bootstrap.json", b"not json"),
        ("bootstrap.json", b""),
    ],
    ids=[
        "manifest-object",
        "manifest-not-json",
        "manifest-empty",
        "ca-not-pem",
        "ca-empty",
        "bootstrap-object",
        "bootstrap-not-json",
        "bootstrap-empty",
    ],
)
def test_a_common_bootstrap_defect_refuses_every_loader(
    runtime: RuntimeDir, name: str, file_name: str, payload: bytes
) -> None:
    runtime.put(file_name, payload)
    refusal(
        lambda: _call(name, runtime.path),
        forbidden=(READER_SECRET, WRITER_SECRET, ENQUEUE_SECRET, str(runtime.path)),
    )


@pytest.mark.parametrize("file_name", ["manifest.json", "ca.pem", "bootstrap.json"])
@pytest.mark.parametrize("name", LOADERS)
def test_a_missing_bootstrap_file_refuses_every_loader(
    runtime: RuntimeDir, name: str, file_name: str
) -> None:
    runtime.drop(file_name)
    refusal(lambda: _call(name, runtime.path), forbidden=(str(runtime.path),))


@pytest.mark.parametrize(
    ("file_name", "payload"),
    [
        ("source_writer.json", b"not json"),
        ("source_writer.json", b"{}"),
        (
            "source_writer.json",
            json.dumps(
                {
                    "schema_version": 1,
                    "source_writer": {"username": READER, "password": WRITER_SECRET},
                }
            ).encode(),
        ),
        (
            "source_writer.json",
            json.dumps(
                {
                    "schema_version": 2,
                    "source_writer": {"username": WRITER, "password": WRITER_SECRET},
                }
            ).encode(),
        ),
    ],
    ids=["not-json", "empty-object", "same-as-reader", "other-version"],
)
def test_an_invalid_writer_file_refuses_only_administration(
    runtime: RuntimeDir, file_name: str, payload: bytes
) -> None:
    runtime.put(file_name, payload)
    refusal(lambda: loader.load_administration(str(runtime.path)))
    assert loader.load_bootstrap(str(runtime.path)).credential.username == READER
    assert loader.load_ingress(str(runtime.path)).enqueue.username == ENQUEUE


def test_a_missing_writer_file_refuses_only_administration(runtime: RuntimeDir) -> None:
    runtime.drop("source_writer.json")
    refusal(lambda: loader.load_administration(str(runtime.path)))
    assert loader.load_bootstrap(str(runtime.path)).credential.username == READER
    assert loader.load_ingress(str(runtime.path)).enqueue.username == ENQUEUE


@pytest.mark.parametrize(
    "payload",
    [
        b"not json",
        b"{}",
        json.dumps(
            {
                "schema_version": 1,
                "credential_ref": {**ENQUEUE_REF, "generation": "2"},
                "enqueue": {"username": ENQUEUE, "password": ENQUEUE_SECRET},
            }
        ).encode(),
        json.dumps(
            {
                "schema_version": 1,
                "credential_ref": dict(ENQUEUE_REF),
                "enqueue": {"username": READER, "password": ENQUEUE_SECRET},
            }
        ).encode(),
    ],
    ids=["not-json", "empty-object", "stale-generation", "same-as-reader"],
)
def test_an_invalid_enqueue_file_refuses_only_ingress(runtime: RuntimeDir, payload: bytes) -> None:
    runtime.put("enqueue.json", payload)
    refusal(lambda: loader.load_ingress(str(runtime.path)))
    assert loader.load_bootstrap(str(runtime.path)).credential.username == READER
    assert loader.load_administration(str(runtime.path)).writer.username == WRITER


def test_a_missing_enqueue_file_refuses_only_ingress(runtime: RuntimeDir) -> None:
    runtime.drop("enqueue.json")
    refusal(lambda: loader.load_ingress(str(runtime.path)))
    assert loader.load_bootstrap(str(runtime.path)).credential.username == READER
    assert loader.load_administration(str(runtime.path)).writer.username == WRITER


# -- real filesystem shape: bound, symlinks, FIFOs ----------------------------


def test_a_writer_file_of_exactly_the_bound_loads_and_one_byte_more_refuses(
    runtime: RuntimeDir,
) -> None:
    raw = _writer_bytes()
    runtime.put("source_writer.json", raw + b" " * (MAX - len(raw)))
    assert (runtime.path / "source_writer.json").stat().st_size == MAX
    assert loader.load_administration(str(runtime.path)).writer.username == WRITER
    runtime.put("source_writer.json", raw + b" " * (MAX - len(raw) + 1))
    assert (runtime.path / "source_writer.json").stat().st_size == MAX + 1
    refusal(lambda: loader.load_administration(str(runtime.path)))


def test_a_symlinked_file_is_followed_like_the_secret_volume_layout(
    runtime: RuntimeDir,
) -> None:
    data = runtime.path / "..data"
    data.mkdir(mode=0o700)
    for name in list(runtime.files):
        (runtime.path / name).rename(data / name)
        (runtime.path / name).symlink_to(Path("..data") / name)
    loaded = loader.load_administration(str(runtime.path))
    assert loaded.writer.username == WRITER
    assert loaded.bootstrap.credential.username == READER


@pytest.mark.parametrize("name", LOADERS)
def test_a_fifo_where_a_required_file_belongs_is_refused_without_blocking(
    runtime: RuntimeDir, name: str
) -> None:
    target = runtime.path / "manifest.json"
    target.unlink()
    os.mkfifo(target, 0o600)
    try:
        started = time.monotonic()
        refusal(lambda: _call(name, runtime.path))
        assert time.monotonic() - started < 2
    finally:
        target.unlink()


# -- dataclass semantics -------------------------------------------------------


def test_runtime_results_are_frozen_and_redacted(runtime: RuntimeDir) -> None:
    administration = loader.load_administration(str(runtime.path))
    ingress = loader.load_ingress(str(runtime.path))
    assert [field.name for field in fields(loader.AdministrationRuntime)] == [
        "bootstrap",
        "writer",
    ]
    assert [field.name for field in fields(loader.IngressRuntime)] == [
        "bootstrap",
        "enqueue",
    ]
    assert all(not field.repr for field in fields(loader.AdministrationRuntime))
    assert all(not field.repr for field in fields(loader.IngressRuntime))
    assert not hasattr(administration, "enqueue")
    assert not hasattr(ingress, "writer")
    for value in (administration, ingress):
        assert repr(value) == str(value)
        text = repr(value) + str(value)
        for secret in (
            READER,
            READER_SECRET,
            WRITER,
            WRITER_SECRET,
            ENQUEUE,
            ENQUEUE_SECRET,
            runtime.ca_pem.splitlines()[1],
        ):
            assert secret not in text
    with pytest.raises(FrozenInstanceError):
        administration.writer = administration.writer  # type: ignore[misc]
    with pytest.raises(FrozenInstanceError):
        ingress.enqueue = ingress.enqueue  # type: ignore[misc]
    assert administration == loader.load_administration(str(runtime.path))
    assert ingress == loader.load_ingress(str(runtime.path))
