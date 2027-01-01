"""The skill's screenshot steps, run as written: a manifest the runner accepts, outside the change.

The commands are read from ``references/ui-evidence.md``, so the tests run what the agent runs.
"""

from __future__ import annotations

import importlib.util
import os
import re
import struct
import subprocess
import sys
import textwrap
import time
import zlib
from pathlib import Path
from typing import Any

import pytest
from curie_runner.ui_evidence import build_index
from curie_runner.workspace_snapshot import build_candidate

BUNDLE = Path(__file__).resolve().parents[2] / "examples/dark-factory"
REFERENCE = (BUNDLE / "skills/implement-issue/references/ui-evidence.md").read_text()
FENCED = re.findall(r"^( *)```bash ?(\w*)\n(.*?)^ *```$", REFERENCE, re.MULTILINE | re.DOTALL)
STEPS = {name: textwrap.dedent(body) for _, name, body in FENCED if name}


def png() -> bytes:
    def chunk(kind: bytes, data: bytes) -> bytes:
        return (
            struct.pack(">I", len(data)) + kind + data + struct.pack(">I", zlib.crc32(kind + data))
        )

    header = struct.pack(">IIBBBBB", 1, 1, 8, 0, 0, 0, 0)
    pixels = zlib.compress(b"\x00\x00")
    return (
        b"\x89PNG\r\n\x1a\n" + chunk(b"IHDR", header) + chunk(b"IDAT", pixels) + chunk(b"IEND", b"")
    )


def git(checkout: Path, *args: str) -> str:
    return subprocess.run(
        ["git", "-C", str(checkout), *args], check=True, capture_output=True, text=True
    ).stdout.strip()


def step(checkout: Path, name: str, reason: str = "") -> str:
    """Run one named block of the reference with this interpreter as ``python3``."""
    command = STEPS[name].replace("REASON=''", f"REASON='{reason}'")
    env = {**os.environ, "PATH": f"{Path(sys.executable).parent}:{os.environ['PATH']}"}
    done = subprocess.run(
        ["bash", "-c", command], cwd=checkout, env=env, capture_output=True, text=True
    )
    assert done.returncode == 0, done.stderr
    return done.stdout


@pytest.fixture(params=["", ".curie/\n", "*.json\n"])
def checkout(tmp_path: Path, request: pytest.FixtureRequest) -> Path:
    git(tmp_path, "init", "-q")
    git(tmp_path, "config", "user.name", "t")
    git(tmp_path, "config", "user.email", "t@example.com")
    (tmp_path / "page.html").write_text("old\n")
    (tmp_path / ".gitignore").write_text(request.param)
    git(tmp_path, "add", "-A")
    git(tmp_path, "commit", "-qm", "base")
    return tmp_path


def index(checkout: Path, base: str) -> dict[str, Any]:
    return build_index(checkout, base, deadline=time.monotonic() + 30)


def capture(checkout: Path, *names: str) -> None:
    for name in names:
        (checkout / ".curie/ui-evidence" / name).write_bytes(png())


def bound(index: dict[str, Any]) -> dict[str, bool]:
    return {image["path"]: image["bound"] for image in index["images"]}


def test_a_pair_is_bound_and_stays_out_of_the_change(checkout: Path) -> None:
    base = git(checkout, "rev-parse", "HEAD")
    assert step(checkout, "start") == ""
    capture(checkout, "before-1-work-list.png")
    (checkout / "page.html").write_text("new\n")
    capture(checkout, "after-1-work-list.png", "after-2-empty.png")
    step(checkout, "finish")

    result = index(checkout, base)
    assert (result["manifest"], result["status"]) == ("valid", "complete")
    assert [(i["path"], i["label"], i["state"]) for i in result["images"]] == [
        ("before-1-work-list.png", "Work list", "before"),
        ("after-1-work-list.png", "Work list", "after"),
        ("after-2-empty.png", "Empty", "after"),
    ]
    assert list(bound(result).values()) == [True, True, True]
    candidate = build_candidate(checkout, base, deadline=time.monotonic() + 30)
    assert candidate.changed_paths == ("page.html",)


def test_an_after_image_is_refused_once_the_checkout_changes(checkout: Path) -> None:
    base = git(checkout, "rev-parse", "HEAD")
    assert step(checkout, "start") == ""
    capture(checkout, "before-1-page.png", "after-1-page.png")
    step(checkout, "finish")
    (checkout / "page.html").write_text("changed after the capture\n")

    assert bound(index(checkout, base)) == {"before-1-page.png": True, "after-1-page.png": False}


def test_a_local_commit_does_not_move_the_recorded_base(checkout: Path) -> None:
    base = git(checkout, "rev-parse", "HEAD")
    assert step(checkout, "start") == ""
    capture(checkout, "before-1-page.png")
    (checkout / "page.html").write_text("new\n")
    git(checkout, "commit", "-qam", "local")
    capture(checkout, "after-1-page.png")
    step(checkout, "finish")

    assert bound(index(checkout, base)) == {"before-1-page.png": True, "after-1-page.png": True}


@pytest.mark.parametrize(("names", "status"), [((), "skipped"), (("after-1-page.png",), "partial")])
def test_a_missing_screenshot_is_reported_with_its_reason(
    checkout: Path, names: tuple[str, ...], status: str
) -> None:
    base = git(checkout, "rev-parse", "HEAD")
    assert step(checkout, "start") == ""
    capture(checkout, *names)
    step(checkout, "finish", "The page did not load.")

    result = index(checkout, base)
    assert (result["status"], result["reason"]) == (status, "The page did not load.")


def test_start_stops_when_the_repository_would_publish_the_files(checkout: Path) -> None:
    (checkout / ".gitignore").write_text("!/.curie/ui-evidence/\n")
    assert "would publish" in step(checkout, "start")
    assert not (checkout / ".curie/ui-evidence").exists()


def test_start_replaces_what_an_earlier_run_left(checkout: Path) -> None:
    step(checkout, "start")
    capture(checkout, "before-1-old.png")
    step(checkout, "start")
    assert [path.name for path in (checkout / ".curie/ui-evidence").iterdir()] == ["base"]


def test_start_leaves_a_tracked_directory_alone(checkout: Path) -> None:
    owned = checkout / ".curie/ui-evidence/base"
    owned.parent.mkdir(parents=True)
    owned.write_text("the repository's own file\n")
    git(checkout, "add", "-f", ".curie/ui-evidence/base")
    assert "owns this directory" in step(checkout, "start")
    assert owned.read_text() == "the repository's own file\n"


def test_the_bundle_hook_allows_every_documented_command(checkout: Path) -> None:
    spec = importlib.util.spec_from_file_location("gate", BUNDLE / "hooks/reproduction_gate.py")
    assert spec and spec.loader
    gate = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(gate)
    assert len(FENCED) == 4
    for _, _, command in FENCED:
        gate.mutation_guard("Bash", {"command": command}, checkout)
