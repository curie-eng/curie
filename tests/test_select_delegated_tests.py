"""Fail-closed classifier for delegated database test scoping.

``scripts/select-delegated-tests.py`` decides whether a UI-only pull
request may skip the delegated api and worker database suites. The fast
path is taken only when every changed path is inside ``apps/ui/`` and none
matches the api or worker ``paths`` globs in ``.curie/verification.json``;
every error, missing input, or unclassifiable diff must run the suites.
The git cases drive a real scratch repository through the script entry
point, and the workflow wiring is pinned in
``apps/api/tests/test_factory_delegated_ci.py``.
"""

from __future__ import annotations

import importlib.util
import json
import os
import subprocess
import sys
from pathlib import Path
from types import ModuleType

import pytest

ROOT = Path(__file__).resolve().parents[1]
SCRIPT = ROOT / "scripts" / "select-delegated-tests.py"
VERIFICATION = ROOT / ".curie" / "verification.json"
PATTERNS = [
    "apps/[!u]*/**",
    "packages/**",
    "tests/**",
    "conftest.py",
    "pyproject.toml",
    "uv.lock",
    ".curie/verification.json",
]


def _load_module() -> ModuleType:
    spec = importlib.util.spec_from_file_location("select_delegated_tests", SCRIPT)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


SELECT = _load_module()


@pytest.mark.parametrize(
    "paths",
    [
        ["apps/ui/src/App.tsx"],
        ["apps/ui/a.tsx", "apps/ui/b/c.ts", "apps/ui/package.json"],
    ],
)
def test_ui_only_paths_do_not_run_db(paths: list[str]) -> None:
    assert SELECT.classify_paths(paths, PATTERNS) is False


@pytest.mark.parametrize(
    "paths",
    [
        [],
        ["apps/api/foo.py"],
        ["apps/worker/foo.py"],
        ["apps/ui/a.tsx", "apps/api/b.py"],
        [".curie/verification.json"],
        [".github/workflows/factory-delegated-tests.yaml"],
        ["scripts/select-delegated-tests.py"],
        ["apps/ui/../api/x.py"],
        ["apps/ui/../../etc/passwd"],
        ["/apps/ui/a.tsx"],
        ["apps\\ui\\a.tsx"],
        ["apps/ui/a\tb.tsx"],
        ["packages/curie_api/x.py"],
        ["runner/x.py"],
        ["cli/x.rs"],
        ["charts/curie/values.yaml"],
        ["tests/test_x.py"],
        ["docs/x.md"],
        ["examples/x.py"],
        ["README.md"],
        ["apps/ui"],
        ["apps/ui-kit/a.tsx"],
    ],
)
def test_anything_not_strictly_ui_only_runs_db(paths: list[str]) -> None:
    assert SELECT.classify_paths(paths, PATTERNS) is True


def test_ui_path_matching_a_delegated_glob_runs_db() -> None:
    assert SELECT.classify_paths(["apps/ui/a.tsx"], ["apps/ui/**"]) is True


def test_real_verification_patterns_load() -> None:
    patterns = SELECT.load_verification_patterns(VERIFICATION)
    assert patterns is not None
    assert "apps/[!u]*/**" in patterns
    assert ".curie/verification.json" in patterns


@pytest.mark.parametrize(
    "content",
    [
        None,
        "{not json",
        "[]",
        "{}",
        '{"checks": [{"id": "api", "paths": ["apps/api/**"]}]}',
        '{"checks": [{"id": "api", "paths": []}, {"id": "worker", "paths": ["x"]}]}',
        '{"checks": [{"id": "api", "paths": [1]}, {"id": "worker", "paths": ["x"]}]}',
    ],
)
def test_unusable_verification_fails_closed(tmp_path: Path, content: str | None) -> None:
    target = tmp_path / "verification.json"
    if content is not None:
        target.write_text(content.replace("'", '"'))
    assert SELECT.load_verification_patterns(target) is None
    assert SELECT.decide_run_db("a" * 40, "b" * 40, target) is True


def _git(repo: Path, *args: str) -> str:
    result = subprocess.run(
        ["git", "-C", str(repo), *args],
        capture_output=True,
        text=True,
        check=True,
    )
    return result.stdout.strip()


def _scratch_repo(tmp_path: Path) -> tuple[Path, str]:
    repo = tmp_path / "repo"
    repo.mkdir()
    _git(repo, "init", "-q", "-b", "main")
    _git(repo, "config", "user.email", "test@example.com")
    _git(repo, "config", "user.name", "Test")
    (repo / "apps" / "ui").mkdir(parents=True)
    (repo / "apps" / "ui" / "a.tsx").write_text("one\n")
    (repo / "apps" / "api").mkdir(parents=True)
    (repo / "apps" / "api" / "b.py").write_text("two\n")
    _git(repo, "add", "-A")
    _git(repo, "commit", "-qm", "base")
    return repo, _git(repo, "rev-parse", "HEAD")


def _commit(repo: Path, rel: str, text: str) -> str:
    target = repo / rel
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(text)
    _git(repo, "add", "-A")
    _git(repo, "commit", "-qm", "change")
    return _git(repo, "rev-parse", "HEAD")


def test_git_boundary_ui_only_change_skips_db(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo, base = _scratch_repo(tmp_path)
    monkeypatch.chdir(repo)
    head = _commit(repo, "apps/ui/a.tsx", "changed\n")
    assert SELECT.decide_run_db(base, head, VERIFICATION) is False


def test_git_boundary_api_change_runs_db(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    repo, base = _scratch_repo(tmp_path)
    monkeypatch.chdir(repo)
    head = _commit(repo, "apps/api/b.py", "changed\n")
    assert SELECT.decide_run_db(base, head, VERIFICATION) is True


def test_git_boundary_mixed_change_runs_db(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    repo, base = _scratch_repo(tmp_path)
    monkeypatch.chdir(repo)
    (repo / "apps" / "ui" / "a.tsx").write_text("changed\n")
    (repo / "apps" / "api" / "b.py").write_text("changed\n")
    _git(repo, "add", "-A")
    _git(repo, "commit", "-qm", "mixed")
    head = _git(repo, "rev-parse", "HEAD")
    assert SELECT.decide_run_db(base, head, VERIFICATION) is True


def test_git_boundary_empty_diff_and_bad_sha_run_db(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo, base = _scratch_repo(tmp_path)
    monkeypatch.chdir(repo)
    assert SELECT.decide_run_db(base, base, VERIFICATION) is True
    assert SELECT.decide_run_db("0" * 40, base, VERIFICATION) is True
    assert SELECT.decide_run_db(base, "not-a-sha", VERIFICATION) is True
    assert SELECT.decide_run_db("", base, VERIFICATION) is True
    assert SELECT.changed_paths_for(base, "not-a-sha") is None


def test_cli_writes_github_output_for_ui_only(tmp_path: Path) -> None:
    repo, base = _scratch_repo(tmp_path)
    head = _commit(repo, "apps/ui/a.tsx", "changed\n")
    output = tmp_path / "github-output.txt"
    env = {**os.environ, "GITHUB_OUTPUT": str(output)}
    result = subprocess.run(
        [
            sys.executable,
            str(SCRIPT),
            "--base",
            base,
            "--head",
            head,
            "--verification",
            str(VERIFICATION),
        ],
        cwd=repo,
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0
    assert result.stdout.strip() == "run_db=false"
    assert output.read_text().strip() == "run_db=false"


def test_cli_fails_closed_on_bad_ref(tmp_path: Path) -> None:
    repo, base = _scratch_repo(tmp_path)
    result = subprocess.run(
        [
            sys.executable,
            str(SCRIPT),
            "--base",
            base,
            "--head",
            "f" * 40,
            "--verification",
            str(VERIFICATION),
        ],
        cwd=repo,
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0
    assert result.stdout.strip() == "run_db=true"


def test_verification_round_trip_matches_real_file(tmp_path: Path) -> None:
    data = json.loads(VERIFICATION.read_text())
    assert {check["id"] for check in data["checks"]} == {"api", "worker"}


def test_whitespace_padded_paths_fail_closed() -> None:
    assert SELECT.classify_paths([" apps/ui/a.tsx"], PATTERNS) is True
    assert SELECT.classify_paths(["apps/ui/a.tsx "], PATTERNS) is True
    assert SELECT.classify_paths(["apps/ui/café x.tsx"], PATTERNS) is False


def test_git_boundary_rename_from_api_runs_db(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo, base = _scratch_repo(tmp_path)
    monkeypatch.chdir(repo)
    _git(repo, "mv", "apps/api/b.py", "apps/ui/b.py")
    _git(repo, "commit", "-qm", "rename api file into ui")
    head = _git(repo, "rev-parse", "HEAD")
    assert SELECT.changed_paths_for(base, head) == ["apps/api/b.py", "apps/ui/b.py"]
    assert SELECT.decide_run_db(base, head, VERIFICATION) is True


def test_git_boundary_moved_base_still_classifies_by_merge_base(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo, base = _scratch_repo(tmp_path)
    monkeypatch.chdir(repo)
    _git(repo, "checkout", "-qb", "pr")
    pr_head = _commit(repo, "apps/ui/a.tsx", "pr change\n")
    _git(repo, "checkout", "-q", "main")
    moved_base = _commit(repo, "apps/api/b.py", "base change\n")
    assert SELECT.changed_paths_for(moved_base, pr_head) == ["apps/ui/a.tsx"]
    assert SELECT.decide_run_db(moved_base, pr_head, VERIFICATION) is False
    assert SELECT.decide_run_db(base, pr_head, VERIFICATION) is False


def test_git_boundary_non_ascii_and_spaced_ui_filename(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo, base = _scratch_repo(tmp_path)
    monkeypatch.chdir(repo)
    head = _commit(repo, "apps/ui/café x.tsx", "new\n")
    assert SELECT.changed_paths_for(base, head) == ["apps/ui/café x.tsx"]
    assert SELECT.decide_run_db(base, head, VERIFICATION) is False
