"""Offline unit tests for the scoped Tiny Factory check.

The tests build tiny fixture trees under tmp_path and drive the check
through its injectable runner and pytest entry points, so they never
need Postgres, Valkey, or the network. One test runs a real nested
pytest session in a subprocess to prove the NOT RUN reporting.
"""

from __future__ import annotations

import importlib.util
import subprocess
import sys
import textwrap
from collections.abc import Callable
from pathlib import Path
from types import SimpleNamespace

import pytest

REPO_ROOT = Path(__file__).resolve().parents[1]
CHECK_PATH = REPO_ROOT / "tools" / "tiny-factory-check" / "check.py"


def _load_check() -> SimpleNamespace:
    spec = importlib.util.spec_from_file_location("tiny_factory_check", CHECK_PATH)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return SimpleNamespace(**vars(module))


check = _load_check()


def _touch(root: Path, relative: str) -> Path:
    path = root / relative
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("value = 1\n", encoding="utf-8")
    return path


def _fake_runner(
    codes: dict[str, int],
) -> tuple[Callable[..., subprocess.CompletedProcess[str]], list[list[str]]]:
    calls: list[list[str]] = []

    def run(argv: list[str], cwd: Path | None = None) -> subprocess.CompletedProcess[str]:
        calls.append(list(argv))
        return subprocess.CompletedProcess(argv, codes.get(argv[0], 0))

    return run, calls


def _fake_pytest_main(code: int) -> tuple[Callable[..., int], list[list[str]]]:
    calls: list[list[str]] = []

    def run_pytest(args: list[str], plugins: object = None) -> int:
        calls.append(list(args))
        return code

    return run_pytest, calls


def test_parse_changed_files_keeps_spaces_and_globs_whole() -> None:
    raw = "\n".join(
        [
            "apps/api/tests/test_file with spaces.py",
            "",
            "apps/*/test_*.py",
            "  padded/path.py  ",
            "",
        ]
    )
    assert check.parse_changed_files(raw) == [
        "apps/api/tests/test_file with spaces.py",
        "apps/*/test_*.py",
        "padded/path.py",
    ]


def test_deleted_and_missing_paths_are_skipped_with_a_message(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    _touch(tmp_path, "apps/api/tests/test_file with spaces.py")
    runner, runner_calls = _fake_runner({})
    pytest_main, pytest_calls = _fake_pytest_main(0)
    raw = "\n".join(
        [
            "apps/api/tests/test_file with spaces.py",
            "apps/api/tests/test_deleted.py",
            "gone.py",
        ]
    )
    code = check.main(
        root=tmp_path,
        env={"TF_CHANGED_FILES": raw},
        runner=runner,
        pytest_main=pytest_main,
    )
    out = capsys.readouterr().out
    assert code == 0
    assert "check: skipping deleted/missing: apps/api/tests/test_deleted.py" in out
    assert "check: skipping deleted/missing: gone.py" in out
    spaced = "apps/api/tests/test_file with spaces.py"
    assert runner_calls[0] == ["ruff", "check", "--force-exclude", "--", spaced]
    assert pytest_calls[0][-2] == "--"
    assert pytest_calls[0][-1].endswith(spaced)


def test_empty_changed_files_exits_zero_without_running_anything(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    def forbidden_runner(argv: list[str], cwd: Path | None = None) -> object:
        raise AssertionError(f"runner must not be called: {argv}")

    def forbidden_pytest(args: list[str], plugins: object = None) -> object:
        raise AssertionError(f"pytest must not be called: {args}")

    code = check.main(
        root=tmp_path,
        env={"TF_CHANGED_FILES": "\n\n"},
        runner=forbidden_runner,
        pytest_main=forbidden_pytest,
    )
    assert code == 0
    assert "check: no matching offline Python tests (ruff/mypy only)" in (capsys.readouterr().out)


def test_online_only_test_file_is_not_run_offline(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    relative = "packages/protected-hooks/tests/test_schema_serving.py"
    _touch(tmp_path, relative)
    runner, _runner_calls = _fake_runner({})
    pytest_main, pytest_calls = _fake_pytest_main(0)
    code = check.main(
        root=tmp_path,
        env={"TF_CHANGED_FILES": relative},
        runner=runner,
        pytest_main=pytest_main,
    )
    assert code == 0
    assert pytest_calls == []
    assert f"check: NOT RUN (needs network): {relative}" in capsys.readouterr().out


def test_openapi_change_selects_the_drift_test(tmp_path: Path) -> None:
    _touch(tmp_path, "apps/api/openapi.json")
    _touch(tmp_path, "apps/api/tests/test_openapi_drift.py")
    assert check.collect_test_files(tmp_path, ["apps/api/openapi.json"]) == [
        "apps/api/tests/test_openapi_drift.py"
    ]


def test_package_and_tool_stem_matching_deduplicates(tmp_path: Path) -> None:
    _touch(tmp_path, "packages/curie-internal/src/curie_internal/factory_cause.py")
    _touch(tmp_path, "packages/curie-internal/tests/test_factory_cause.py")
    _touch(tmp_path, "packages/curie-internal/tests/test_factory_cause_extra.py")
    _touch(tmp_path, "packages/curie-internal/tests/test_other.py")
    _touch(tmp_path, "tools/sometool/widget.py")
    _touch(tmp_path, "tools/sometool/tests/test_widget.py")
    _touch(tmp_path, "tools/sometool/tests/test_widget_helpers.py")
    changed = [
        "packages/curie-internal/src/curie_internal/factory_cause.py",
        "packages/curie-internal/tests/test_factory_cause.py",
        "tools/sometool/widget.py",
    ]
    assert check.collect_test_files(tmp_path, changed) == [
        "packages/curie-internal/tests/test_factory_cause.py",
        "packages/curie-internal/tests/test_factory_cause_extra.py",
        "tools/sometool/tests/test_widget.py",
        "tools/sometool/tests/test_widget_helpers.py",
    ]


@pytest.mark.parametrize(
    ("relative", "expected"),
    [
        ("apps/api/src/curie_api/models.py", True),
        ("packages/curie-internal/src/curie_internal/x.py", True),
        ("adapters/discord/src/a/b.py", True),
        ("runner/src/run.py", True),
        ("tools/doclint/src/lint.py", True),
        ("tools/wire-tolerance-gate/src/gate.py", True),
        ("apps/api/tests/test_x.py", False),
        ("tools/other-tool/src/tool.py", False),
        ("tools/tiny-factory-check/check.py", False),
    ],
)
def test_mypy_roots_match_ci(relative: str, expected: bool) -> None:
    assert check.is_mypy_file(relative) is expected


def test_root_fixture_deselection_uses_transitive_fixturenames() -> None:
    plugin = check.OfflineSelectionPlugin()
    needs_db = SimpleNamespace(
        nodeid="tests/test_a.py::test_needs_db",
        fixturenames=["clean_db", "migrated", "_disposable_db", "client"],
    )
    needs_valkey = SimpleNamespace(
        nodeid="tests/test_a.py::test_needs_valkey",
        fixturenames=["sync_redis", "names"],
    )
    offline = SimpleNamespace(
        nodeid="tests/test_a.py::test_offline",
        fixturenames=["tmp_path"],
    )
    items = [needs_db, needs_valkey, offline]
    plugin.pytest_collection_modifyitems(items)
    assert items == [offline]
    assert plugin.deselected == [
        "tests/test_a.py::test_needs_db",
        "tests/test_a.py::test_needs_valkey",
    ]


def test_nested_pytest_run_prints_not_run_and_keeps_offline_sibling(
    tmp_path: Path,
) -> None:
    _touch(tmp_path, "conftest.py")
    (tmp_path / "conftest.py").write_text(
        textwrap.dedent(
            """
            import pytest


            @pytest.fixture
            def _disposable_db():
                return object()


            @pytest.fixture
            def clean_db(_disposable_db):
                return _disposable_db
            """
        ),
        encoding="utf-8",
    )
    _touch(tmp_path, "tests/test_sample.py")
    (tmp_path / "tests" / "test_sample.py").write_text(
        "def test_needs_db(clean_db):\n"
        "    assert clean_db is not None\n"
        "\n"
        "\n"
        "def test_offline():\n"
        "    assert 1 == 1\n",
        encoding="utf-8",
    )
    driver = tmp_path / "driver.py"
    driver.write_text(
        textwrap.dedent(
            f"""
            import importlib.util
            import os
            import sys
            from pathlib import Path

            spec = importlib.util.spec_from_file_location(
                "tiny_factory_check", {str(CHECK_PATH)!r}
            )
            module = importlib.util.module_from_spec(spec)
            spec.loader.exec_module(module)
            root = Path({str(tmp_path)!r})
            os.chdir(root)
            sys.exit(module.run_offline_tests(root, ["tests/test_sample.py"])[0])
            """
        ),
        encoding="utf-8",
    )
    completed = subprocess.run(
        [sys.executable, str(driver)],
        cwd=tmp_path,
        capture_output=True,
        text=True,
        check=False,
    )
    assert completed.returncode == 0, completed.stdout + completed.stderr
    assert (
        "check: NOT RUN (needs Postgres/Valkey): tests/test_sample.py::test_needs_db"
    ) in completed.stdout
    assert "1 passed" in completed.stdout


def test_ruff_failure_exits_nonzero_before_mypy_and_pytest(tmp_path: Path) -> None:
    _touch(tmp_path, "apps/api/src/curie_api/models.py")
    _touch(tmp_path, "apps/api/tests/test_models.py")
    runner, runner_calls = _fake_runner({"ruff": 1})
    pytest_main, pytest_calls = _fake_pytest_main(0)
    code = check.main(
        root=tmp_path,
        env={
            "TF_CHANGED_FILES": ("apps/api/src/curie_api/models.py\napps/api/tests/test_models.py")
        },
        runner=runner,
        pytest_main=pytest_main,
    )
    assert code == 1
    assert [call[0] for call in runner_calls] == ["ruff"]
    assert pytest_calls == []


def test_mypy_failure_exits_nonzero_before_pytest(tmp_path: Path) -> None:
    _touch(tmp_path, "apps/api/src/curie_api/models.py")
    _touch(tmp_path, "apps/api/tests/test_models.py")
    runner, runner_calls = _fake_runner({"mypy": 1})
    pytest_main, pytest_calls = _fake_pytest_main(0)
    code = check.main(
        root=tmp_path,
        env={
            "TF_CHANGED_FILES": ("apps/api/src/curie_api/models.py\napps/api/tests/test_models.py")
        },
        runner=runner,
        pytest_main=pytest_main,
    )
    assert code == 1
    assert [call[0] for call in runner_calls] == ["ruff", "mypy"]
    assert runner_calls[1] == ["mypy", "--", "apps/api/src/curie_api/models.py"]
    assert pytest_calls == []


def test_offline_pytest_failure_exits_nonzero(tmp_path: Path) -> None:
    _touch(tmp_path, "apps/api/tests/test_models.py")
    runner, _runner_calls = _fake_runner({})
    pytest_main, pytest_calls = _fake_pytest_main(1)
    code = check.main(
        root=tmp_path,
        env={"TF_CHANGED_FILES": "apps/api/tests/test_models.py"},
        runner=runner,
        pytest_main=pytest_main,
    )
    assert code == 1
    assert pytest_calls == [
        [
            "-q",
            "-p",
            "no:cacheprovider",
            "--",
            str(tmp_path / "apps/api/tests/test_models.py"),
        ]
    ]


def test_partition_rejects_absolute_parent_and_escaping_symlink(tmp_path: Path) -> None:
    root = tmp_path / "repo"
    root.mkdir()
    outside = tmp_path / "outside.py"
    outside.write_text("value = 1\n", encoding="utf-8")
    (root / "ok.py").write_text("value = 1\n", encoding="utf-8")
    (root / "escape.py").symlink_to(outside)
    existing, missing = check.partition_existing(
        root, [str(outside), "../outside.py", "escape.py", "ok.py"]
    )
    assert existing == ["ok.py"]
    assert missing == [str(outside), "../outside.py", "escape.py"]


def test_main_defaults_to_repository_root_from_any_cwd(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.chdir(tmp_path)
    runner, runner_calls = _fake_runner({})
    pytest_main, pytest_calls = _fake_pytest_main(0)
    code = check.main(
        env={"TF_CHANGED_FILES": "tools/tiny-factory-check/check.py"},
        runner=runner,
        pytest_main=pytest_main,
    )
    assert code == 0
    assert runner_calls == [
        ["ruff", "check", "--force-exclude", "--", "tools/tiny-factory-check/check.py"]
    ]
    assert "skipping deleted/missing" not in capsys.readouterr().out
    assert pytest_calls == []


def _run_nested(tmp_path: Path, test_file: str) -> subprocess.CompletedProcess[str]:
    driver = tmp_path / "driver.py"
    driver.write_text(
        textwrap.dedent(
            f"""
            import importlib.util
            import os
            import sys
            from pathlib import Path

            spec = importlib.util.spec_from_file_location(
                "tiny_factory_check", {str(CHECK_PATH)!r}
            )
            module = importlib.util.module_from_spec(spec)
            spec.loader.exec_module(module)
            root = Path({str(tmp_path)!r})
            os.chdir(root)
            sys.exit(module.run_offline_tests(root, [{test_file!r}])[0])
            """
        ),
        encoding="utf-8",
    )
    return subprocess.run(
        [sys.executable, str(driver)],
        cwd=tmp_path,
        capture_output=True,
        text=True,
        check=False,
    )


def test_nested_run_where_every_test_needs_db_exits_zero(tmp_path: Path) -> None:
    (tmp_path / "conftest.py").write_text(
        textwrap.dedent(
            """
            import pytest


            @pytest.fixture
            def _disposable_db():
                return object()


            @pytest.fixture
            def clean_db(_disposable_db):
                return _disposable_db
            """
        ),
        encoding="utf-8",
    )
    _touch(tmp_path, "tests/test_all_db.py")
    (tmp_path / "tests" / "test_all_db.py").write_text(
        "def test_needs_db(clean_db):\n    assert clean_db is not None\n",
        encoding="utf-8",
    )
    completed = _run_nested(tmp_path, "tests/test_all_db.py")
    assert completed.returncode == 0, completed.stdout + completed.stderr
    assert (
        "check: NOT RUN (needs Postgres/Valkey): tests/test_all_db.py::test_needs_db"
    ) in completed.stdout
    assert "all collected tests needed Postgres/Valkey" in completed.stdout


def test_nested_run_prints_not_run_for_connect_or_skip_skips(tmp_path: Path) -> None:
    (tmp_path / "conftest.py").write_text(
        textwrap.dedent(
            """
            import pytest


            @pytest.fixture
            def guarded_valkey():
                pytest.skip("Valkey not reachable at localhost:26379: Error 111")
            """
        ),
        encoding="utf-8",
    )
    _touch(tmp_path, "tests/test_skips.py")
    (tmp_path / "tests" / "test_skips.py").write_text(
        "def test_needs_valkey(guarded_valkey):\n"
        "    assert guarded_valkey is not None\n"
        "\n"
        "\n"
        "def test_offline():\n"
        "    assert 1 == 1\n",
        encoding="utf-8",
    )
    completed = _run_nested(tmp_path, "tests/test_skips.py")
    assert completed.returncode == 0, completed.stdout + completed.stderr
    assert (
        "check: NOT RUN (needs Postgres/Valkey): tests/test_skips.py::test_needs_valkey"
    ) in completed.stdout
    assert "1 passed" in completed.stdout
    assert "1 skipped" in completed.stdout
