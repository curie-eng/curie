"""Git-backed coverage for released-upgrade workflow hunk selection."""

from __future__ import annotations

import importlib.util
import json
import os
import subprocess
import sys
from pathlib import Path
from types import ModuleType
from typing import Any

import pytest
import yaml

_YAML_LOADER = getattr(yaml, "CSafeLoader", yaml.SafeLoader)
_YAML_DUMPER = getattr(yaml, "CSafeDumper", yaml.SafeDumper)


def _yaml_load(text: str) -> Any:
    return yaml.load(text, Loader=_YAML_LOADER)


def _yaml_dump(data: Any, **kwargs: Any) -> str:
    return str(yaml.dump(data, Dumper=_YAML_DUMPER, **kwargs))

REPO_ROOT = Path(__file__).resolve().parents[3]
SELECTOR = REPO_ROOT / "tools" / "e2e-ci-selection" / "select_tiers.py"
REGISTRY = REPO_ROOT / ".github" / "e2e-selection.yaml"
WORKFLOW_PATH = Path(".github/workflows/ci.yaml")
TARGETS = (
    "e2e-released-upgrade",
    "e2e-released-upgrade-negative",
    "e2e-cluster-upgrade-matrix-shards",
    "e2e-cluster-upgrade-matrix",
)
JOBS = ("before", *TARGETS, "after")


def _load_module(name: str, path: Path) -> ModuleType:
    spec = importlib.util.spec_from_file_location(name, path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


SELECTOR_MODULE = _load_module("select_tiers_workflow_test", SELECTOR)
SELECTION_TESTS = _load_module(
    "e2e_selection_workflow_test", Path(__file__).with_name("test_e2e_ci_selection.py")
)


def _git(repo: Path, *args: str) -> str:
    result = subprocess.run(
        ["git", *args], cwd=repo, capture_output=True, text=True, check=True
    )
    return result.stdout.strip()


def _workflow(jobs: tuple[str, ...] = JOBS) -> str:
    # Selection reads the candidate chart job even when the changed hunk is
    # elsewhere. Keep its real steps in these otherwise minimal workflows.
    chart_job = "e2e-cluster-chart-regressions"
    chart = _yaml_load((REPO_ROOT / WORKFLOW_PATH).read_text())["jobs"][chart_job]
    chart_text = _yaml_dump({chart_job: chart}, sort_keys=False)
    return "name: Example CI\njobs:\n" + "".join(
        "  " + line for line in chart_text.splitlines(keepends=True)
    ) + "".join(
        f"  {job}:\n    runs-on: ubuntu-latest\n    steps:\n"
        f"      - run: echo {job}\n"
        for job in jobs
    )


@pytest.fixture
def git_repo(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> tuple[Path, str]:
    repo = tmp_path / "repo"
    repo.mkdir()
    _git(repo, "init", "-q")
    _git(repo, "config", "user.name", "Example Tester")
    _git(repo, "config", "user.email", "tester@example.com")
    path = repo / WORKFLOW_PATH
    path.parent.mkdir(parents=True)
    path.write_text(_workflow(), encoding="utf-8")
    _git(repo, "add", ".")
    _git(repo, "commit", "-qm", "base")
    monkeypatch.chdir(repo)
    return repo, _git(repo, "rev-parse", "HEAD")


def _commit_workflow(repo: Path, content: str) -> str:
    (repo / WORKFLOW_PATH).write_text(content, encoding="utf-8")
    _git(repo, "add", ".")
    _git(repo, "commit", "-qm", "candidate")
    return _git(repo, "rev-parse", "HEAD")


def _invoke_selector(
    repo: Path, tmp_path: Path, *options: str
) -> tuple[subprocess.CompletedProcess[str], dict[str, str]]:
    output_path = tmp_path / "selector-output"
    result = subprocess.run(
        [sys.executable, str(SELECTOR), "--registry", str(REGISTRY), *options],
        cwd=repo,
        env={**os.environ, "GITHUB_OUTPUT": str(output_path)},
        capture_output=True,
        text=True,
        check=False,
    )
    output = dict(
        line.split("=", 1)
        for line in output_path.read_text(encoding="utf-8").splitlines()
    ) if output_path.exists() else {}
    return result, output


@pytest.mark.parametrize("target", TARGETS)
def test_each_upgrade_job_edit_selects_upgrade(
    git_repo: tuple[Path, str], target: str
) -> None:
    repo, base = git_repo
    head = _commit_workflow(repo, _workflow().replace(f"echo {target}\n", "echo changed\n"))

    assert SELECTOR_MODULE._changes_upgrade_workflow_jobs(base, head) is True


def test_old_side_deletion_selects_upgrade(git_repo: tuple[Path, str]) -> None:
    repo, base = git_repo
    head = _commit_workflow(
        repo, _workflow().replace("      - run: echo e2e-released-upgrade\n", "")
    )

    assert SELECTOR_MODULE._changes_upgrade_workflow_jobs(base, head) is True


def test_deleted_upgrade_job_selects_upgrade(git_repo: tuple[Path, str]) -> None:
    repo, base = git_repo
    head = _commit_workflow(repo, _workflow(tuple(j for j in JOBS if j != TARGETS[0])))

    assert SELECTOR_MODULE._changes_upgrade_workflow_jobs(base, head) is True


@pytest.mark.parametrize("neighbor", ("before", "after"))
def test_adjacent_non_upgrade_job_edit_does_not_select(
    git_repo: tuple[Path, str], neighbor: str
) -> None:
    repo, base = git_repo
    head = _commit_workflow(repo, _workflow().replace(f"echo {neighbor}", "echo changed"))

    assert SELECTOR_MODULE._changes_upgrade_workflow_jobs(base, head) is False


def test_insertion_before_first_upgrade_header_is_not_inside_it(
    git_repo: tuple[Path, str],
) -> None:
    repo, base = git_repo
    head = _commit_workflow(
        repo, _workflow().replace(
            "  e2e-released-upgrade:\n", "  # before upgrade header\n  e2e-released-upgrade:\n", 1
        )
    )

    assert SELECTOR_MODULE._changes_upgrade_workflow_jobs(base, head) is False


def test_insertion_after_upgrade_header_selects_upgrade(
    git_repo: tuple[Path, str],
) -> None:
    repo, base = git_repo
    head = _commit_workflow(
        repo, _workflow().replace(
            "  e2e-released-upgrade:\n",
            "  e2e-released-upgrade:\n    # inside upgrade job\n",
            1,
        )
    )

    assert SELECTOR_MODULE._changes_upgrade_workflow_jobs(base, head) is True


def test_insertion_before_next_job_header_belongs_to_preceding_upgrade(
    git_repo: tuple[Path, str],
) -> None:
    repo, base = git_repo
    head = _commit_workflow(
        repo, _workflow().replace("  after:\n", "  # before next header\n  after:\n", 1)
    )

    assert SELECTOR_MODULE._changes_upgrade_workflow_jobs(base, head) is True


def test_insertion_after_next_job_header_does_not_select_upgrade(
    git_repo: tuple[Path, str],
) -> None:
    repo, base = git_repo
    head = _commit_workflow(
        repo, _workflow().replace("  after:\n", "  after:\n    # inside after\n", 1)
    )

    assert SELECTOR_MODULE._changes_upgrade_workflow_jobs(base, head) is False


@pytest.mark.parametrize(
    "changed",
    (
        "name: [invalid\njobs:\n",
        _workflow() + "  e2e-released-upgrade:\n    runs-on: ubuntu-latest\n",
        _workflow(tuple(j for j in JOBS if j != TARGETS[0])).replace(
            "jobs:\n", "other:\n  e2e-released-upgrade:\n    runs-on: ubuntu-latest\njobs:\n"
        ),
    ),
)
def test_malformed_duplicate_or_moved_anchor_fails_closed(
    git_repo: tuple[Path, str], changed: str
) -> None:
    repo, base = git_repo
    head = _commit_workflow(repo, changed)

    with pytest.raises(SELECTOR_MODULE.RegistryError):
        SELECTOR_MODULE._changes_upgrade_workflow_jobs(base, head)


def test_renamed_upgrade_job_still_selects_old_side(
    git_repo: tuple[Path, str],
) -> None:
    repo, base = git_repo
    head = _commit_workflow(
        repo, _workflow().replace("  e2e-released-upgrade:\n", "  renamed-upgrade:\n", 1)
    )

    assert SELECTOR_MODULE._changes_upgrade_workflow_jobs(base, head) is True


def test_workflow_change_without_text_hunk_fails_closed(
    git_repo: tuple[Path, str], monkeypatch: pytest.MonkeyPatch
) -> None:
    repo, base = git_repo
    head = _commit_workflow(repo, _workflow().replace("Example CI", "Changed CI"))
    real_run = SELECTOR_MODULE.subprocess.run

    def no_hunks(command: list[str], **kwargs: object) -> subprocess.CompletedProcess[str]:
        if command[:3] == ["git", "diff", "--no-renames"]:
            return subprocess.CompletedProcess(command, 0, "diff --git a/ci.yaml b/ci.yaml\n", "")
        return real_run(command, **kwargs)

    monkeypatch.setattr(SELECTOR_MODULE.subprocess, "run", no_hunks)
    with pytest.raises(SELECTOR_MODULE.RegistryError):
        SELECTOR_MODULE._changes_upgrade_workflow_jobs(base, head)


def test_single_line_flow_job_edit_selects_upgrade(
    git_repo: tuple[Path, str],
) -> None:
    repo, base = git_repo
    flow_job = "  e2e-released-upgrade: {runs-on: ubuntu-latest, steps: [{run: echo old}]}\n"
    block_job = (
        "  e2e-released-upgrade:\n"
        "    runs-on: ubuntu-latest\n"
        "    steps:\n"
        "      - run: echo e2e-released-upgrade\n"
    )
    # Both commits use the valid compact representation; only its command changes.
    (repo / WORKFLOW_PATH).write_text(
        _workflow().replace(block_job, flow_job), encoding="utf-8"
    )
    _git(repo, "add", ".")
    _git(repo, "commit", "-qm", "flow base")
    base = _git(repo, "rev-parse", "HEAD")
    head = _commit_workflow(
        repo, _workflow().replace(block_job, flow_job.replace("echo old", "echo new"))
    )

    assert SELECTOR_MODULE._changes_upgrade_workflow_jobs(base, head) is True


def test_multiline_flow_job_final_line_selects_upgrade(
    git_repo: tuple[Path, str],
) -> None:
    repo, _ = git_repo
    block_job = (
        "  e2e-released-upgrade:\n"
        "    runs-on: ubuntu-latest\n"
        "    steps:\n"
        "      - run: echo e2e-released-upgrade\n"
    )
    flow_job = (
        "  e2e-released-upgrade: {runs-on: ubuntu-latest,\n"
        "    steps: [{run: echo old}]}\n"
    )
    (repo / WORKFLOW_PATH).write_text(
        _workflow().replace(block_job, flow_job), encoding="utf-8"
    )
    _git(repo, "add", ".")
    _git(repo, "commit", "-qm", "flow base")
    base = _git(repo, "rev-parse", "HEAD")
    head = _commit_workflow(
        repo, _workflow().replace(block_job, flow_job.replace("echo old", "echo new"))
    )

    assert SELECTOR_MODULE._changes_upgrade_workflow_jobs(base, head) is True


@pytest.mark.parametrize("change", ("retarget", "anchor edit"))
def test_aliased_upgrade_job_fails_closed(
    git_repo: tuple[Path, str], change: str
) -> None:
    repo, _ = git_repo
    base_text = _workflow(("before", "second", *TARGETS, "after")).replace(
        "  before:\n",
        "  before: &first\n",
        1,
    ).replace("  second:\n", "  second: &second\n", 1)
    block_job = (
        "  e2e-released-upgrade:\n"
        "    runs-on: ubuntu-latest\n"
        "    steps:\n"
        "      - run: echo e2e-released-upgrade\n"
    )
    base_text = base_text.replace(block_job, "  e2e-released-upgrade: *first\n")
    (repo / WORKFLOW_PATH).write_text(base_text, encoding="utf-8")
    _git(repo, "add", ".")
    _git(repo, "commit", "-qm", "alias base")
    base = _git(repo, "rev-parse", "HEAD")
    if change == "retarget":
        changed = base_text.replace("e2e-released-upgrade: *first", "e2e-released-upgrade: *second")
    else:
        changed = base_text.replace("echo before", "echo changed")
    head = _commit_workflow(repo, changed)

    with pytest.raises(SELECTOR_MODULE.RegistryError):
        SELECTOR_MODULE._changes_upgrade_workflow_jobs(base, head)


@pytest.mark.parametrize("omit_kind", (False, True), ids=("main", "next"))
@pytest.mark.parametrize("target", TARGETS)
def test_relevant_workflow_edit_runs_upgrade_smoke_before_merge(
    git_repo: tuple[Path, str], tmp_path: Path, omit_kind: bool, target: str
) -> None:
    repo, base = git_repo
    head = _commit_workflow(
        repo, _workflow().replace(f"echo {target}\n", "echo changed\n", 1)
    )
    options = ("--base", base, "--head", head)
    if omit_kind:
        options += ("--omit-kind",)

    result, output = _invoke_selector(repo, tmp_path, *options)

    assert result.returncode == 0, result.stderr
    assert output["released_upgrade"] == "true"
    assert output["released_upgrade_full"] == "false"
    assert output["cluster"] == str(not omit_kind).lower()
    SELECTION_TESTS._assert_upgrade_smoke_shards(tmp_path, output)


def test_unrelated_workflow_edit_keeps_upgrade_tier_off(
    git_repo: tuple[Path, str], tmp_path: Path
) -> None:
    repo, base = git_repo
    head = _commit_workflow(repo, _workflow().replace("echo before", "echo changed"))

    result, output = _invoke_selector(repo, tmp_path, "--base", base, "--head", head)

    assert result.returncode == 0, result.stderr
    assert output["released_upgrade"] == "false"
    assert output["released_upgrade_full"] == "false"


def test_ordinary_upgrade_code_edit_remains_smoke_only(
    git_repo: tuple[Path, str], tmp_path: Path
) -> None:
    repo, base = git_repo
    chart = repo / "charts/curie/values.yaml"
    chart.parent.mkdir(parents=True)
    chart.write_text("example: true\n", encoding="utf-8")
    _git(repo, "add", ".")
    _git(repo, "commit", "-qm", "chart edit")
    head = _git(repo, "rev-parse", "HEAD")

    result, output = _invoke_selector(repo, tmp_path, "--base", base, "--head", head)

    assert result.returncode == 0, result.stderr
    assert output["released_upgrade"] == "true"
    assert output["released_upgrade_full"] == "false"


def test_path_only_workflow_selection_has_no_hunks_to_select(tmp_path: Path) -> None:
    workflow = tmp_path / WORKFLOW_PATH
    workflow.parent.mkdir(parents=True)
    workflow.write_text(_workflow(), encoding="utf-8")
    result, output = _invoke_selector(
        tmp_path, tmp_path, "--path", WORKFLOW_PATH.as_posix()
    )

    assert result.returncode == 0, result.stderr
    assert output["released_upgrade"] == "false"
    assert output["released_upgrade_full"] == "false"


def test_ordinary_next_pr_still_omits_kind(
    git_repo: tuple[Path, str], tmp_path: Path
) -> None:
    repo, base = git_repo
    head = _commit_workflow(repo, _workflow().replace("echo before", "echo changed"))

    result, output = _invoke_selector(
        repo, tmp_path, "--base", base, "--head", head, "--omit-kind"
    )

    assert result.returncode == 0, result.stderr
    assert output["cluster"] == "false"
    assert output["released_upgrade"] == "false"
    assert output["released_upgrade_full"] == "false"


@pytest.mark.parametrize(
    "changed", [
        "README.md", "cli/src/queue-example.rs", "apps/worker/src/queue_example.py",
        "tools/factory-e2e/queue-example.py", "charts/curie/templates/queue-example.yaml",
        "apps/api/migrations/versions/queue_example.py",
    ],
)
@pytest.mark.parametrize("train", ["main", "next"])
def test_merge_group_payload_selects_pr_tiers_and_full_pytest(
    git_repo: tuple[Path, str], tmp_path: Path, changed: str, train: str,
) -> None:
    repo, base = git_repo
    _git(repo, "branch", "-M", train)
    _git(repo, "remote", "add", "origin", str(repo))
    _git(repo, "checkout", "-qb", "candidate")
    path = repo / changed
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("example\n")
    _git(repo, "add", ".")
    _git(repo, "commit", "-qm", "change")
    head = _git(repo, "rev-parse", "HEAD")
    # Payload schema: https://docs.github.com/en/webhooks/webhook-events-and-payloads#merge_group
    payload = {"action": "checks_requested", "merge_group": {
        "base_sha": base, "head_sha": head, "base_ref": f"refs/heads/{train}",
        "head_ref": f"refs/heads/gh-readonly-queue/{train}/pr-1-{head}",
    }}
    workflow = _yaml_load((REPO_ROOT / WORKFLOW_PATH).read_text())
    script = next(step["run"] for step in workflow["jobs"]["changes"]["steps"]
                  if step.get("id") == "filter")
    selections = []
    for event in ("pull_request", "merge_group"):
        rendered = script
        for expression, value in {
            "github.event_name": event,
            "github.base_ref": train if event == "pull_request" else "",
            "github.event.merge_group.base_sha": payload["merge_group"]["base_sha"],
            "github.event.merge_group.head_sha": payload["merge_group"]["head_sha"],
        }.items():
            rendered = rendered.replace("${{ " + expression + " }}", value)
        assert "${{" not in rendered
        output = tmp_path / event
        # Execute the workflow's command through the real selector and Git diff.
        # The wrapper only replaces uv's dependency launcher and absolute paths.
        rendered = rendered.replace("tools/e2e-ci-selection/select_tiers.py", str(SELECTOR))
        rendered = rendered.replace(".github/e2e-selection.yaml", str(REGISTRY))
        result = subprocess.run(
            ["bash", "-e", "-c", 'uv() { shift 5; python3 "$@"; };\n' + rendered],
            cwd=repo, env={**os.environ, "GITHUB_OUTPUT": str(output)},
            capture_output=True, text=True,
        )
        assert result.returncode == 0, result.stdout + result.stderr
        selections.append(dict(line.split("=", 1) for line in output.read_text().splitlines()))
    pull_request, outputs = selections
    # Every tier matches the pull request's selection for the same diff.
    tiers = {key for key in pull_request if not key.startswith("pytest")}
    assert {key: outputs[key] for key in tiers} == {key: pull_request[key] for key in tiers}
    # The queue is the deep lane: pytest runs whenever the pull request ran it,
    # on the full scope and shard plan, never on the impact selection, so an
    # impact-selection miss fails before main.
    if pull_request["pytest"] == "true":
        assert outputs["pytest"] == "true"
    if outputs["pytest"] == "true":
        assert outputs["pytest_scope"] == "full"
        assert outputs["pytest_targets"] == ""
        assert outputs["pytest_deselect"] == ""
        assert (outputs["pytest_shards"], outputs["pytest_storage_shards"],
                outputs["pytest_full_shards"]) == ("12", "12", "12")
    if changed == "tools/factory-e2e/queue-example.py":
        assert outputs["factory"] == outputs["cluster"] == "true"
    if changed in {
        "charts/curie/templates/queue-example.yaml",
        "apps/api/migrations/versions/queue_example.py",
    }:
        assert "failed-first-install-retry" in json.loads(outputs["chart_scenarios"])


@pytest.mark.parametrize(
    "changed", ["README.md", "cli/src/queue-example.rs", "apps/docker-daemon/src/queue-example.rs"],
)
@pytest.mark.parametrize("job_id", ["rust-select", "image-proofs"])
def test_queue_subselectors_use_the_same_paths_as_pr(
    git_repo: tuple[Path, str], tmp_path: Path, changed: str, job_id: str,
) -> None:
    repo, _ = git_repo
    patterns = repo / ".github/rust-test-paths.txt"
    patterns.write_text((REPO_ROOT / ".github/rust-test-paths.txt").read_text())
    _git(repo, "add", ".")
    _git(repo, "commit", "-qm", "patterns")
    base = _git(repo, "rev-parse", "HEAD")
    _git(repo, "branch", "-M", "main")
    _git(repo, "remote", "add", "origin", str(repo))
    _git(repo, "checkout", "-qb", "candidate")
    path = repo / changed
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("example\n")
    _git(repo, "add", ".")
    _git(repo, "commit", "-qm", "change")
    head = _git(repo, "rev-parse", "HEAD")
    jobs = _yaml_load((REPO_ROOT / WORKFLOW_PATH).read_text())["jobs"]
    step_id = "select" if job_id == "rust-select" else "scope"
    step = next(step for step in jobs[job_id]["steps"] if step.get("id") == step_id)
    selections = []
    for event in ("pull_request", "merge_group"):
        values = {
            "github.event_name": event,
            "github.base_ref": "main" if event == "pull_request" else "",
            "github.event.merge_group.base_sha": base, "github.event.merge_group.head_sha": head,
            "needs.changes.outputs.version_only": "false",
        }
        environment = dict(os.environ)
        for key, expression in step["env"].items():
            for name, value in values.items():
                expression = expression.replace("${{ " + name + " }}", value)
            assert "${{" not in expression
            environment[key] = expression
        output = tmp_path / event
        environment.update(GITHUB_OUTPUT=str(output), RUNNER_TEMP=str(tmp_path))
        result = subprocess.run(["bash", "-e", "-c", step["run"]], cwd=repo,
                                env=environment, capture_output=True, text=True)
        assert result.returncode == 0, result.stdout + result.stderr
        selections.append(output.read_text())
        if event == "pull_request":
            # The merge-group route must use its payload bounds, even if HEAD moves.
            (repo / ".github/workflows/ci.yaml").write_text("later checkout\n")
            _git(repo, "add", ".")
            _git(repo, "commit", "-qm", "outside group")
    assert selections[0] == selections[1]
