"""Guard for delegated verification rows (#6416).

``.curie/verification.json`` hands the ``api`` and ``worker`` tests to named
CI jobs. That delegation is proof only while those jobs actually run on a
factory pull request head, so this guard ties the three declarations
together: the verification rows, the scoped workflow that runs the tests
when the deep label lands, and the binding proof policy the gate enforces.
Repointing a row at a check that skips its tests on a factory pull request,
renaming a workflow job, or loosening the verdict fails here.
"""

from __future__ import annotations

import json
import re
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

from curie_api import factory_ci
from curie_api.forges.config import CiPolicyConfig, RepositoryBindingConfig
from curie_api.forges.github.ci import CiDetail
from forge_fakes.github import ci_view

ROOT = Path(__file__).resolve().parents[3]
HEAD = "a1" * 20
PUBLISHED = datetime(2026, 9, 24, 12, 0, 0, tzinfo=UTC)
RUN_URL = "https://github.com/acme-corp/acme-bot/actions/runs/777/job/1"
API_JOB = "Factory database tests (api)"
WORKER_JOB = "Factory database tests (worker)"


def _delegated_targets() -> set[str]:
    verification = json.loads((ROOT / ".curie" / "verification.json").read_text())
    return {
        check["delegated_to"]
        for check in verification["checks"]
        if isinstance(check.get("delegated_to"), str)
    }


def _scoped_workflow() -> str:
    return (ROOT / ".github" / "workflows" / "factory-delegated-tests.yaml").read_text()


def _workflow_label(workflow: str) -> str:
    label = re.search(r"pull_request\.labels\.\*\.name, '([^']+)'", workflow)
    assert label is not None
    return label.group(1)


def test_every_delegated_row_names_a_scoped_workflow_job() -> None:
    targets = _delegated_targets()
    assert targets == {API_JOB, WORKER_JOB}

    workflow = _scoped_workflow()
    job_names = {
        name.replace(" shard ${{ matrix.shard }}", "")
        for name in re.findall(r"(?m)^    name: (.+)$", workflow)
    }
    assert job_names == targets
    # The api suite runs as a four-way matrix behind the aggregate check the
    # proof names; the aggregate passes only when every shard succeeded.
    assert "shard: [1, 2, 3, 4]" in workflow
    assert '--ci-shard "${{ matrix.shard }}/4"' in workflow
    assert "needs: [api-shard]" in workflow
    assert 'test "${{ needs.api-shard.result }}" = "success"' in workflow
    # Jobs start on the labeled event (and later pushes carrying the label),
    # never on an unlabeled pull request.
    assert "labeled" in workflow
    assert _workflow_label(workflow)
    # Both delegated suites always run, with Postgres required, not skipped.
    assert "pytest apps/api/tests" in workflow
    assert "pytest apps/worker/tests" in workflow
    assert "CI_REQUIRE_POSTGRES_TESTS" in workflow


def test_binding_proof_policy_carries_the_workflow_label_and_jobs() -> None:
    workflow = _scoped_workflow()
    binding = RepositoryBindingConfig.model_validate(
        {
            "alias": "repo",
            "code_host": "github",
            "project_id": "4401",
            "path": "acme-corp/acme-bot",
            "ci": CiPolicyConfig.model_validate(
                {
                    "delegated_proof": {
                        "deep_label": _workflow_label(workflow),
                        "jobs": sorted(_delegated_targets()),
                    }
                }
            ).model_dump(),
        }
    )
    proof = factory_ci.delegated_proof_policy(binding)
    assert proof is not None
    assert proof.deep_label == _workflow_label(workflow)
    assert set(proof.jobs) == _delegated_targets()


def _job(name: str, run_id: int, conclusion: str = "success") -> dict[str, Any]:
    return {
        "id": run_id,
        "name": name,
        "status": "completed",
        "conclusion": conclusion,
        "details_url": RUN_URL,
        "app": {"slug": "github-actions"},
    }


def _decide(detail: CiDetail, seconds: float) -> Any:
    return factory_ci.decide(
        ci_view(detail),
        now=PUBLISHED + timedelta(seconds=seconds),
        published_at=PUBLISHED,
        execution_deadline=PUBLISHED + timedelta(seconds=1800),
        ci_wait_seconds=1200,
        changed_paths=["apps/api/tests/test_example.py"],
        python_ci=None,
        metadata_ci=None,
        delegated_checks=(API_JOB, WORKER_JOB),
        delegated_proof=factory_ci.DelegatedProofPolicy(
            deep_label=_workflow_label(_scoped_workflow()), jobs=(API_JOB, WORKER_JOB)
        ),
    )


def test_delegated_rows_are_held_to_one_complete_native_run() -> None:
    partial = _decide(
        CiDetail(
            state="observed",
            reason=None,
            head_sha=HEAD,
            check_runs=[_job(API_JOB, 1)],
            statuses=[],
            annotations={},
        ),
        130,
    )
    assert partial.kind == "pending"
    assert partial.reason == "delegated_ci_missing"

    complete = _decide(
        CiDetail(
            state="observed",
            reason=None,
            head_sha=HEAD,
            check_runs=[_job(API_JOB, 1), _job(WORKER_JOB, 2)],
            statuses=[],
            annotations={},
        ),
        130,
    )
    assert complete.kind == "green"
