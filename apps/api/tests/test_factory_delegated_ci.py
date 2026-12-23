"""Guard for delegated verification rows (#6416).

``.curie/verification.json`` hands the ``api`` and ``worker`` tests to a
required CI check. That delegation is proof only while the named check's
test jobs actually run on a factory pull request head, so this guard ties
the three declarations together: the verification rows, the workflow that
defers the Python shards on an unlabeled pull request, and the factory
gate that applies the deep label and holds proof to the shards. If a row
is repointed at a check that skips its tests on a factory pull request,
the first test fails; if the gate ever accepts the aggregate alone, the
second fails.
"""

from __future__ import annotations

import json
import re
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

from curie_api import factory_ci
from curie_api.forges.config import CiPolicyConfig, RequiredCheckConfig
from curie_api.forges.github.ci import CiDetail
from forge_fakes.github import ci_view

ROOT = Path(__file__).resolve().parents[3]
HEAD = "a1" * 20
PUBLISHED = datetime(2026, 9, 24, 12, 0, 0, tzinfo=UTC)


def _delegated_targets() -> set[str]:
    verification = json.loads((ROOT / ".curie" / "verification.json").read_text())
    return {
        check["delegated_to"]
        for check in verification["checks"]
        if isinstance(check.get("delegated_to"), str)
    }


def _workflow() -> str:
    return (ROOT / ".github" / "workflows" / "ci.yaml").read_text()


def test_every_delegated_row_names_the_deep_gated_python_aggregate() -> None:
    targets = _delegated_targets()
    assert targets

    workflow = _workflow()
    aggregate = re.search(r"(?m)^  python:\n    name: (.+)$", workflow)
    assert aggregate is not None
    # Every delegated row names the aggregate whose shards the deep tiers run.
    assert targets == {aggregate.group(1).strip()}
    # The shard jobs run only when the deep selection is true, which a pull
    # request reaches only through the label the factory applies.
    assert "needs.changes.outputs.deep == 'true'" in workflow
    assert "Python pytest (shard" in workflow
    label = re.search(r"pull_request\.labels\.\*\.name, '([^']+)'", workflow)
    assert label is not None
    # The label is repository configuration, carried by the binding into the
    # gate's Python policy; no label name is baked into the factory.
    required = RequiredCheckConfig.model_validate(
        {
            "key": aggregate.group(1).strip(),
            "paths": ["apps/api"],
            "pending_key_prefix": "Python pytest (shard ",
            "deep_label": label.group(1),
        }
    )
    python_ci, _ = factory_ci.ci_policies(CiPolicyConfig(required=required))
    assert python_ci is not None
    assert python_ci.deep_label == label.group(1)


def test_delegated_rows_are_held_to_the_shard_jobs_on_the_head() -> None:
    for target in _delegated_targets():
        detail = CiDetail(
            state="observed",
            reason=None,
            head_sha=HEAD,
            check_runs=[
                {"id": 1, "name": "lint", "status": "completed", "conclusion": "success"},
                {
                    "id": 2,
                    "name": target,
                    "status": "completed",
                    "conclusion": "success",
                    "app": {"slug": "github-actions"},
                },
                {
                    "id": 3,
                    "name": "Python pytest (shard 1/12)",
                    "status": "completed",
                    "conclusion": "skipped",
                },
            ],
            statuses=[],
            annotations={},
        )
        verdict: Any = factory_ci.decide(
            ci_view(detail),
            now=PUBLISHED + timedelta(seconds=130),
            published_at=PUBLISHED,
            execution_deadline=PUBLISHED + timedelta(seconds=1800),
            ci_wait_seconds=1200,
            changed_paths=["apps/api/tests/test_example.py"],
            python_ci=factory_ci.PythonCiPolicy(
                check=target,
                paths=("apps/api",),
                pending_check_prefix="Python pytest (shard ",
                deep_label="ci:deep",
            ),
            metadata_ci=None,
            delegated_checks=(target,),
        )
        assert verdict.kind == "pending"
        assert verdict.reason == "delegated_ci_shards_skipped"
        assert "ci:deep" in (verdict.note or "")
