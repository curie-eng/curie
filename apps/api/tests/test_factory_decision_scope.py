"""The factory policy stop route and how a request that asked a decision ends (ADR 0299).

Each case admits a labelled issue through a signed GitHub issues webhook
against create_app(), acquires and starts its implementation request as the
worker does, and calls ``POST /work-items/scope`` over HTTP with the issue read
capability the internal mint route issues (the helpers of factory_run_support).
The work item's pilot workflow is enrolled in its factory's autonomy policy
through the production store, and the work item is governed through the
in-memory ``GovernedWorkItems`` port (production has no admitted source yet).
The base commit is read through a fake ``BaseFilesAt`` holding the boundary
catalog sources test_factory_scope.py classifies against; the GitHub contents
adapter itself is covered at its HTTP seam at the end of this file.

Answers are applied through `factory_decisions.apply_decision`, the one apply
every surface calls after its own identity and authority checks. Endings go
through the dispatch finish the worker's finish route calls, owner loss
through the lifecycle transitions the reconciler and worker drive, and plain
comments through the signed ``issue_comment`` webhook.
"""

# ruff: noqa: F811  (the shared fixtures are imported, then requested)

from __future__ import annotations

import asyncio
import base64
import dataclasses
import json
import sys
import uuid
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import httpx
import pytest
from sqlalchemy import update
from sqlalchemy.exc import OperationalError

sys.path.insert(0, str(Path(__file__).resolve().parent))

import factory_run_support as tr
from curie_api import coworker_policy, coworker_team_store, factory_questions
from curie_api import factory_decisions as fd
from curie_api.factory_autonomy import (
    PILOT_CI_OVERRIDE,
    AutonomyLevel,
    BoundWorkflow,
    Decision,
    DecisionReceipt,
)
from curie_api.factory_autonomy_store import enroll_workflow_in
from curie_api.forges.config import ForgesConfig
from curie_api.forges.errors import Unavailable
from curie_api.forges.github.base_files import GitHubBaseFiles, github_base_files_at
from curie_api.forges.types import Actor, RepositoryRef, TrackerIssueRef
from curie_api.models import WorkItem
from curie_api.routers import work_item_issue
from curie_api.workitems import lifecycle
from forge_fakes.github import (
    LABEL,
    REPO,
    REPO_ID,
    forges_document,
    github_repository_binding,
)
from forge_fakes.github_comments import (  # noqa: F401  (fixtures)
    _rows,
    admitted,
    comments,
)
from test_factory_publication_recovery import api  # noqa: F401  (fixture)
from test_factory_question_ending import (
    _lose_owner,
    _request,
    _requests,
    _round_row,
    _state_labels,
    _status_body,
    _take_over,
    _versions,
    _view,
)
from test_factory_scope import BASE as CATALOG
from test_factory_scope import DictFiles, Opener, _bytes, add, modify
from test_factory_terminus import _finish_unpublished, _reconcile
from test_github_answer_intake import (  # noqa: F401  (fixture)
    ANSWER,
    WRITER,
    World,
    _deliver,
    _outstanding,
    _receipts,
    world,
)

SCOPE_URL = "/work-items/scope"
CONTRACT_URL = "/work-items/completion-contract"
BASE_SHA = "3f2a9c1d0b7e6f5a4c3b2a1908f7e6d5c4b3a291"
WORKFLOW_ID = 7
ADMIN = Actor(id="platform-key", login="platform key")
ADA = Actor(id="583231", login="octocat")
QUESTIONS_LABEL = "curie-factory:questions"

# test_factory_scope.py pins these classifications against the same catalog.
IMPLEMENTATION = _bytes(modify("apps/api/src/a.py"))  # implementation, Guided
CONTRACT = _bytes(modify("apps/api/src/curie_api/approval_principal.py"))  # Autonomous
WIDER = _bytes(modify("apps/api/src/curie_api/approval_principal.py"), modify("apps/api/src/b.py"))
NEW_SERVICE = _bytes(add("newsvc/main.py"))  # architecture, unknown


def _body(
    patch: bytes,
    *,
    category: str = "implementation",
    level: Any = 2,
    evidence: list[str] | None = None,
) -> dict[str, Any]:
    return {
        "patch": patch.decode(),
        "category": category,
        "evidence": evidence or ["the fix stays inside one module"],
        "required_level": level,
    }


@dataclass
class _Gov:
    job: tr._Run
    factory: uuid.UUID
    item: fd.GovernedItem
    governed: fd.InMemoryGovernedWorkItems
    files: DictFiles
    opener: Opener


def _repository(work_item_id: uuid.UUID) -> tuple[uuid.UUID, RepositoryRef, TrackerIssueRef, int]:
    (row,) = _rows(
        "SELECT agent_id, code_host_kind, code_host_host, repository_project_id, "
        "repository_path, tracker_kind, tracker_host, tracker_scope_id, tracker_issue_id, "
        "code_host_installation_id FROM curie.work_items WHERE id = :id",
        {"id": work_item_id},
    )
    repository = RepositoryRef(
        kind=row["code_host_kind"],
        host=row["code_host_host"],
        project_id=row["repository_project_id"],
        path=row["repository_path"],
    )
    issue = TrackerIssueRef(
        row["tracker_kind"], row["tracker_host"], row["tracker_scope_id"], row["tracker_issue_id"]
    )
    return row["agent_id"], repository, issue, row["code_host_installation_id"]


def _enroll(
    client: Any, factory: uuid.UUID, workflow: BoundWorkflow
) -> tuple[uuid.UUID, uuid.UUID]:
    # The fixture's forges config names the GitHub stand-in but binds no
    # repository (webhook intake needs none); enrollment refuses an unbound
    # repository, so enroll against the same config plus the binding of the
    # work item's own repository.
    repository = workflow.repository
    forges = ForgesConfig.model_validate(
        forges_document(
            api_url=f"http://{repository.host}",
            bindings=[
                github_repository_binding(repo=repository.path, repo_id=repository.project_id)
            ],
        )
    )

    async def go() -> tuple[uuid.UUID, uuid.UUID]:
        async with client.app.state.sessionmaker.begin() as session:
            await enroll_workflow_in(session, factory, workflow, ADMIN, forges)
            team = await coworker_team_store.read_team_for_agent_in(session, factory)
            assert team is not None and team.seeded_ci_work_type_id is not None
            return team.id, team.seeded_ci_work_type_id

    result: tuple[uuid.UUID, uuid.UUID] = client.portal.call(go)
    return result


def _govern(
    client: Any, monkeypatch: pytest.MonkeyPatch, work_item_id: uuid.UUID
) -> tuple[uuid.UUID, fd.GovernedItem, fd.InMemoryGovernedWorkItems, DictFiles, Opener]:
    factory, repository, issue, installation = _repository(work_item_id)
    workflow = BoundWorkflow(repository=repository, workflow_id=WORKFLOW_ID)
    team_id, ci_work_type_id = _enroll(client, factory, workflow)

    async def stamp() -> None:
        async with client.app.state.sessionmaker.begin() as session:
            await session.execute(
                update(WorkItem)
                .where(WorkItem.id == work_item_id)
                .values(
                    team_id=team_id,
                    work_type_id=ci_work_type_id,
                    work_type_source="admitted",
                    autonomy_level_at_intake=int(PILOT_CI_OVERRIDE),
                )
            )

    client.portal.call(stamp)
    item = fd.GovernedItem(
        work_item_id=work_item_id,
        factory=factory,
        workflow=workflow,
        base_sha=BASE_SHA,
        issue=issue,
        repository=repository,
        installation_id=installation,
    )
    governed = fd.InMemoryGovernedWorkItems(item)
    monkeypatch.setattr(fd, "governed_work_items", lambda _settings: governed)
    files = DictFiles(CATALOG)
    opener = Opener(files)
    monkeypatch.setattr(
        work_item_issue, "scope_base_files", lambda _settings, _client, _item: opener
    )
    return factory, item, governed, files, opener


def _governed(
    admitted: Any, monkeypatch: pytest.MonkeyPatch, number: int, *, begin: bool = True
) -> _Gov:
    _client, _github, sink = admitted
    sink.issue_labels[number] = {LABEL}
    job = tr._admit_run(admitted, monkeypatch, number)
    if begin:
        tr._begin(job)
    factory, item, governed, files, opener = _govern(job.client, monkeypatch, job.work_item_id)
    return _Gov(job, factory, item, governed, files, opener)


def _scope(job: tr._Run, body: dict[str, Any] | bytes, capability: str | None = None) -> Any:
    headers = {"X-Curie-Issue-Read": capability or job.capability}
    if isinstance(body, bytes):
        return job.client.post(
            SCOPE_URL, headers={**headers, "Content-Type": "application/json"}, content=body
        )
    return job.client.post(SCOPE_URL, headers=headers, json=body)


def _code(response: Any) -> str:
    return str(response.json()["detail"]["code"])


def _decisions(work_item_id: uuid.UUID) -> list[dict[str, Any]]:
    return _rows(
        "SELECT * FROM curie.factory_work_item_decisions WHERE work_item_id = :id "
        "ORDER BY created_at",
        {"id": work_item_id},
    )


def _pending(gov: _Gov, patch: bytes = CONTRACT, job: tr._Run | None = None) -> dict[str, Any]:
    response = _scope(job or gov.job, _body(patch))
    assert response.status_code == 200, response.text
    answer = response.json()
    assert answer["outcome"] == "decision_pending", answer
    return dict(answer["decision"])


def _allow_once(gov: _Gov, decision: dict[str, Any], *, source: str = "9001") -> fd.ApplyOutcome:
    (row,) = [r for r in _decisions(gov.job.work_item_id) if r["state"] == "outstanding"]
    required = row["required_level"]

    async def go() -> fd.ApplyOutcome:
        return await fd.apply_decision(
            gov.job.client.app.state.sessionmaker,
            Decision(
                work_item_id=gov.job.work_item_id,
                question_id=row["id"],
                question_version=row["question_version"],
                choice="once",
                displayed_level="unknown" if required is None else AutonomyLevel(required),
                actor=ADA,
                receipt=DecisionReceipt(surface="github", source_id=source),
            ),
            governed=gov.governed,
        )

    applied = gov.job.client.portal.call(go)
    assert applied.view is not None
    assert applied.view.reference.startswith(decision["reference"][:10])
    return applied


# The completion contract flag ----------------------------------------------------------


def test_the_completion_contract_offers_scope_check_only_to_a_governed_request(
    admitted: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    job = tr._admit_run(admitted, monkeypatch, 7301)
    tr._begin(job)
    plain = job.client.post(CONTRACT_URL, headers={"X-Curie-Issue-Read": job.capability})
    assert plain.status_code == 200, plain.text
    assert plain.json()["completion_contract"] == "implementation"
    assert plain.json()["scope_check"] is False

    _govern(job.client, monkeypatch, job.work_item_id)
    governed = job.client.post(CONTRACT_URL, headers={"X-Curie-Issue-Read": job.capability})
    assert governed.status_code == 200, governed.text
    assert governed.json()["scope_check"] is True


# The policy stop ---------------------------------------------------------------------


def test_not_governed_is_409_and_nothing_else_is_read(
    admitted: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    gov = _governed(admitted, monkeypatch, 7302)
    gov.governed.items.clear()
    resolved: list[Any] = []
    real_resolve = coworker_policy.resolve_work_type_policy_in

    async def spy(*args: Any, **kwargs: Any) -> Any:
        resolved.append(kwargs["agent_id"])
        return await real_resolve(*args, **kwargs)

    monkeypatch.setattr(coworker_policy, "resolve_work_type_policy_in", spy)
    refused = _scope(gov.job, _body(CONTRACT))
    assert (refused.status_code, _code(refused)) == (409, "not_governed")
    assert gov.opener.opened == [] and gov.files.reads == []
    assert resolved == []
    assert _decisions(gov.job.work_item_id) == []

    # Liveness: the same call on a governed work item reads the base and the policy.
    gov.governed.add(gov.item)
    assert _scope(gov.job, _body(CONTRACT)).status_code == 200
    assert gov.opener.opened == [(gov.item.repository, BASE_SHA)]
    assert set(resolved) == {gov.factory}


def test_a_scope_the_policy_admits_proceeds_with_no_row(
    admitted: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    gov = _governed(admitted, monkeypatch, 7303)
    response = _scope(gov.job, _body(IMPLEMENTATION))
    assert response.status_code == 200, response.text
    assert response.json() == {
        "outcome": "proceed",
        "reason": "policy",
        "effective": {"level": 3, "source": "override", "version": 2},
    }
    assert gov.opener.opened == [(gov.item.repository, BASE_SHA)]
    assert _decisions(gov.job.work_item_id) == []


def test_a_scope_above_the_level_records_exactly_one_decision(
    admitted: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    gov = _governed(admitted, monkeypatch, 7304)
    decision = _pending(gov)
    (row,) = _decisions(gov.job.work_item_id)
    assert decision == {
        "reference": fd.reference_for(row["id"], 1),
        "required_level": 4,
        "effective_level": 3,
        "effective_source": "override",
        "offered": ["once", "always"],
    }
    assert row["asking_request_id"] == gov.job.request_id
    assert row["agent_id"] == gov.factory
    assert (row["state"], row["question_version"]) == ("outstanding", 1)
    assert (row["category"], row["required_level"], row["offered_always"]) == (
        "shared_contract",
        4,
        True,
    )
    assert (row["effective_level"], row["effective_source"], row["offered_policy_version"]) == (
        3,
        "override",
        2,
    )
    assert (row["base_sha"], row["workflow_id"], row["repo_project_id"]) == (
        BASE_SHA,
        WORKFLOW_ID,
        str(REPO_ID),
    )
    assert row["approved_paths"] == ["apps/api/src/curie_api/approval_principal.py"]
    assert row["paths_known"] is True
    assert row["patch_sha256"] == fd.patch_sha256(CONTRACT)
    assert any("shared_contract" in line for line in row["evidence"])


def test_an_unknown_scope_records_a_decision_that_offers_only_once(
    admitted: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    gov = _governed(admitted, monkeypatch, 7305)
    decision = _pending(gov, NEW_SERVICE)
    assert (decision["required_level"], decision["offered"]) == ("unknown", ["once"])
    (row,) = _decisions(gov.job.work_item_id)
    assert (row["required_level"], row["offered_always"], row["category"]) == (
        None,
        False,
        "architecture",
    )


def test_the_model_classification_can_only_raise_the_result(
    admitted: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    gov = _governed(admitted, monkeypatch, 7306)
    raised = _scope(gov.job, _body(IMPLEMENTATION, category="shared_contract", level=4))
    assert raised.status_code == 200, raised.text
    assert raised.json()["outcome"] == "decision_pending"
    (row,) = _decisions(gov.job.work_item_id)
    assert (row["category"], row["required_level"]) == ("shared_contract", 4)


def test_a_model_claiming_a_lower_level_cannot_lower_it(
    admitted: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    gov = _governed(admitted, monkeypatch, 7307)
    lowered = _scope(gov.job, _body(CONTRACT, category="implementation", level=0))
    assert lowered.status_code == 200, lowered.text
    assert lowered.json()["outcome"] == "decision_pending"
    assert lowered.json()["decision"]["required_level"] == 4


def test_a_repeat_call_returns_the_same_decision(
    admitted: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    gov = _governed(admitted, monkeypatch, 7308)
    first = _pending(gov)
    again = _pending(gov)
    assert again == first
    assert len(_decisions(gov.job.work_item_id)) == 1


def test_allow_once_covers_its_scope_and_another_path_asks_again(
    admitted: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    gov = _governed(admitted, monkeypatch, 7309)
    decision = _pending(gov)
    tr._finish(gov.job, "failed", "no_pull_request")
    applied = _allow_once(gov, decision)
    assert applied.view is not None
    continuation = fd.continuation_request_id(applied.view.id)
    assert [r["id"] for r in _requests(gov.job.work_item_id)] == [
        gov.job.request_id,
        continuation,
    ]

    successor = _take_over(gov.job, continuation)
    covered = _scope(successor, _body(CONTRACT))
    assert covered.status_code == 200, covered.text
    assert covered.json()["outcome"] == "proceed"
    assert covered.json()["reason"] == "allowed_once"
    assert len(_decisions(gov.job.work_item_id)) == 1

    wider = _scope(successor, _body(WIDER))
    assert wider.status_code == 200, wider.text
    assert wider.json()["outcome"] == "decision_pending"
    rows = _decisions(gov.job.work_item_id)
    assert [(r["state"], r["asking_request_id"]) for r in rows] == [
        ("allowed_once", gov.job.request_id),
        ("outstanding", continuation),
    ]


# Refusals and their liveness -----------------------------------------------------------


def test_refused_a_request_that_is_not_running_then_admitted_once_started(
    admitted: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    gov = _governed(admitted, monkeypatch, 7310, begin=False)
    refused = _scope(gov.job, _body(CONTRACT))
    assert (refused.status_code, _code(refused)) == (409, "request_not_running")
    assert gov.files.reads == []
    assert _decisions(gov.job.work_item_id) == []

    tr._begin(gov.job)
    assert _scope(gov.job, _body(CONTRACT)).status_code == 200
    assert len(_decisions(gov.job.work_item_id)) == 1


def _cancel(job: tr._Run) -> None:
    (row,) = _rows("SELECT version FROM curie.work_items WHERE id = :id", {"id": job.work_item_id})

    async def go() -> Any:
        async with job.client.app.state.sessionmaker() as session:
            result = await lifecycle.request_cancellation(
                session,
                work_item_id=job.work_item_id,
                expected_work_item_version=row["version"],
            )
            await session.commit()
            return result

    assert isinstance(job.client.portal.call(go), lifecycle.WorkItemOutcome)


def test_refused_a_cancelled_work_item(admitted: Any, monkeypatch: pytest.MonkeyPatch) -> None:
    gov = _governed(admitted, monkeypatch, 7311)
    _cancel(gov.job)
    refused = _scope(gov.job, _body(CONTRACT))
    assert (refused.status_code, _code(refused)) == (409, "work_item_cancelled")
    assert gov.files.reads == []
    assert _decisions(gov.job.work_item_id) == []


def test_a_cancellation_during_the_classification_writes_nothing(
    admitted: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    gov = _governed(admitted, monkeypatch, 7312)
    cancelled = False

    class CancelOnRead(DictFiles):
        async def read(self, path: str) -> str | None:
            nonlocal cancelled
            if not cancelled:
                cancelled = True
                # The read runs on the app's event loop; the helper runs its own.
                await asyncio.to_thread(
                    tr._exec,
                    "UPDATE curie.work_items SET cancelled_at = clock_timestamp() WHERE id = :id",
                    {"id": gov.job.work_item_id},
                )
            return await super().read(path)

    opener = Opener(CancelOnRead(CATALOG))
    monkeypatch.setattr(work_item_issue, "scope_base_files", lambda _s, _c, _i: opener)
    refused = _scope(gov.job, _body(CONTRACT))
    assert (refused.status_code, _code(refused)) == (409, "work_item_cancelled")
    assert _decisions(gov.job.work_item_id) == []


@pytest.mark.parametrize(
    "body",
    [
        pytest.param({**_body(CONTRACT), "category": "Two Words"}, id="category"),
        pytest.param({**_body(CONTRACT), "required_level": 5}, id="level-range"),
        pytest.param({**_body(CONTRACT), "required_level": True}, id="level-bool"),
        pytest.param({**_body(CONTRACT), "required_level": "high"}, id="level-word"),
        pytest.param({**_body(CONTRACT), "evidence": []}, id="no-evidence"),
        pytest.param({**_body(CONTRACT), "evidence": ["   "]}, id="blank-evidence"),
        pytest.param({**_body(CONTRACT), "evidence": ["e" * 501]}, id="long-evidence"),
        pytest.param({**_body(CONTRACT), "patch": ""}, id="empty-patch"),
        pytest.param({**_body(CONTRACT), "patch": "x" * (1024 * 1024 + 1)}, id="large-patch"),
        pytest.param({**_body(CONTRACT), "extra": 1}, id="extra-key"),
        pytest.param({"patch": CONTRACT.decode()}, id="missing-keys"),
        pytest.param(b"not json", id="not-json"),
        pytest.param(b"[]", id="not-an-object"),
    ],
)
def test_refused_a_body_outside_the_bounds_echoing_nothing(
    admitted: Any, monkeypatch: pytest.MonkeyPatch, body: Any
) -> None:
    gov = _governed(admitted, monkeypatch, 7313)
    refused = _scope(gov.job, json.dumps(body).encode() if isinstance(body, dict) else body)
    assert (refused.status_code, _code(refused)) == (409, "invalid_scope")
    assert "approval_principal" not in refused.text
    assert gov.files.reads == []
    assert _decisions(gov.job.work_item_id) == []


def test_a_body_at_the_bounds_is_accepted(admitted: Any, monkeypatch: pytest.MonkeyPatch) -> None:
    gov = _governed(admitted, monkeypatch, 7314)
    filler = "+" + "x" * 79 + "\n"
    lines = (1024 * 1024 - len(CONTRACT) - 200) // len(filler)
    patch = CONTRACT.decode() + "".join(
        [
            "diff --git a/apps/api/src/c.py b/apps/api/src/c.py\n",
            "new file mode 100644\n",
            "--- /dev/null\n",
            "+++ b/apps/api/src/c.py\n",
            f"@@ -0,0 +1,{lines} @@\n",
            filler * lines,
        ]
    )
    assert len(patch.encode()) <= 1024 * 1024
    response = _scope(
        gov.job,
        {
            "patch": patch,
            "category": "a" * 64,
            "evidence": ["e" * 500] * 20,
            "required_level": "unknown",
        },
    )
    assert response.status_code == 200, response.text
    assert response.json()["outcome"] == "decision_pending"


def test_refused_a_capability_that_is_not_one(
    admitted: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    gov = _governed(admitted, monkeypatch, 7315)
    refused = _scope(gov.job, _body(CONTRACT), capability="wir.not-a-capability")
    assert refused.status_code == 401
    assert gov.files.reads == []
    assert _decisions(gov.job.work_item_id) == []


def test_a_classifier_failure_is_503_and_writes_nothing_then_a_retry_asks(
    admitted: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    gov = _governed(admitted, monkeypatch, 7316)

    class Down(DictFiles):
        async def read(self, path: str) -> str | None:
            raise Unavailable("base_files")

    monkeypatch.setattr(work_item_issue, "scope_base_files", lambda _s, _c, _i: Opener(Down({})))
    down = _scope(gov.job, _body(CONTRACT))
    assert (down.status_code, _code(down)) == (503, "scope_unavailable")
    assert _decisions(gov.job.work_item_id) == []

    monkeypatch.setattr(work_item_issue, "scope_base_files", lambda _s, _c, _i: gov.opener)
    assert _pending(gov)["required_level"] == 4
    assert len(_decisions(gov.job.work_item_id)) == 1


def test_a_policy_store_failure_is_503_and_writes_nothing_then_a_retry_asks(
    admitted: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    gov = _governed(admitted, monkeypatch, 7317)

    async def down(*_args: Any, **_kwargs: Any) -> Any:
        raise OperationalError("SELECT 1", {}, ConnectionError("database restarting"))

    with monkeypatch.context() as patched:
        patched.setattr(coworker_policy, "resolve_work_type_policy_in", down)
        refused = _scope(gov.job, _body(CONTRACT))
    assert (refused.status_code, _code(refused)) == (503, "policy_unavailable")
    assert _decisions(gov.job.work_item_id) == []

    assert _pending(gov)["required_level"] == 4
    assert len(_decisions(gov.job.work_item_id)) == 1


def test_an_unenrolled_workflow_is_refused(admitted: Any, monkeypatch: pytest.MonkeyPatch) -> None:
    gov = _governed(admitted, monkeypatch, 7318)
    tr._exec(
        "UPDATE curie.work_items "
        "SET team_id = NULL, work_type_id = NULL, "
        "work_type_source = NULL, autonomy_level_at_intake = NULL "
        "WHERE id = :id",
        {"id": gov.job.work_item_id},
    )
    other = BoundWorkflow(repository=gov.item.repository, workflow_id=WORKFLOW_ID + 1)
    gov.governed.add(dataclasses.replace(gov.item, workflow=other))
    refused = _scope(gov.job, _body(CONTRACT))
    assert (refused.status_code, _code(refused)) == (409, "workflow_not_enrolled")
    assert _decisions(gov.job.work_item_id) == []


# The ending (R2, R10) -------------------------------------------------------------------


def test_the_asking_request_ends_questions_asked_with_the_decision_status_line(
    admitted: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    _client, _github, sink = admitted
    gov = _governed(admitted, monkeypatch, 7320)
    assert _view(gov.job)["questions_posted"] is False
    decision = _pending(gov)
    reference = decision["reference"]
    # The worker reads this to never re-prompt the halted turn.
    assert _view(gov.job)["questions_posted"] is True
    _reconcile()
    pending_body = _status_body(sink, gov.job.request_id)
    assert pending_body.splitlines()[0] == "Curie · needs an answer"
    assert f"Decision {reference} needed" in pending_body.split("<details>", 1)[0]

    tr._finish(gov.job, "failed", "no_pull_request")
    assert _request(gov.job.request_id) == {
        "status": "completed",
        "terminal_cause": "questions_asked",
    }
    # A completed request admits no retry successor.
    assert [r["id"] for r in _requests(gov.job.work_item_id)] == [gov.job.request_id]
    _reconcile()
    body = _status_body(sink, gov.job.request_id)
    assert body.splitlines()[0] == "Curie · needs an answer"
    assert f"Decision {reference} needed" in body.split("<details>", 1)[0]
    assert f"Decision {reference} needed before this run continues." in body
    assert f"`allow once {reference} level 4` or `always allow {reference} level 4`" in body
    assert "answer in a plain comment" not in body
    assert "shared_contract" not in body and "approval_principal" not in body
    assert "Status: WAITING ON ANSWERS" in body
    assert _state_labels(sink, 7320) == {QUESTIONS_LABEL}

    # A plain answer never resumes it: no round row answers for a decision.
    outcome = _plain_answer(gov.job, "88001")
    assert outcome.outcome == factory_questions.NOT_OUTSTANDING
    assert [r["id"] for r in _requests(gov.job.work_item_id)] == [gov.job.request_id]

    # Resolving the decision removes the reply instruction on the next pass.
    _allow_once(gov, decision)
    _reconcile()
    body = _status_body(sink, gov.job.request_id)
    assert f"Decision {reference} answered: allowed once." in body
    assert "allow once D-" not in body
    assert "Status: WAITING ON ANSWERS" not in body


def test_an_unknown_decision_status_line_offers_only_allow_once(
    admitted: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    _client, _github, sink = admitted
    gov = _governed(admitted, monkeypatch, 7321)
    reference = _pending(gov, NEW_SERVICE)["reference"]
    tr._finish(gov.job, "failed", "no_pull_request")
    _reconcile()
    body = _status_body(sink, gov.job.request_id)
    assert f"`allow once {reference} level unknown`" in body
    assert "always allow" not in body


def _plain_answer(job: tr._Run, comment_id: str) -> factory_questions.AnswerOutcome:
    from datetime import UTC, datetime

    async def go() -> factory_questions.AnswerOutcome:
        async with job.client.app.state.sessionmaker() as session:
            return await factory_questions.admit_answer(
                session,
                factory_questions.AnswerFacts(
                    work_item_id=job.work_item_id,
                    issue=job.issue,
                    comment_id=comment_id,
                    created_at=datetime.now(UTC),
                    requester="github:7101:writer-user",
                ),
            )

    result: factory_questions.AnswerOutcome = job.client.portal.call(go)
    return result


def test_an_answer_started_request_that_asks_a_decision_never_reopens_its_round(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """R10: question round, plain answer, the answer's run asks a decision and
    ends; a plain comment then starts nothing and the decision stays waiting."""

    asker = _outstanding(world, 7330)
    first = world.github.add_comment(7330, ANSWER, user=WRITER)
    admitted_answer = _deliver(world, "webhook", first, 7330)
    assert admitted_answer is not None and admitted_answer["status"] == "factory_admitted"
    (answer_id,) = [r["id"] for r in _requests(asker.work_item_id) if r["id"] != asker.request_id]
    row = _round_row(asker.work_item_id)
    assert row is not None and (row["state"], row["pending_request_id"]) == ("answered", answer_id)

    answering = _take_over(asker, answer_id)
    _govern(world.client, monkeypatch, asker.work_item_id)
    response = _scope(answering, _body(CONTRACT))
    assert response.status_code == 200, response.text
    assert response.json()["outcome"] == "decision_pending"

    # While the decision waits, a plain comment is not an answer.
    early = world.github.add_comment(7330, "Any update?", user=WRITER)
    _deliver(world, "webhook", early, 7330)
    assert [r["id"] for r in _requests(asker.work_item_id)] == [asker.request_id, answer_id]
    assert _receipts(asker)[str(early["id"])] == ("not_outstanding", None)

    tr._finish(answering, "failed", "no_pull_request")
    assert _request(answer_id) == {"status": "completed", "terminal_cause": "questions_asked"}
    row = _round_row(asker.work_item_id)
    assert row is not None and row["state"] == "cleared", row

    late = world.github.add_comment(7330, ANSWER, user=WRITER)
    _deliver(world, "webhook", late, 7330)
    assert [r["id"] for r in _requests(asker.work_item_id)] == [asker.request_id, answer_id]
    # With the round cleared the comment is no answer at all; if a receipt was
    # written it admitted nothing.
    assert _receipts(asker).get(str(late["id"]), ("absent", None))[1] is None
    (decision,) = _decisions(asker.work_item_id)
    assert (decision["state"], decision["asking_request_id"]) == ("outstanding", answer_id)


def test_a_round_answer_still_admits_when_no_decision_waits(world: World) -> None:
    """Liveness of the R10 fence: the ordinary answer path is unchanged."""

    asker = _outstanding(world, 7331)
    comment = world.github.add_comment(7331, ANSWER, user=WRITER)
    result = _deliver(world, "webhook", comment, 7331)
    assert result is not None and result["status"] == "factory_admitted"
    assert len(_requests(asker.work_item_id)) == 2


def test_an_answer_started_request_with_a_decision_never_settles_no_change(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """ADR 0299 decision asks win over the answer-settled no-change ending."""

    asker = _outstanding(world, 7332)
    first = world.github.add_comment(7332, ANSWER, user=WRITER)
    admitted_answer = _deliver(world, "webhook", first, 7332)
    assert admitted_answer is not None and admitted_answer["status"] == "factory_admitted"
    (answer_id,) = [r["id"] for r in _requests(asker.work_item_id) if r["id"] != asker.request_id]

    answering = _take_over(asker, answer_id)
    _govern(world.client, monkeypatch, asker.work_item_id)
    response = _scope(answering, _body(CONTRACT))
    assert response.status_code == 200, response.text
    assert response.json()["outcome"] == "decision_pending"

    finished = _finish_unpublished(
        world.client,
        answer_id,
        cause="no_pull_request",
        detail="No changes needed: the ticket was already settled.",
    )
    assert finished.status_code == 200, finished.text
    assert _request(answer_id) == {"status": "completed", "terminal_cause": "questions_asked"}
    (decision,) = _decisions(asker.work_item_id)
    assert (decision["state"], decision["asking_request_id"]) == ("outstanding", answer_id)


# No extra work while a decision waits (R11) ---------------------------------------------


def _owner_lost_cancellation(job: tr._Run) -> None:
    from curie_api.config import get_settings as settings

    ttl = settings().work_item_runtime_ttl_seconds
    tr._exec(
        "UPDATE curie.execution_requests SET runtime_heartbeat_expires_at = "
        "clock_timestamp() - make_interval(secs => :lapse) WHERE id = :id",
        {"lapse": ttl + 5, "id": job.request_id},
    )
    work_item_version, request_version = _versions(job, job.request_id)

    async def cancel() -> Any:
        async with job.client.app.state.sessionmaker() as session:
            result = await lifecycle.request_owner_lost_cancellation(
                session,
                work_item_id=job.work_item_id,
                request_id=job.request_id,
                expected_work_item_version=work_item_version,
                expected_request_version=request_version,
            )
            await session.commit()
            return result

    assert isinstance(job.client.portal.call(cancel), lifecycle.WorkItemOutcome)


def _teardown(job: tr._Run) -> None:
    work_item_version, request_version = _versions(job, job.request_id)

    async def terminate() -> Any:
        async with job.client.app.state.sessionmaker() as session:
            result = await lifecycle.record_runtime_termination(
                session,
                work_item_id=job.work_item_id,
                request_id=job.request_id,
                termination_observation="sandbox gone after the owner stopped heartbeating",
                expected_work_item_version=work_item_version,
                expected_request_version=request_version,
            )
            await session.commit()
            return result

    assert isinstance(job.client.portal.call(terminate), lifecycle.WorkItemOutcome)


@pytest.mark.parametrize("answered", ["before_teardown", "after_teardown"])
def test_owner_loss_after_the_decision_admits_no_successor_and_one_continuation(
    admitted: Any, monkeypatch: pytest.MonkeyPatch, answered: str
) -> None:
    gov = _governed(admitted, monkeypatch, 7340 if answered == "before_teardown" else 7341)
    decision = _pending(gov)
    _owner_lost_cancellation(gov.job)
    if answered == "before_teardown":
        applied = _allow_once(gov, decision)
        _teardown(gov.job)
    else:
        _teardown(gov.job)
        assert [r["id"] for r in _requests(gov.job.work_item_id)] == [gov.job.request_id]
        applied = _allow_once(gov, decision)
    _reconcile()

    assert _request(gov.job.request_id) == {"status": "failed", "terminal_cause": "owner_lost"}
    assert applied.view is not None
    continuation = fd.continuation_request_id(applied.view.id)
    assert [r["id"] for r in _requests(gov.job.work_item_id)] == [
        gov.job.request_id,
        continuation,
    ]
    assert (
        _rows(
            "SELECT id FROM curie.execution_requests WHERE retry_of_request_id = :id",
            {"id": gov.job.request_id},
        )
        == []
    )


def test_owner_loss_without_a_decision_still_admits_its_successor(
    admitted: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Liveness of the R11 fence: a governed request that only proceeded keeps
    its owner loss successor."""

    gov = _governed(admitted, monkeypatch, 7342)
    assert _scope(gov.job, _body(IMPLEMENTATION)).json()["outcome"] == "proceed"
    _lose_owner(gov.job)
    successor = _requests(gov.job.work_item_id)[-1]
    assert successor["id"] != gov.job.request_id
    assert successor["status"] == "waiting"


# The GitHub contents adapter, at its HTTP seam --------------------------------------------


def _contents() -> dict[str, Any]:
    """GitHub's repository contents answers, by path, in the documented shape
    (https://docs.github.com/en/rest/repos/contents#get-repository-content)."""

    return {"files": {}, "status": {}, "requests": []}


def _contents_client(state: dict[str, Any]) -> httpx.AsyncClient:
    def handle(request: httpx.Request) -> httpx.Response:
        state["requests"].append(request)
        prefix = f"/repositories/{REPO_ID}/contents/"
        assert request.url.path.startswith(prefix)
        path = request.url.path[len(prefix) :]
        status = state["status"].get(path)
        if status is not None:
            return httpx.Response(status, json={"message": "unavailable"})
        if path not in state["files"]:
            return httpx.Response(404, json={"message": "Not Found"})
        text = state["files"][path]
        encoded = base64.b64encode(text.encode()).decode()
        # GitHub wraps the base64 content at 60 characters.
        wrapped = "\n".join(encoded[i : i + 60] for i in range(0, len(encoded), 60))
        return httpx.Response(
            200,
            json={
                "type": "file",
                "encoding": "base64",
                "size": len(text.encode()),
                "name": path.rsplit("/", 1)[-1],
                "path": path,
                "content": wrapped + "\n",
                "sha": "9fb037999f264ba9a7fc6274d15fa3ae2ab98312",
            },
        )

    return httpx.AsyncClient(transport=httpx.MockTransport(handle))


def _reader(state: dict[str, Any], tokens: list[str]) -> Any:
    repository = RepositoryRef(kind="github", host="github.com", project_id=str(REPO_ID), path=REPO)

    async def token(target: RepositoryRef) -> str:
        assert target == repository
        tokens.append("minted")
        return "ghs_contents_fixture"

    client = _contents_client(state)
    open_at = github_base_files_at(
        client, api_url="https://api.github.com", installation_token=token
    )
    return open_at(repository, BASE_SHA), client


def test_the_contents_adapter_reads_at_the_base_commit_with_one_token() -> None:
    contents = _contents()
    contents["files"] = {"AGENTS.md": "# Agent instructions\n" * 50}
    tokens: list[str] = []
    files, client = _reader(contents, tokens)
    assert isinstance(files, GitHubBaseFiles)

    async def go() -> tuple[str | None, str | None]:
        try:
            return await files.read("AGENTS.md"), await files.read("docs/missing.md")
        finally:
            await client.aclose()

    found, missing = asyncio.run(go())
    assert found == "# Agent instructions\n" * 50
    assert missing is None
    assert tokens == ["minted"]
    first = contents["requests"][0]
    assert first.url.params["ref"] == BASE_SHA
    assert first.headers["Authorization"] == "Bearer ghs_contents_fixture"


@pytest.mark.parametrize("status", [401, 403, 429, 500, 502])
def test_the_contents_adapter_never_reads_a_failure_as_missing(status: int) -> None:
    contents = _contents()
    contents["status"] = {"AGENTS.md": status}
    files, client = _reader(contents, [])

    async def go() -> None:
        try:
            await files.read("AGENTS.md")
        finally:
            await client.aclose()

    with pytest.raises(Unavailable):
        asyncio.run(go())
