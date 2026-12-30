"""Scheduled publication exercised through the worker validator and the real API."""

from __future__ import annotations

import asyncio
import base64
import json
import re
import subprocess
import uuid
from dataclasses import replace
from datetime import UTC
from pathlib import Path
from types import SimpleNamespace
from typing import Any, Literal

import pytest
from curie_api import factory_decisions
from curie_api.config import get_settings
from curie_api.factory_autonomy import (
    AllowedOnce,
    AlwaysAllowed,
    BoundWorkflow,
    Decision,
    DecisionReceipt,
    DecisionSuperseded,
)
from curie_api.factory_autonomy_store import enroll_workflow_in
from curie_api.forges import hosts
from curie_api.forges.errors import Unavailable
from curie_api.forges.registry import forges_registry
from curie_api.forges.types import Actor, RepositoryRef
from curie_api.models import Publication, ThreadPublicationLineage, WorkItem
from curie_api.routers import work_item_issue
from curie_worker.publication_validation import validate_snapshot_against_base
from curie_worker.runner_client import RunnerWorkspaceSnapshot
from forge_fakes.github import forges_document, forges_env_json, github_repository_binding
from forge_fakes.github_comments import admitted as admitted
from forge_fakes.github_comments import ci_failing, ci_green
from forge_fakes.github_comments import comments as comments
from sqlalchemy import func, text
from test_factory_ci_wait import _ci_turns, _reconcile
from test_factory_decisions import WORKFLOW_ID
from test_factory_terminus import _finish_unpublished, _label, _request, _start_running
from test_publications import (
    FACTORY_REPO,
    FACTORY_REPO_ID,
    FACTORY_WORKER_HEADERS,
    _factory_rows,
    _post_factory_publication,
    _record_factory_verification,
    _set_publication_policy,
)
from test_publications import (
    _factory_publication_case as _factory_publication_case,
)

ACTOR = Actor(id="77", login="maintainer")


def _git(repo: Path, *args: str) -> bytes:
    return subprocess.check_output(["git", "-C", str(repo), *args])


@pytest.fixture
def candidate(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, admitted: Any) -> Any:
    client, _, _ = admitted
    original = get_settings()
    forges = forges_document(
        api_url=original.github_api_url, bindings=[github_repository_binding()]
    )
    monkeypatch.setenv("CURIE_FORGES", forges_env_json(forges, tmp_path))
    get_settings.cache_clear()
    monkeypatch.setattr(client.app.state, "forges", forges_registry(get_settings()))
    repo = tmp_path / "repository"
    repo.mkdir()
    _git(repo, "init", "--quiet")
    base_files = {
        "AGENTS.md": "## Directory map\n\n| Path | Role |\n| --- | --- |\n| `src` | Service |\n",
        "docs/interfaces.md": "| [Contract](interfaces/units/INTERFACE.md) |\n",
        "docs/interfaces/units/INTERFACE.md": (
            "Defined in `shared/units.js` and `shared/format.js`.\n"
        ),
        "docs/parity-seams.md": "The shared boundary is `shared/units.js`.\n",
        "src/conversion.js": "export const scale = 2;\n",
        "src/display.js": "export const offset = 3;\n",
        "shared/units.js": "export const unit = 4;\n",
        "shared/format.js": "export const format = 6;\n",
        "unknown.js": "export const value = 5;\n",
    }
    for name, value in base_files.items():
        path = repo / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(value, encoding="utf-8")
    _git(repo, "add", ".")
    _git(
        repo,
        "-c",
        "user.name=Fixture",
        "-c",
        "user.email=fixture@example.com",
        "commit",
        "-qm",
        "Seed publication scope fixture",
    )
    base_sha = _git(repo, "rev-parse", "HEAD").decode().strip()
    provider = SimpleNamespace(unavailable=False)

    def base_files_at(
        _settings: Any, _client: Any, _repository: Any, _installation: Any, **_kwargs: Any
    ) -> Any:
        def at(repository: RepositoryRef, commit: str) -> Any:
            assert repository.path == FACTORY_REPO and commit == base_sha

            async def read(path: str) -> str | None:
                if provider.unavailable:
                    raise Unavailable("base_files")
                return base_files.get(path)

            return SimpleNamespace(read=read)

        return at

    monkeypatch.setattr(hosts, "governed_base_files", base_files_at)
    monkeypatch.setattr(
        work_item_issue,
        "scope_base_files",
        lambda s, c, item: base_files_at(
            s,
            c,
            item.repository,
            item.installation_id,
        ),
    )

    def commit() -> str:
        _git(
            repo,
            "-c",
            "user.name=Fixture",
            "-c",
            "user.email=fixture@example.com",
            "commit",
            "-qm",
            "Publish fixture revision",
        )
        return _git(repo, "rev-parse", "HEAD").decode().strip()

    def build(paths: tuple[str, ...]) -> tuple[bytes, list[dict[str, Any]]]:
        _git(repo, "reset", "--hard", "HEAD")
        head = _git(repo, "rev-parse", "HEAD").decode().strip()
        archive = _git(repo, "archive", "--format=tar.gz", head)
        coordinator = SimpleNamespace(
            current=lambda _thread: SimpleNamespace(repo_full_name=FACTORY_REPO, base_sha=head),
            stream_current_base=lambda _thread: iter([archive]),
            preparer=SimpleNamespace(limits=SimpleNamespace(max_archive_bytes=len(archive))),
        )
        for path in paths:
            with (repo / path).open("a", encoding="utf-8") as file:
                file.write("// Repair the conversion.\n")
        _git(repo, "add", ".")
        patch = _git(repo, "diff", "--cached", "--binary", "--full-index")
        snapshot = RunnerWorkspaceSnapshot(
            repo_full_name=FACTORY_REPO,
            base_sha=head,
            patch=patch,
            changed_paths=paths,
            contains_workflow_files=False,
            publication_title="Repair a regression",
            publication_body="Restore the expected result.",
        )
        changes = validate_snapshot_against_base(
            coordinator,
            thread_key="fixture",
            snapshot=snapshot,
            protected_paths=(),
            allow_dependency_additions=False,
        )
        return patch, [{"path": change.path, "status": change.status} for change in changes]

    return SimpleNamespace(build=build, base_sha=base_sha, provider=provider, commit=commit)


def _scheduled(client: Any, request_id: uuid.UUID, base_sha: str) -> uuid.UUID:
    async def seed() -> uuid.UUID:
        async with client.app.state.sessionmaker.begin() as session:
            item = (
                await session.execute(
                    text(
                        "SELECT w.id, w.agent_id, w.tracker_issue_id, w.code_host_host, "
                        "c.id AS binding_id "
                        "FROM curie.work_items w "
                        "JOIN curie.execution_requests r ON r.work_item_id=w.id "
                        "JOIN curie.agent_channels c ON c.agent_id=w.agent_id AND c.kind='github' "
                        "AND c.address=w.repository_path WHERE r.id=:request"
                    ),
                    {"request": request_id},
                )
            ).one()
            repository = RepositoryRef(
                kind="github",
                host=item.code_host_host,
                project_id=str(FACTORY_REPO_ID),
                path=FACTORY_REPO,
            )
            await enroll_workflow_in(
                session,
                item.agent_id,
                BoundWorkflow(repository, WORKFLOW_ID),
                ACTOR,
                forges_registry(get_settings()).config,
            )
            await session.execute(
                text(
                    "INSERT INTO curie.factory_scheduled_items "
                    "(id, code_host_kind, code_host_host, repository_project_id, repository_path, "
                    "work_item_key, generation, agent_id, binding_id, request_id, policy_level, "
                    "policy_version, policy_source, wrapper_workflow_id, wrapper_run_id, "
                    "wrapper_attempt, cron, target_ref, child_workflow_id, child_run_id, "
                    "child_attempt, job, assertion, head_sha, failed_at, failed_head_sha, "
                    "issue_number, work_item_id) "
                    "VALUES (:id,'github',:host,:scope,:repo,:key,1,:agent,:binding,"
                    ":request,3,1,'override',:workflow,:run,1,'0 3 * * *','main',77,:run,1,"
                    "'test','scope fixture fails',:base,now(),:base,:issue,:item)"
                ),
                {
                    "id": uuid.uuid4(),
                    "scope": str(FACTORY_REPO_ID),
                    "host": item.code_host_host,
                    "repo": FACTORY_REPO,
                    "key": f"fixture:{item.id}",
                    "agent": item.agent_id,
                    "binding": item.binding_id,
                    "request": request_id,
                    "workflow": WORKFLOW_ID,
                    "run": int(item.tracker_issue_id),
                    "base": base_sha,
                    "issue": int(item.tracker_issue_id),
                    "item": item.id,
                },
            )
            return item.id

    return client.portal.call(seed)


def _payload(payload: dict[str, Any], candidate: Any, paths: tuple[str, ...]) -> dict[str, Any]:
    patch, validated = candidate.build(paths)
    return {
        **payload,
        "base_sha": candidate.base_sha,
        "changed_paths": list(paths),
        "patch_b64": base64.b64encode(patch).decode("ascii"),
        "validated_changes": validated,
    }


def _verify(client: Any, request_id: uuid.UUID) -> None:
    observed = _record_factory_verification(client, request_id, outcome="passed")
    assert observed.status_code == 201, observed.text


def _view(client: Any, item_id: uuid.UUID) -> factory_decisions.DecisionView | None:
    async def read() -> factory_decisions.DecisionView | None:
        async with client.app.state.sessionmaker() as session:
            return await factory_decisions.decision_view(session, item_id)

    return client.portal.call(read)


def _publications(item_id: uuid.UUID) -> list[dict[str, Any]]:
    return _factory_rows(
        "SELECT p.id, p.status FROM curie.publications p "
        "JOIN curie.execution_requests r ON r.id=p.execution_request_id WHERE r.work_item_id=:id",
        {"id": item_id},
    )


def _record_published_head(
    client: Any, item_id: uuid.UUID, publication_id: str, head_sha: str, pr_number: int
) -> str:
    async def persist() -> str:
        async with client.app.state.sessionmaker.begin() as session:
            item = await session.get(WorkItem, item_id)
            publication = await session.get(Publication, uuid.UUID(publication_id))
            assert item is not None and publication is not None
            lineage = await session.get(ThreadPublicationLineage, publication.lineage_id)
            assert lineage is not None
            now = await session.scalar(func.now())
            assert now is not None
            stored_at = now.astimezone(UTC).replace(tzinfo=None)
            lineage.head_sha = head_sha
            lineage.pr_number = pr_number
            lineage.pr_url = f"https://github.com/{FACTORY_REPO}/pull/{pr_number}"
            lineage.code_host_kind = item.code_host_kind
            lineage.code_host_host = item.code_host_host
            lineage.repository_project_id = item.repository_project_id
            lineage.code_host_installation_id = item.code_host_installation_id
            lineage.code_host_pr_id = f"fixture-pr-{pr_number}"
            lineage.base_ref = item.base_branch
            lineage.version += 1
            publication.status = "succeeded"
            publication.result_url = lineage.pr_url
            publication.patch_bytes = None
            publication.terminal_at = stored_at
            publication.outcome_history_ready_at = stored_at
            publication.version += 1
            item.publication_lineage_id = lineage.id
            item.version += 1
            return lineage.branch

    return client.portal.call(persist)


def _record(record_property: Any, case: str, candidate: Any, *runs: uuid.UUID) -> None:
    record_property("scenario", case)
    record_property("fixture_head_sha", candidate.base_sha)
    record_property("run_ids", json.dumps([str(run) for run in runs]))


def _model_scope(client: Any, request_id: uuid.UUID, patch: bytes) -> dict[str, Any]:
    minted = client.post(
        "/v1/internal/work-items/issue-read/context",
        headers=FACTORY_WORKER_HEADERS,
        json={"execution_request_id": str(request_id), "publication_recovery": False},
    )
    assert minted.status_code == 200, minted.text
    response = client.post(
        "/work-items/scope",
        headers={"X-Curie-Issue-Read": minted.json()["capability"]},
        json={
            "patch": patch.decode("utf-8"),
            "category": "implementation",
            "required_level": 2,
            "evidence": ["A local implementation change"],
        },
    )
    assert response.status_code == 200, response.text
    return response.json()


def _answer(
    client: Any, view: factory_decisions.DecisionView, choice: Literal["once", "always"]
) -> uuid.UUID:
    finished = _finish_unpublished(
        client, view.asking_request_id, cause="no_pull_request", detail="Waiting for a decision."
    )
    assert finished.status_code == 200, finished.text
    [asked] = _factory_rows(
        "SELECT terminal_cause FROM curie.execution_requests WHERE id=:id",
        {"id": view.asking_request_id},
    )
    assert asked["terminal_cause"] == "questions_asked"
    decision = Decision(
        work_item_id=view.work_item_id,
        question_id=view.id,
        question_version=view.question_version,
        choice=choice,
        displayed_level=view.required_level,
        actor=ACTOR,
        receipt=DecisionReceipt(surface="console", source_id="answer-a"),
    )
    duplicate = replace(decision, receipt=DecisionReceipt(surface="github", source_id="answer-b"))

    async def racing_answers() -> list[factory_decisions.ApplyOutcome]:
        governed = factory_decisions.governed_work_items(get_settings())

        async def apply(answer: Decision) -> factory_decisions.ApplyOutcome:
            return await factory_decisions.apply_decision(
                client.app.state.sessionmaker,
                answer,
                governed=governed,
            )

        return await asyncio.gather(apply(decision), apply(duplicate))

    answers = client.portal.call(racing_answers)
    won = AllowedOnce if choice == "once" else AlwaysAllowed
    assert sum(isinstance(answer.result, won) for answer in answers) == 1
    assert sum(isinstance(answer.result, DecisionSuperseded) for answer in answers) == 1
    continuation = factory_decisions.continuation_request_id(view.id)
    assert [
        row["id"]
        for row in _factory_rows(
            "SELECT id FROM curie.execution_requests WHERE work_item_id=:item ORDER BY sequence",
            {"item": view.work_item_id},
        )
    ] == [view.asking_request_id, continuation]
    return continuation


def _continue(
    client: Any, payload: dict[str, Any], request_id: uuid.UUID, item_id: uuid.UUID
) -> None:
    epoch = _start_running(client, request_id)
    _verify(client, request_id)
    resumed = {
        **payload,
        "work_item_request_id": str(request_id),
        "work_item_runtime_epoch": epoch,
        "dedupe_key": str(request_id),
    }
    first = _post_factory_publication(client, resumed)
    assert first.status_code == 201, first.text
    replay = _post_factory_publication(client, resumed)
    assert replay.status_code == 200, replay.text
    assert replay.json()["id"] == first.json()["id"]
    assert len(_publications(item_id)) == 1


def _fresh(admitted: Any, template: dict[str, Any]) -> tuple[uuid.UUID, dict[str, Any]]:
    client, github, _comments = admitted
    number = 20_000 + int(uuid.uuid4().hex[:6], 16)
    _label(client, github, number)
    request = _request(number)
    (item,) = _factory_rows(
        "SELECT conversation_id FROM curie.work_items WHERE id=:id",
        {"id": request["work_item_id"]},
    )
    return request["id"], {
        **template,
        "conversation_id": item["conversation_id"],
        "reply_conversation_id": f"issue-{number}",
        "reply_placeholder": f"issue-comment-{number}",
        "work_item_request_id": str(request["id"]),
        "work_item_runtime_epoch": _start_running(client, request["id"]),
        "dedupe_key": str(request["id"]),
    }


def _no_forge_publication(admitted: Any) -> None:
    _, _, recording = admitted
    assert not recording.branches
    assert not [
        path
        for method, path, _ in recording.requests
        if method in {"POST", "PATCH"} and ("/git/refs" in path or path.endswith("/pulls"))
    ]


def test_local_patch_publishes_at_trusted(
    _factory_publication_case: Any, candidate: Any, record_property: Any
) -> None:
    client, request_id, raw = _factory_publication_case
    item_id = _scheduled(client, request_id, candidate.base_sha)
    _verify(client, request_id)
    payload = _payload(raw, candidate, ("src/conversion.js", "src/display.js"))
    created = _post_factory_publication(client, payload)
    assert created.status_code == 201, created.text
    assert _view(client, item_id) is None
    assert len(_publications(item_id)) == 1
    [row] = _factory_rows(
        "SELECT publication_scope_verdict FROM curie.execution_requests WHERE id=:id",
        {"id": request_id},
    )
    verdict = row["publication_scope_verdict"]
    assert verdict is not None
    assert verdict["reason"] == "policy"
    assert verdict["category"] == "implementation"
    assert verdict["base_sha"] == candidate.base_sha
    assert verdict["patch_sha256"] == factory_decisions.patch_sha256(
        base64.b64decode(payload["patch_b64"])
    )
    _record(record_property, "local_multi_file", candidate, request_id)


@pytest.mark.parametrize(
    ("first_path", "fix_path", "allow_once", "expected_code"),
    [
        ("src/conversion.js", "src/display.js", False, None),
        ("shared/units.js", "shared/units.js", True, None),
        ("shared/units.js", "shared/format.js", True, "publication.scope_widened_after_decision"),
    ],
    ids=["local", "covered-by-allow-once", "widens-after-allow-once"],
)
def test_scheduled_ci_fix_publication_enforces_cumulative_scope(
    _factory_publication_case: Any,
    candidate: Any,
    admitted: Any,
    first_path: str,
    fix_path: str,
    allow_once: bool,
    expected_code: str | None,
) -> None:
    client, request_id, raw = _factory_publication_case
    _, _, sink = admitted
    item_id = _scheduled(client, request_id, candidate.base_sha)
    [item] = _factory_rows("SELECT agent_id FROM curie.work_items WHERE id=:id", {"id": item_id})
    _set_publication_policy(
        client,
        {"X-API-Key": get_settings().api_key},
        str(item["agent_id"]),
        {"publication_policy": "auto"},
    )
    payload = _payload(raw, candidate, (first_path,))
    _verify(client, request_id)
    if allow_once:
        stopped = _post_factory_publication(client, payload)
        assert stopped.status_code == 409, stopped.text
        assert stopped.json()["detail"]["code"] == "publication.scope_decision_required"
        offered = _view(client, item_id)
        assert offered is not None and offered.outstanding
        request_id = _answer(client, offered, "once")
        payload.update(
            work_item_request_id=str(request_id),
            work_item_runtime_epoch=_start_running(client, request_id),
            dedupe_key=str(request_id),
        )
        _verify(client, request_id)
    first = _post_factory_publication(client, payload)
    assert first.status_code == 201, first.text
    first_publication = first.json()
    head = candidate.commit()
    pr_number = 401
    branch = _record_published_head(client, item_id, first_publication["id"], head, pr_number)
    sink.ci_script = [ci_failing()]
    sink.branches["main"] = candidate.base_sha
    sink.ci_scripts[candidate.base_sha] = [ci_green()]
    sink.issue_overrides[pr_number] = {
        "head": {
            "ref": branch,
            "sha": head,
            "repo": {"id": FACTORY_REPO_ID, "full_name": FACTORY_REPO},
        },
    }
    _reconcile()
    event_id = f"work-item-{request_id}-ci-2"
    assert [turn["event_id"] for turn in _ci_turns(request_id)] == [event_id]

    fix = _payload(payload, candidate, (fix_path,))
    fix.update(base_sha=head, dedupe_key=event_id)

    def publish() -> Any:
        return client.post("/v1/internal/publications", json=fix, headers=FACTORY_WORKER_HEADERS)

    revision = publish()
    if expected_code is not None:
        assert revision.status_code == 409, revision.text
        assert revision.json()["detail"]["code"] == expected_code
        replay = publish()
        assert replay.status_code == 409, replay.text
        assert replay.json()["detail"]["code"] == expected_code
        _reconcile()
        runs = _factory_rows(
            "SELECT id, status, terminal_cause FROM curie.execution_requests "
            "WHERE work_item_id=:item ORDER BY sequence",
            {"item": item_id},
        )
        assert len(runs) == 2
        assert runs[-1] == {
            "id": request_id,
            "status": "failed",
            "terminal_cause": "scope_widened_after_decision",
        }
        assert [turn["event_id"] for turn in _ci_turns(request_id)] == [event_id]
        assert _publications(item_id) == [
            {"id": uuid.UUID(first_publication["id"]), "status": "succeeded"}
        ]
    else:
        assert revision.status_code == 201, revision.text
        second = revision.json()
        assert second["revision_number"] == 2
        assert second["lineage_id"] == first_publication["lineage_id"]
        assert second["base_sha"] == second["expected_prior_head"] == head
        replay = publish()
        assert replay.status_code == 200, replay.text
        assert replay.json()["id"] == second["id"]
        assert len(_publications(item_id)) == 2
        [row] = _factory_rows(
            "SELECT publication_scope_verdict FROM curie.execution_requests WHERE id=:id",
            {"id": request_id},
        )
        assert row["publication_scope_verdict"]["reason"] == (
            "allowed_once" if allow_once else "policy"
        )
    decisions = _factory_rows(
        "SELECT state FROM curie.factory_work_item_decisions WHERE work_item_id=:id",
        {"id": item_id},
    )
    assert decisions == ([{"state": "allowed_once"}] if allow_once else [])


def test_shared_scope_waits_then_once_and_always_take_effect(
    _factory_publication_case: Any, candidate: Any, admitted: Any, record_property: Any
) -> None:
    client, first, raw = _factory_publication_case
    item_id = _scheduled(client, first, candidate.base_sha)
    _verify(client, first)
    model_patch, _ = candidate.build(("src/conversion.js",))
    assert _model_scope(client, first, model_patch)["outcome"] == "proceed"
    payload = _payload(raw, candidate, ("shared/units.js",))
    refused = _post_factory_publication(client, payload)
    assert refused.status_code == 409, refused.text
    assert refused.json()["detail"]["code"] == "publication.scope_decision_required"
    view = _view(client, item_id)
    assert view is not None and view.outstanding and view.required_level == 4
    assert view.approved_paths == ("shared/units.js",)
    assert _publications(item_id) == []
    _no_forge_publication(admitted)
    continuation = _answer(client, view, "once")
    _continue(client, payload, continuation, item_id)

    second, again = _fresh(admitted, payload)
    second_item = _scheduled(client, second, candidate.base_sha)
    _verify(client, second)
    refused = _post_factory_publication(client, again)
    assert refused.status_code == 409, refused.text
    assert refused.json()["detail"]["code"] == "publication.scope_decision_required"
    view = _view(client, second_item)
    assert view is not None and view.outstanding and view.required_level == 4
    always = _answer(client, view, "always")
    _continue(client, again, always, second_item)

    third, now_allowed = _fresh(admitted, payload)
    third_item = _scheduled(client, third, candidate.base_sha)
    _verify(client, third)
    created = _post_factory_publication(client, now_allowed)
    assert created.status_code == 201, created.text
    assert _view(client, third_item) is None
    assert len(_publications(third_item)) == 1
    _record(
        record_property,
        "shared_once_and_always",
        candidate,
        first,
        continuation,
        second,
        always,
        third,
    )


def test_unknown_consumers_ask_before_publication(
    _factory_publication_case: Any, candidate: Any, admitted: Any, record_property: Any
) -> None:
    client, first, raw = _factory_publication_case
    item_id = _scheduled(client, first, candidate.base_sha)
    _verify(client, first)
    payload = _payload(raw, candidate, ("unknown.js",))
    refused = _post_factory_publication(client, payload)
    assert refused.status_code == 409, refused.text
    assert refused.json()["detail"]["code"] == "publication.scope_decision_required"
    view = _view(client, item_id)
    assert view is not None and view.outstanding and view.required_level == "unknown"
    assert view.offered == ("once",)
    assert any("outside every service" in entry for entry in view.evidence)
    assert _publications(item_id) == []
    _no_forge_publication(admitted)
    _record(record_property, "unknown_consumers", candidate, first)


def test_unknown_allow_once_publishes_the_machine_snapshot_once(
    _factory_publication_case: Any, candidate: Any, admitted: Any, record_property: Any
) -> None:
    client, first, raw = _factory_publication_case
    item_id = _scheduled(client, first, candidate.base_sha)
    _verify(client, first)
    payload = _payload(raw, candidate, ("unknown.js",))
    machine_patch = base64.b64decode(payload["patch_b64"])
    model_patch = re.sub(
        rb"(?m)^index ([a-f0-9]{7})[a-f0-9]+\.\.([a-f0-9]{7})[a-f0-9]+",
        rb"index \1..\2",
        machine_patch,
    )
    assert model_patch != machine_patch
    assert _model_scope(client, first, model_patch)["outcome"] == "decision_pending"
    view = _view(client, item_id)
    assert view is not None and view.required_level == "unknown"
    assert view.patch_sha256 == factory_decisions.patch_sha256(model_patch)
    assert _publications(item_id) == []
    _no_forge_publication(admitted)
    continuation = _answer(client, view, "once")
    _continue(client, payload, continuation, item_id)
    _record(record_property, "unknown_index_only_resume", candidate, first, continuation)


def test_unavailable_scope_refuses_without_publication(
    _factory_publication_case: Any, candidate: Any, record_property: Any
) -> None:
    client, request_id, raw = _factory_publication_case
    item_id = _scheduled(client, request_id, candidate.base_sha)
    _verify(client, request_id)
    payload = _payload(raw, candidate, ("src/conversion.js",))
    candidate.provider.unavailable = True
    refused = _post_factory_publication(client, payload)
    assert refused.status_code == 503, refused.text
    assert refused.json()["detail"]["code"] == "publication.scope_unavailable"
    assert _view(client, item_id) is None
    assert _publications(item_id) == []
    candidate.provider.unavailable = False
    resumed = _post_factory_publication(client, payload)
    assert resumed.status_code == 201, resumed.text
    assert len(_publications(item_id)) == 1
    _record(record_property, "classification_unavailable", candidate, request_id)


def test_publication_refuses_when_validated_paths_do_not_match_the_patch(
    _factory_publication_case: Any, candidate: Any
) -> None:
    client, request_id, raw = _factory_publication_case
    item_id = _scheduled(client, request_id, candidate.base_sha)
    _verify(client, request_id)
    payload = _payload(raw, candidate, ("shared/units.js",))
    payload.update(
        changed_paths=["src/conversion.js"],
        validated_changes=[{"path": "src/conversion.js", "status": "modified"}],
    )

    refused = _post_factory_publication(client, payload)

    assert refused.status_code == 409, refused.text
    assert refused.json()["detail"]["code"] == "publication.scope_verdict_required"
    assert _publications(item_id) == []
    assert _view(client, item_id) is None


@pytest.mark.parametrize("mismatch", ["missing", "patch", "base", "runtime"])
def test_publication_refuses_missing_or_stale_scope_verdict(
    _factory_publication_case: Any, candidate: Any, mismatch: str
) -> None:
    client, request_id, raw = _factory_publication_case
    item_id = _scheduled(client, request_id, candidate.base_sha)
    _verify(client, request_id)
    payload = _payload(raw, candidate, ("src/conversion.js",))
    payload.pop("validated_changes")
    if mismatch != "missing":
        (policy,) = _factory_rows(
            "SELECT t.id AS team_id, t.policy_version AS version, wt.id AS work_type_id "
            "FROM curie.coworker_teams t "
            "JOIN curie.coworker_team_members m ON m.team_id = t.id "
            "JOIN curie.coworker_work_types wt ON wt.team_id = t.id "
            "JOIN curie.coworker_work_type_triggers tr ON tr.work_type_id = wt.id "
            "JOIN curie.work_items w ON w.agent_id = m.agent_id "
            "WHERE w.id = :item AND tr.trigger_kind = 'ci_workflow' AND tr.enabled",
            {"item": item_id},
        )
        receipt = {
            "base_sha": "a" * 40 if mismatch == "base" else candidate.base_sha,
            "patch_sha256": "a" * 64
            if mismatch == "patch"
            else factory_decisions.patch_sha256(base64.b64decode(payload["patch_b64"])),
            "runtime_epoch": payload["work_item_runtime_epoch"] + (mismatch == "runtime"),
            "reason": "policy",
            "policy_version": policy["version"],
            "team_id": str(policy["team_id"]),
            "work_type_id": str(policy["work_type_id"]),
        }

        async def seed_receipt() -> None:
            async with client.app.state.sessionmaker.begin() as session:
                await session.execute(
                    text(
                        "UPDATE curie.execution_requests SET publication_scope_verdict="
                        "CAST(:receipt AS jsonb) WHERE id=:id"
                    ),
                    {"receipt": json.dumps(receipt), "id": request_id},
                )

        client.portal.call(seed_receipt)
    refused = _post_factory_publication(client, payload)
    assert refused.status_code == 409, refused.text
    assert refused.json()["detail"]["code"] == "publication.scope_verdict_required"
    assert _publications(item_id) == []
