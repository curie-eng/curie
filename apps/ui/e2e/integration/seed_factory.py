"""Seed console integration data into a migrated test database and bundle store."""

from __future__ import annotations

import asyncio
import io
import json
import tarfile
import uuid
from datetime import UTC, datetime, timedelta
from typing import Any

from curie_api.config import get_settings
from curie_api.factory_decisions import mark_github_posted
from curie_api.main import create_app
from curie_api.models import (
    AgentChannel,
    Approval,
    ExecutionRequest,
    FactoryQuestionRound,
    FactoryScheduledItem,
    FactoryWorkItemDecision,
    ThreadPublicationLineage,
    WorkItem,
)
from fastapi.testclient import TestClient
from httpx2 import Response
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

REPOSITORY = "acme-corp/acme-bot"
BASE = "a" * 40


def _bundle() -> bytes:
    manifest = {
        "name": "acme-factory",
        "version": "0.1.0",
        "triggers": [
            {"type": "cron", "name": "nightly", "schedule": "0 3 * * *", "prompt": "Check."},
            {"type": "cron", "name": "weekly", "schedule": "0 4 * * 1", "prompt": "Check."},
        ],
    }
    files = {".claude-plugin/plugin.json": json.dumps(manifest)}
    for name in ("reviewer", "planner"):
        files[f"agents/{name}.md"] = f"---\nname: {name}\ndescription: {name}\n---\n{name}\n"
        files[f"skills/{name}/SKILL.md"] = f"---\nname: {name}\ndescription: {name}\n---\n{name}\n"
    result = io.BytesIO()
    with tarfile.open(fileobj=result, mode="w:gz") as archive:
        for name, content in files.items():
            data = content.encode()
            member = tarfile.TarInfo(f"acme-factory/{name}")
            member.size = len(data)
            archive.addfile(member, io.BytesIO(data))
    return result.getvalue()


def _ok(response: Response) -> dict[str, Any]:
    if not 200 <= response.status_code < 300:
        raise RuntimeError(f"seed request failed: {response.status_code} {response.text}")
    return response.json()  # type: ignore[no-any-return]


_MORE = ("published", "failed", "cancelled", "questions", "running", "waiting", "expired")


def _work_item(item_id: uuid.UUID, agent: uuid.UUID, issue: str, **extra: Any) -> WorkItem:
    return WorkItem(
        id=item_id,
        tracker_kind="github",
        tracker_host="github.com",
        tracker_scope_id="101",
        tracker_issue_id=issue,
        code_host_kind="github",
        code_host_host="github.com",
        repository_project_id="101",
        repository_path=REPOSITORY,
        code_host_installation_id=1,
        agent_id=agent,
        conversation_id=f"factory-{item_id}",
        next_sequence=2,
        trigger_label="selected",
        **extra,
    )


def _ran(now: datetime, status: str, cause: str) -> dict[str, Any]:
    """The columns a request that ran and then ended carries."""

    return {
        "status": status,
        "wait_deadline": now - timedelta(minutes=50),
        "started_at": now - timedelta(minutes=45),
        "execution_deadline": now - timedelta(minutes=45) + timedelta(hours=2),
        "terminal_at": now - timedelta(minutes=30),
        "terminal_cause": cause,
        "execution_attempts": 1,
    }


async def _more_items(session: Any, agent: uuid.UUID, deployment: uuid.UUID) -> dict[str, str]:
    """Add one WorkItem for each state the first two rows do not already show.

    Not seeded: ``cancellation_requested`` and ``publishing``. They need a
    runtime termination or a publication in flight that the fixture does not
    run, so a row forced into them would not be honest.
    """

    now = datetime.now(UTC)
    ids = {key: uuid.uuid4() for key in _MORE}
    requests = {key: uuid.uuid4() for key in ids}
    lineage = uuid.uuid4()
    session.add(
        ThreadPublicationLineage(
            id=lineage,
            agent_id=agent,
            deployment_id=deployment,
            conversation_id=f"factory-{ids['published']}",
            repo_full_name=REPOSITORY,
            base_sha=BASE,
            branch="curie/seed-published",
            pr_number=5001,
            pr_url=f"https://github.com/{REPOSITORY}/pull/5001",
            head_sha="d" * 40,
            status="open",
            code_host_kind="github",
            code_host_host="github.com",
            repository_project_id="101",
            code_host_installation_id=1,
            code_host_pr_id="PR_kwSEED5001",
            base_ref="main",
        )
    )
    await session.flush()
    session.add(_work_item(ids["published"], agent, "103", publication_lineage_id=lineage))
    session.add(_work_item(ids["failed"], agent, "104"))
    session.add(
        _work_item(ids["cancelled"], agent, "105", cancelled_at=now - timedelta(minutes=20))
    )
    for issue, key in ((106, "questions"), (107, "running"), (108, "waiting"), (109, "expired")):
        session.add(_work_item(ids[key], agent, str(issue)))
    await session.flush()
    session.add(
        ExecutionRequest(
            id=requests["published"],
            work_item_id=ids["published"],
            sequence=1,
            **_ran(now, "completed", "completed"),
        )
    )
    session.add(
        ExecutionRequest(
            id=requests["failed"],
            work_item_id=ids["failed"],
            sequence=1,
            **_ran(now, "failed", "deadline_halted"),
        )
    )
    session.add(
        ExecutionRequest(
            id=requests["cancelled"],
            work_item_id=ids["cancelled"],
            sequence=1,
            status="cancelled",
            wait_deadline=None,
            terminal_at=now - timedelta(minutes=20),
            terminal_cause="issue_cancelled",
        )
    )
    session.add(
        ExecutionRequest(
            id=requests["running"],
            work_item_id=ids["running"],
            sequence=1,
            status="running",
            wait_deadline=now + timedelta(minutes=5),
            started_at=now - timedelta(minutes=2),
            execution_deadline=now + timedelta(hours=2),
            execution_attempts=1,
            runtime_owner="fixture",
            runtime_epoch=1,
            runtime_heartbeat_expires_at=now + timedelta(minutes=5),
        )
    )
    session.add(
        ExecutionRequest(
            id=requests["waiting"],
            work_item_id=ids["waiting"],
            sequence=1,
            status="waiting",
            wait_deadline=now + timedelta(hours=1),
        )
    )
    session.add(
        ExecutionRequest(
            id=requests["expired"],
            work_item_id=ids["expired"],
            sequence=1,
            status="expired",
            wait_deadline=now - timedelta(minutes=30),
            terminal_at=now - timedelta(minutes=25),
            terminal_cause="capacity_wait_expired",
        )
    )
    session.add(
        ExecutionRequest(
            id=requests["questions"],
            work_item_id=ids["questions"],
            sequence=1,
            **_ran(now, "completed", "questions_asked"),
        )
    )
    await session.flush()
    session.add(
        FactoryQuestionRound(
            work_item_id=ids["questions"],
            rounds_used=1,
            state="outstanding",
            asking_request_id=requests["questions"],
            comment_id="77002",
            body_sha256="e" * 64,
        )
    )
    return {
        **{f"{key}_work_item_id": str(value) for key, value in ids.items()},
        **{f"{key}_request_id": str(value) for key, value in requests.items()},
    }


async def _work_type_items(session: Any, agent: uuid.UUID) -> dict[str, str]:
    """Add one admitted typed item, one derived-backfill item and one untyped item.

    The typed rows are stamped with the default team's seeded selected-issue
    work type, so the stamp is the one the enrollment above created. The
    untyped row carries no team and no work type, like every row seeded before
    work types existed.
    """

    from curie_api.coworker_team_store import read_team_for_agent_in

    team = await read_team_for_agent_in(session, agent)
    if team is None or team.seeded_selected_work_type_id is None:
        raise RuntimeError("the enrollment did not create the default team")
    now = datetime.now(UTC)
    ids = {key: uuid.uuid4() for key in ("typed", "derived", "untyped")}
    stamps: dict[str, dict[str, Any]] = {
        "typed": {
            "team_id": team.id,
            "work_type_id": team.seeded_selected_work_type_id,
            "work_type_source": "admitted",
            "autonomy_level_at_intake": 1,
        },
        "derived": {
            "team_id": team.id,
            "work_type_id": team.seeded_selected_work_type_id,
            "work_type_source": "derived_backfill",
        },
        "untyped": {},
    }
    for issue, key in ((110, "typed"), (111, "derived"), (112, "untyped")):
        session.add(_work_item(ids[key], agent, str(issue), **stamps[key]))
    await session.flush()
    for key in ids:
        session.add(
            ExecutionRequest(
                id=uuid.uuid4(),
                work_item_id=ids[key],
                sequence=1,
                **_ran(now, "failed", "deadline_halted"),
            )
        )
    return {
        **{f"{key}_work_item_id": str(value) for key, value in ids.items()},
        "work_type_id": str(team.seeded_selected_work_type_id),
        "work_type_name": next(
            w.name for w in team.work_types if w.id == team.seeded_selected_work_type_id
        ),
    }


async def _facts(agent: uuid.UUID, deployment: uuid.UUID) -> dict[str, str]:
    selected, scheduled, selected_request, scheduled_request, decision = (
        uuid.uuid4() for _ in range(5)
    )
    now = datetime.now(UTC)
    binding_id = uuid.uuid4()
    terminal: dict[str, str] = {}
    engine = create_async_engine(get_settings().database_url)
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    try:
        async with sessions.begin() as session:
            session.add(
                AgentChannel(id=binding_id, agent_id=agent, kind="github", address=REPOSITORY)
            )
            for item_id, issue, label in ((selected, "101", "selected"), (scheduled, "102", None)):
                session.add(
                    WorkItem(
                        id=item_id,
                        tracker_kind="github",
                        tracker_host="github.com",
                        tracker_scope_id="101",
                        tracker_issue_id=issue,
                        code_host_kind="github",
                        code_host_host="github.com",
                        repository_project_id="101",
                        repository_path=REPOSITORY,
                        code_host_installation_id=1,
                        agent_id=agent,
                        conversation_id=f"factory-{item_id}",
                        next_sequence=2,
                        trigger_label=label,
                    )
                )
            await session.flush()
            for item_id, request_id, status in (
                (selected, selected_request, "running"),
                (scheduled, scheduled_request, "queued"),
            ):
                session.add(
                    ExecutionRequest(
                        id=request_id,
                        work_item_id=item_id,
                        sequence=1,
                        status=status,
                        wait_deadline=now + timedelta(minutes=5) if status == "running" else None,
                        started_at=now - timedelta(minutes=1) if status == "running" else None,
                        execution_deadline=now + timedelta(hours=2)
                        if status == "running"
                        else None,
                        execution_attempts=1 if status == "running" else 0,
                        runtime_owner="fixture" if status == "running" else None,
                        runtime_epoch=1 if status == "running" else 0,
                        runtime_heartbeat_expires_at=now + timedelta(minutes=5)
                        if status == "running"
                        else None,
                        **(
                            {
                                "objective": "Repair the failing check.",
                                "requester": "U0SEEDREQ1",
                                "reply_kind": "github",
                                "reply_address": REPOSITORY,
                                "reply_conversation_id": f"factory-{item_id}",
                            }
                            if item_id == selected
                            else {}
                        ),
                    )
                )
            # A running request with a pending approval on its conversation is what
            # the API reports as awaiting_approval, the state a person is asked in.
            session.add(
                Approval(
                    agent_id=agent,
                    conversation_id=f"factory-{selected}",
                    author="U0SEEDREQ1",
                    summary="Allow the proposed repair.",
                    reply_kind="github",
                    reply_channel=REPOSITORY,
                    dedupe_key=f"seed-{selected}",
                )
            )
            from curie_api.factory_autonomy import BoundWorkflow
            from curie_api.factory_autonomy_store import enroll_workflow_in
            from curie_api.forges.config import ForgesConfig
            from curie_api.forges.types import Actor, RepositoryRef

            await enroll_workflow_in(
                session,
                agent,
                BoundWorkflow(
                    repository=RepositoryRef(
                        kind="github",
                        host="github.com",
                        project_id="101",
                        path=REPOSITORY,
                    ),
                    workflow_id=7,
                ),
                Actor(id="fixture", login="fixture"),
                ForgesConfig.model_validate(
                    {
                        "code_hosts": [
                            {
                                "name": "github",
                                "kind": "github",
                                "host": "github.com",
                                "api_url": "https://api.github.com",
                                "credential": {
                                    "type": "github_app",
                                    "app_id": "1",
                                    "private_key": "example-private-key",
                                },
                            }
                        ],
                        "trackers": [
                            {
                                "name": "github",
                                "kind": "github",
                                "host": "github.com",
                                "api_url": "https://api.github.com",
                                "credential": {
                                    "type": "github_app",
                                    "app_id": "1",
                                    "private_key": "example-private-key",
                                },
                                "label": "selected",
                                "mention": "curie",
                            }
                        ],
                        "bindings": [
                            {
                                "name": "seed",
                                "tracker": "github",
                                "tracker_scope_id": "101",
                                "repos": [
                                    {
                                        "alias": "repo",
                                        "code_host": "github",
                                        "project_id": "101",
                                        "path": REPOSITORY,
                                    }
                                ],
                            }
                        ],
                    }
                ),
            )
            session.add(
                FactoryScheduledItem(
                    id=uuid.uuid4(),
                    code_host_kind="github",
                    code_host_host="github.com",
                    repository_project_id="101",
                    repository_path=REPOSITORY,
                    work_item_key="ci-test",
                    generation=1,
                    agent_id=agent,
                    binding_id=binding_id,
                    request_id=scheduled_request,
                    policy_level=1,
                    policy_version=1,
                    policy_source="default",
                    wrapper_workflow_id=7,
                    wrapper_run_id=10,
                    wrapper_attempt=1,
                    cron="0 3 * * *",
                    target_ref="main",
                    child_workflow_id=8,
                    child_run_id=11,
                    child_attempt=1,
                    job="test",
                    assertion="check",
                    head_sha=BASE,
                    failed_at=now,
                    failed_head_sha=BASE,
                    issue_number=102,
                    work_item_id=scheduled,
                )
            )
            session.add(
                FactoryWorkItemDecision(
                    id=decision,
                    work_item_id=selected,
                    agent_id=agent,
                    asking_request_id=selected_request,
                    repo_kind="github",
                    repo_host="github.com",
                    repo_project_id="101",
                    repo_path=REPOSITORY,
                    workflow_id=7,
                    base_sha=BASE,
                    approved_paths=[],
                    paths_known=False,
                    patch_sha256="b" * 64,
                    category="unknown",
                    evidence=[],
                    required_level=None,
                    offered_always=False,
                    effective_level=1,
                    effective_source="default",
                    offered_policy_version=1,
                    question_version=1,
                    state="outstanding",
                    github_comment_state="pending",
                )
            )
            await session.flush()
            terminal = await _more_items(session, agent, deployment)
            terminal.update(await _work_type_items(session, agent))
            if not await mark_github_posted(
                session, decision, "77001", "c" * 64, state="outstanding", question_version=1
            ):
                raise RuntimeError("could not mark the decision as posted")
    finally:
        await engine.dispose()
    return {
        "selected_work_item_id": str(selected),
        "scheduled_work_item_id": str(scheduled),
        "selected_request_id": str(selected_request),
        "decision_id": str(decision),
        **terminal,
    }


def main() -> None:
    headers = {"X-API-Key": get_settings().api_key}
    with TestClient(create_app()) as client:
        agent = _ok(
            client.post(
                "/agents",
                headers=headers,
                json={
                    "name": "acme-factory",
                    "channel": {"kind": "slack", "address": "C0EXAMPLE1"},
                },
            )
        )
        agent_id = agent["id"]
        version = _ok(
            client.post(
                f"/agents/{agent_id}/versions",
                headers=headers,
                json={"version_label": "v1", "created_by": "fixture"},
            )
        )
        version_id = version["id"]
        _ok(
            client.put(
                f"/agents/{agent_id}/versions/{version_id}/bundle",
                headers=headers,
                files={"file": ("acme-factory.tar.gz", _bundle())},
            )
        )
        deployment = _ok(
            client.post(
                "/deployments",
                headers=headers,
                json={
                    "agent_id": agent_id,
                    "version_id": version_id,
                    "environment": "dev",
                },
            )
        )
        facts = asyncio.run(_facts(uuid.UUID(agent_id), uuid.UUID(deployment["id"])))
    print(json.dumps({"agent_id": agent_id, "version_id": version_id, **facts}))


if __name__ == "__main__":
    main()
