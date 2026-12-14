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
    FactoryScheduledItem,
    FactoryWorkItemDecision,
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


async def _facts(agent: uuid.UUID) -> dict[str, str]:
    selected, scheduled, selected_request, scheduled_request, decision = (
        uuid.uuid4() for _ in range(5)
    )
    now = datetime.now(UTC)
    binding_id = uuid.uuid4()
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
        _ok(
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
        facts = asyncio.run(_facts(uuid.UUID(agent_id)))
    print(json.dumps({"agent_id": agent_id, "version_id": version_id, **facts}))


if __name__ == "__main__":
    main()
