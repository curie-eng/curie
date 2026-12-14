"""The console integration seed exercises the API against a migrated empty database."""

import asyncio
import importlib.util
import json
import uuid
from pathlib import Path
from typing import Any, get_args

from curie_api.config import get_settings
from curie_api.factory_decisions import ScheduledGovernedWorkItems
from curie_api.main import create_app
from curie_api.schemas.workitems import WorkItemOutcomeState
from fastapi.testclient import TestClient
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

# The states the seeder produces, keyed by seeded item. The other two states of
# WorkItemOutcomeState are not seeded: cancellation_requested needs a runtime
# termination in flight and publishing a publication in progress, so a
# hand-written row would not be a real one.
SEEDED_STATES = {
    "selected": "awaiting_approval",
    "scheduled": "queued",
    "published": "published",
    "failed": "failed",
    "cancelled": "cancelled",
    "questions": "completed_unpublished",
    "running": "running",
    "waiting": "waiting",
    "expired": "expired",
}

ALL_STATES = set(get_args(WorkItemOutcomeState))
NOT_SEEDABLE_STATES = {"cancellation_requested", "publishing"}


def test_factory_seed_exposes_console_facts(isolated_migration_db: Any, capsys: Any) -> None:
    isolated_migration_db.at("head")
    path = Path(__file__).resolve().parents[2] / "ui/e2e/integration/seed_factory.py"
    spec = importlib.util.spec_from_file_location("seed_factory", path)
    assert spec is not None and spec.loader is not None
    seed = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(seed)
    seed.main()
    ids = json.loads(capsys.readouterr().out)
    headers = {"X-API-Key": get_settings().api_key}
    with TestClient(create_app()) as client:
        response = client.get("/work-items", headers=headers)
        assert response.status_code == 200, response.text
        items = {item["id"]: item for item in response.json()["items"]}
        assert set(items) == {
            ids[key]
            for key in (
                "selected_work_item_id",
                "scheduled_work_item_id",
                "published_work_item_id",
                "failed_work_item_id",
                "cancelled_work_item_id",
                "questions_work_item_id",
                "running_work_item_id",
                "waiting_work_item_id",
                "expired_work_item_id",
                "typed_work_item_id",
                "derived_work_item_id",
                "untyped_work_item_id",
            )
        }
        states = {key: items[ids[f"{key}_work_item_id"]]["state"] for key in SEEDED_STATES}
        assert states == SEEDED_STATES
        assert set(SEEDED_STATES.values()) | NOT_SEEDABLE_STATES == ALL_STATES
        published = items[ids["published_work_item_id"]]
        assert published["pr"]["number"] == 5001
        assert published["pr"]["status"] == "open"
        assert items[ids["failed_work_item_id"]]["actionable_cause"].startswith("failed:")
        assert items[ids["cancelled_work_item_id"]]["actionable_cause"].startswith("cancelled:")
        questions = items[ids["questions_work_item_id"]]
        assert [r["terminal_cause"] for r in questions["requests"]] == ["questions_asked"]
        assert questions["pr"] is None
        assert questions["waiting_on_people"] is True
        for key in (
            "scheduled",
            "published",
            "failed",
            "cancelled",
            "running",
            "waiting",
            "expired",
        ):
            assert items[ids[f"{key}_work_item_id"]]["waiting_on_people"] is False, key
        typed = items[ids["typed_work_item_id"]]
        assert typed["work_type"] == {
            "id": ids["work_type_id"],
            "slug": "selected-issue",
            "name": ids["work_type_name"],
            "source": "admitted",
        }
        assert typed["autonomy_level_at_intake"] == 1
        assert typed["team_id"] is not None
        derived = items[ids["derived_work_item_id"]]
        assert derived["work_type"]["id"] == ids["work_type_id"]
        assert derived["work_type"]["source"] == "derived_backfill"
        assert derived["team_id"] == typed["team_id"]
        untyped = [item for item in items.values() if item["work_type"] is None]
        assert len(untyped) == len(items) - 2
        assert ids["untyped_work_item_id"] in {item["id"] for item in untyped}
        assert items[ids["selected_work_item_id"]]["origin"] == "selected"
        assert items[ids["selected_work_item_id"]]["state"] == "awaiting_approval"
        assert items[ids["scheduled_work_item_id"]]["origin"] == "ci_signal"
        assert items[ids["scheduled_work_item_id"]]["origin_workflow_id"] == 7
        detail = client.get(f"/work-items/{ids['selected_work_item_id']}", headers=headers)
        assert detail.status_code == 200, detail.text
        assert not set(SEEDED_STATES.values()) & NOT_SEEDABLE_STATES
        assert detail.json()["decision"]["url"]
        assert detail.json()["decision"]["state"] == "outstanding"
        schedules = client.get("/schedules", headers=headers)
        assert schedules.status_code == 200, schedules.text
        agent_schedules = next(
            s for s in schedules.json()["schedules"] if s["agent_id"] == ids["agent_id"]
        )
        assert len(agent_schedules["hooks"]) == 2
        files = client.get(
            f"/agents/{ids['agent_id']}/versions/{ids['version_id']}/files", headers=headers
        )
        assert files.status_code == 200, files.text
        paths = {f["path"] for f in files.json()["files"]}
        assert len([path for path in paths if path.startswith("agents/")]) == 2
        assert len([path for path in paths if path.startswith("skills/")]) == 2

    async def check_binding() -> None:
        engine = create_async_engine(get_settings().database_url)
        try:
            sessions = async_sessionmaker(engine)
            async with sessions() as session:
                governed = ScheduledGovernedWorkItems()
                item = await governed.lookup(session, uuid.UUID(ids["scheduled_work_item_id"]))
                assert item is not None
                assert await governed.recheck(session, item)
        finally:
            await engine.dispose()

    asyncio.run(check_binding())
