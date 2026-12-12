"""The console integration seed exercises the API against a migrated empty database."""

import asyncio
import importlib.util
import json
import uuid
from pathlib import Path
from typing import Any

from curie_api.config import get_settings
from curie_api.factory_decisions import ScheduledGovernedWorkItems
from curie_api.main import create_app
from fastapi.testclient import TestClient
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine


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
        assert set(items) == {ids["selected_work_item_id"], ids["scheduled_work_item_id"]}
        assert items[ids["selected_work_item_id"]]["origin"] == "selected"
        assert items[ids["selected_work_item_id"]]["state"] == "awaiting_approval"
        assert items[ids["scheduled_work_item_id"]]["origin"] == "ci_signal"
        assert items[ids["scheduled_work_item_id"]]["origin_workflow_id"] == 7
        detail = client.get(f"/work-items/{ids['selected_work_item_id']}", headers=headers)
        assert detail.status_code == 200, detail.text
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
