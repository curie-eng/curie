"""Migration 0206 stores factory work-item decisions and their receipts (ADR 0299).

Real Postgres, driven through Alembic from the revision below it.
"""

from __future__ import annotations

import json
import uuid
from typing import Any

import pytest
from _migration_support import (
    IsolatedMigrationDb,
    alembic_config,
    constraint_exists,
    sql_rows,
    stamped_revision,
)
from alembic import command
from sqlalchemy.exc import IntegrityError

from apps.api.tests.test_migration_0178_factory_slack_progress_card import _thread

REVISION = "0206"
BELOW = "0205"
TABLES = ("factory_work_item_decisions", "factory_work_item_decision_receipts")
DIGEST = "a" * 64


def _tables() -> set[str]:
    rows = sql_rows("SELECT tablename FROM pg_tables WHERE schemaname = 'curie'")
    return {row[0] for row in rows} & set(TABLES)


def _agent_of(work_item_id: uuid.UUID) -> uuid.UUID:
    ((agent_id,),) = sql_rows(
        "SELECT agent_id FROM curie.work_items WHERE id = :id", {"id": work_item_id}
    )
    return agent_id  # type: ignore[no-any-return]


def _decision(work_item_id: uuid.UUID, **values: Any) -> uuid.UUID:
    decision_id = uuid.uuid4()
    row: dict[str, Any] = {
        "id": decision_id,
        "work_item_id": work_item_id,
        "agent_id": _agent_of(work_item_id),
        "asking_request_id": uuid.uuid4(),
        "repo_kind": "github",
        "repo_host": "github.com",
        "repo_project_id": "101",
        "repo_path": "acme-corp/acme-bot",
        "workflow_id": 7,
        "base_sha": "c" * 40,
        "approved_paths": json.dumps(["services/api/handler.py"]),
        "paths_known": True,
        "patch_sha256": DIGEST,
        "category": "service_internal",
        "evidence": json.dumps(["services/api/handler.py: inside service api"]),
        "required_level": 3,
        "offered_always": True,
        "effective_level": 2,
        "effective_source": "override",
        "offered_policy_version": 4,
    } | values
    jsonb = {"approved_paths", "evidence"}
    sql_rows(
        f"INSERT INTO curie.factory_work_item_decisions ({', '.join(row)}) VALUES ("
        + ", ".join(f"CAST(:{name} AS jsonb)" if name in jsonb else f":{name}" for name in row)
        + ")",
        row,
    )
    return decision_id


def _kind_check(table: str) -> str:
    ((definition,),) = sql_rows(
        "SELECT pg_get_constraintdef(oid) FROM pg_constraint "
        "WHERE conrelid = CAST(:table AS regclass) AND conname = :name",
        {"table": f"curie.{table}", "name": f"{table}_kind_ck"},
    )
    return str(definition)


def _public_thread(issue: int) -> uuid.UUID:
    item = _thread(issue)
    sql_rows(
        "INSERT INTO curie.factory_slack_public_threads "
        "(work_item_id, agent_id, channel_identity, channel, root_ts, first_sequence) "
        "SELECT work_item_id, agent_id, channel_identity, channel, root_ts, first_sequence "
        "FROM curie.factory_slack_threads WHERE work_item_id = :id",
        {"id": item},
    )
    return item


def _post(table: str, item: uuid.UUID, kind: str) -> None:
    sql_rows(
        f"INSERT INTO curie.{table} "
        "(work_item_id, post_key, kind, sequence, rank, ordinal, payload) "
        "VALUES (:id, :key, :kind, 1, 1, 0, CAST('{}' AS jsonb))",
        {"id": item, "key": f"{kind}:fixture", "kind": kind},
    )


def test_upgrade_creates_both_tables_and_the_new_post_kinds_and_downgrade_removes_them(
    isolated_migration_db: IsolatedMigrationDb,
) -> None:
    isolated_migration_db.at(BELOW)
    assert _tables() == set()
    origin_before = _kind_check("factory_slack_posts")
    public_before = _kind_check("factory_slack_public_posts")
    assert "decision" not in origin_before + public_before
    config = alembic_config()
    command.upgrade(config, REVISION)
    assert stamped_revision() == REVISION
    assert _tables() == set(TABLES)
    for name in (
        "factory_work_item_decisions_state_ck",
        "factory_work_item_decisions_question_version_ck",
        "factory_work_item_decisions_offer_ck",
        "factory_work_item_decisions_scope_ck",
        "factory_work_item_decisions_outcome_ck",
        "factory_work_item_decisions_surface_ck",
        "factory_work_item_decisions_github_ck",
        "factory_work_item_decisions_asking_request_key",
        "factory_work_item_decision_receipts_pkey",
        "factory_work_item_decision_receipts_outcome_ck",
        "factory_work_item_decision_receipts_source_ck",
    ):
        assert constraint_exists(name), name
    for table in ("factory_slack_posts", "factory_slack_public_posts"):
        assert "'decision'" in _kind_check(table)
        assert "'decision_resolved'" in _kind_check(table)

    # Every earlier kind still passes; the new kinds now do too.
    origin, public = _thread(51), _public_thread(52)
    for kind in ("card", "decision", "decision_resolved"):
        _post("factory_slack_posts", origin, kind)
        _post("factory_slack_public_posts", public, kind)
    decision_id = _decision(origin)
    sql_rows(
        "INSERT INTO curie.factory_work_item_decision_receipts "
        "(decision_id, surface, source_id, outcome, question_version, required_level) "
        "VALUES (:id, 'github', '9001', 'stale', 1, 3)",
        {"id": decision_id},
    )

    command.downgrade(config, BELOW)
    assert stamped_revision() == BELOW
    assert _tables() == set()
    assert _kind_check("factory_slack_posts") == origin_before
    assert _kind_check("factory_slack_public_posts") == public_before
    for table in ("factory_slack_posts", "factory_slack_public_posts"):
        assert sql_rows(f"SELECT kind FROM curie.{table}") == [("card",)]
    command.upgrade(config, REVISION)
    assert _tables() == set(TABLES)
    assert sql_rows("SELECT count(*) FROM curie.factory_work_item_decisions") == [(0,)]


def test_a_decision_row_cascades_with_its_work_item_and_one_outstanding_per_item(
    isolated_migration_db: IsolatedMigrationDb,
) -> None:
    isolated_migration_db.at(REVISION)
    item = _thread(61)
    first = _decision(item)
    with pytest.raises(IntegrityError, match="factory_work_item_decisions_one_outstanding"):
        _decision(item)
    sql_rows(
        "UPDATE curie.factory_work_item_decisions SET state = 'allowed_once', choice = 'once', "
        "actor_id = '583231', actor_login = 'octocat', surface = 'github', source_id = '9001', "
        "continuation_request_id = :c, resolved_at = now() WHERE id = :id",
        {"id": first, "c": uuid.uuid4()},
    )
    _decision(item)  # a later outstanding decision once the first resolved
    sql_rows(
        "DELETE FROM curie.work_items WHERE id = :id",
        {"id": item},
    )
    assert sql_rows("SELECT count(*) FROM curie.factory_work_item_decisions") == [(0,)]


@pytest.mark.parametrize(
    "values",
    [
        {"state": "answered"},
        {"question_version": 0},
        {"required_level": 5},
        {"required_level": None},  # always offered for unknown
        {"effective_source": "inherit"},
        {"category": " "},
        {"paths_known": False},  # unparseable keeps no paths
        {"patch_sha256": "not-a-digest"},
        {"evidence": json.dumps({"a": 1})},
        {"state": "allowed_once"},  # resolved without its outcome
        {"actor_id": "583231"},  # outcome on an outstanding decision
        {"github_comment_state": "posted"},  # posted without its digest
        {"github_comment_state": "posted", "github_body_sha256": DIGEST},  # nor its id
    ],
)
def test_the_decision_table_refuses_invalid_rows(
    isolated_migration_db: IsolatedMigrationDb, values: dict[str, Any]
) -> None:
    isolated_migration_db.at(REVISION)
    item = _thread(71)
    with pytest.raises(IntegrityError):
        _decision(item, **values)
    assert sql_rows("SELECT count(*) FROM curie.factory_work_item_decisions") == [(0,)]


def test_the_valid_shapes_the_refusals_neighbour_are_accepted(
    isolated_migration_db: IsolatedMigrationDb,
) -> None:
    isolated_migration_db.at(REVISION)
    _decision(_thread(81), required_level=None, offered_always=False, category="unknown")
    _decision(_thread(82), paths_known=False, approved_paths="[]")
    _decision(
        _thread(83),
        github_comment_state="posted",
        github_body_sha256=DIGEST,
        github_comment_id="9002",
    )
    assert sql_rows("SELECT count(*) FROM curie.factory_work_item_decisions") == [(3,)]
