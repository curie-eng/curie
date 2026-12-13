"""Migrations 0213 and 0214: co-worker teams, work types, triggers, and work-item links (ADR 0307).

Real Postgres, driven through Alembic from revision 0212 through 0214, plus
ORM round-trip checks and the full constraint rejection matrix.
"""

from __future__ import annotations

import asyncio
import uuid
from datetime import UTC, datetime
from typing import Any

import pytest
from _migration_support import (
    IsolatedMigrationDb,
    alembic_config,
    column_names,
    constraint_exists,
    sql_dicts,
    sql_rows,
    stamped_revision,
)
from alembic import command
from curie_api.config import get_settings
from curie_api.models import (
    CoworkerTeam,
    CoworkerTeamBackfillState,
    CoworkerTeamMember,
    CoworkerTeamOwner,
    CoworkerTeamScope,
    CoworkerWorkType,
    CoworkerWorkTypeTrigger,
    WorkItem,
)
from sqlalchemy import select
from sqlalchemy.exc import DBAPIError, IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession, create_async_engine
from sqlalchemy.pool import NullPool

BELOW = "0212"
REV_DDL = "0213"
REV_VALIDATE = "0214"
STAMP = datetime(2026, 12, 13, 12, 0, tzinfo=UTC)

NEW_TABLES = (
    "coworker_teams",
    "coworker_team_owners",
    "coworker_team_members",
    "coworker_team_scopes",
    "coworker_work_types",
    "coworker_work_type_triggers",
    "coworker_team_backfill_state",
)

NEW_WORK_ITEM_COLUMNS = {
    "team_id",
    "work_type_id",
    "work_type_source",
    "autonomy_level_at_intake",
}

WORK_ITEM_CONSTRAINTS = (
    "work_items_work_type_source_ck",
    "work_items_autonomy_level_at_intake_ck",
    "work_items_work_type_pair_ck",
    "work_items_team_id_fkey",
    "work_items_tenant_team_fkey",
    "work_items_team_work_type_fkey",
)


def _existing_new_tables() -> set[str]:
    rows = sql_rows("SELECT tablename FROM pg_tables WHERE schemaname = 'curie'")
    return {str(row[0]) for row in rows} & set(NEW_TABLES)


def _work_item_constraint_validity() -> dict[str, bool]:
    rows = sql_dicts(
        "SELECT c.conname, c.convalidated "
        "FROM pg_constraint c "
        "JOIN pg_class t ON t.oid = c.conrelid "
        "JOIN pg_namespace n ON n.oid = t.relnamespace "
        "WHERE n.nspname = 'curie' AND t.relname = 'work_items' "
        "AND c.conname = ANY(:names)",
        {"names": list(WORK_ITEM_CONSTRAINTS)},
    )
    return {str(row["conname"]): bool(row["convalidated"]) for row in rows}


def _scheduled_item_terminal_ck_valid() -> bool:
    rows = sql_rows(
        "SELECT c.convalidated "
        "FROM pg_constraint c "
        "JOIN pg_class t ON t.oid = c.conrelid "
        "JOIN pg_namespace n ON n.oid = t.relnamespace "
        "WHERE n.nspname = 'curie' AND t.relname = 'factory_scheduled_items' "
        "AND c.conname = 'factory_scheduled_items_terminal_ck'"
    )
    assert len(rows) == 1
    return bool(rows[0][0])


def _scheduled_item(
    agent_id: uuid.UUID,
    *,
    key: str,
    terminal_reason: str | None = None,
    terminal_at: datetime | None = None,
    settled_at: datetime | None = None,
) -> uuid.UUID:
    item_id = uuid.uuid4()
    sql_rows(
        "INSERT INTO curie.factory_scheduled_items ("
        "id, code_host_kind, code_host_host, repository_project_id, repository_path, "
        "work_item_key, generation, agent_id, binding_id, request_id, "
        "policy_level, policy_version, policy_source, wrapper_workflow_id, wrapper_run_id, "
        "wrapper_attempt, cron, target_ref, child_workflow_id, child_run_id, child_attempt, "
        "job, assertion, head_sha, failed_at, failed_head_sha, "
        "terminal_reason, terminal_at, settled_at"
        ") VALUES ("
        ":id, 'github', 'github.com', '101', 'acme-corp/acme-bot', "
        ":key, 1, :agent, :binding, :req, "
        "2, 1, 'default', 7, 100, "
        "1, '0 * * * *', 'main', 8, 200, 1, "
        "'test', 'unit', 'aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa', :ts, "
        "'aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa', "
        ":reason, :terminal_at, :settled_at"
        ")",
        {
            "id": item_id,
            "key": key,
            "agent": agent_id,
            "binding": uuid.uuid4(),
            "req": uuid.uuid4(),
            "ts": STAMP,
            "reason": terminal_reason,
            "terminal_at": terminal_at,
            "settled_at": settled_at,
        },
    )
    return item_id


def _index_validity(index_name: str) -> bool | None:
    rows = sql_rows(
        "SELECT i.indisvalid "
        "FROM pg_index i "
        "JOIN pg_class c ON c.oid = i.indexrelid "
        "JOIN pg_namespace n ON n.oid = c.relnamespace "
        "WHERE n.nspname = 'curie' AND c.relname = :name",
        {"name": index_name},
    )
    return bool(rows[0][0]) if rows else None


def _tenant(label: str | None = None) -> uuid.UUID:
    tenant_id = uuid.uuid4()
    sql_rows(
        "INSERT INTO curie.tenants (id, deployment_id, status) VALUES (:id, :dep, 'active')",
        {"id": tenant_id, "dep": label or f"acme-tenant-{tenant_id.hex[:8]}"},
    )
    return tenant_id


def _principal(tenant_id: uuid.UUID, subject: str | None = None) -> uuid.UUID:
    principal_id = uuid.uuid4()
    sql_rows(
        "INSERT INTO curie.principals "
        "(id, tenant_id, idp_issuer, idp_subject, type, status, display_name) "
        "VALUES (:id, :tenant, 'https://idp.example.com', :sub, 'human', 'active', 'Acme Owner')",
        {"id": principal_id, "tenant": tenant_id, "sub": subject or f"sub-{principal_id.hex[:8]}"},
    )
    return principal_id


def _agent(tenant_id: uuid.UUID, name: str | None = None) -> uuid.UUID:
    agent_id = uuid.uuid4()
    sql_rows(
        "INSERT INTO curie.agents (id, tenant_id, name) VALUES (:id, :tenant, :name)",
        {"id": agent_id, "tenant": tenant_id, "name": name or f"acme-bot-{agent_id.hex[:8]}"},
    )
    return agent_id


def _team(tenant_id: uuid.UUID, **overrides: Any) -> uuid.UUID:
    team_id = overrides.pop("id", uuid.uuid4())
    row: dict[str, Any] = {
        "id": team_id,
        "tenant_id": tenant_id,
        "slug": f"acme-team-{team_id.hex[:8]}",
        "name": "Acme Delivery",
        "memory_scope_key": f"team:{team_id}",
    } | overrides
    sql_rows(
        f"INSERT INTO curie.coworker_teams ({', '.join(row)}) "
        f"VALUES ({', '.join(':' + key for key in row)})",
        row,
    )
    return uuid.UUID(str(team_id))


def _work_type(tenant_id: uuid.UUID, team_id: uuid.UUID, **overrides: Any) -> uuid.UUID:
    work_type_id = overrides.pop("id", uuid.uuid4())
    row: dict[str, Any] = {
        "id": work_type_id,
        "team_id": team_id,
        "tenant_id": tenant_id,
        "slug": f"wt-{work_type_id.hex[:8]}",
        "name": "Selected issue",
        "objective": "Implement the requested change.",
        "acceptable_result": "A reviewed pull request with passing checks.",
        "admission_mode": "allow",
        "admission_rule": "Admit issues carrying the trigger label.",
    } | overrides
    sql_rows(
        f"INSERT INTO curie.coworker_work_types ({', '.join(row)}) "
        f"VALUES ({', '.join(':' + key for key in row)})",
        row,
    )
    return uuid.UUID(str(work_type_id))


def _trigger(
    tenant_id: uuid.UUID,
    team_id: uuid.UUID,
    work_type_id: uuid.UUID,
    *,
    trigger_kind: str = "label",
    **overrides: Any,
) -> uuid.UUID:
    trigger_id = overrides.pop("id", uuid.uuid4())
    row: dict[str, Any] = {
        "id": trigger_id,
        "tenant_id": tenant_id,
        "team_id": team_id,
        "work_type_id": work_type_id,
        "trigger_kind": trigger_kind,
    } | overrides
    sql_rows(
        f"INSERT INTO curie.coworker_work_type_triggers ({', '.join(row)}) "
        f"VALUES ({', '.join(':' + key for key in row)})",
        row,
    )
    return uuid.UUID(str(trigger_id))


def _work_item(
    agent_id: uuid.UUID,
    *,
    tenant_id: uuid.UUID | None,
    issue_num: int,
    **overrides: Any,
) -> uuid.UUID:
    item_id = overrides.pop("id", uuid.uuid4())
    row: dict[str, Any] = {
        "id": item_id,
        "tenant_id": tenant_id,
        "tracker_kind": "github",
        "tracker_host": "github.com",
        "tracker_scope_id": "101",
        "tracker_issue_id": str(issue_num),
        "code_host_kind": "github",
        "code_host_host": "github.com",
        "repository_project_id": "101",
        "code_host_installation_id": 202,
        "agent_id": agent_id,
        "repository_path": "acme-corp/acme-bot",
        "conversation_id": f"conv-{item_id.hex[:8]}",
    } | overrides
    sql_rows(
        f"INSERT INTO curie.work_items ({', '.join(row)}) "
        f"VALUES ({', '.join(':' + key for key in row)})",
        row,
    )
    return uuid.UUID(str(item_id))


def test_upgrade_0212_to_0214_validates_constraints_and_downgrades_cleanly(
    isolated_migration_db: IsolatedMigrationDb,
) -> None:
    isolated_migration_db.at(BELOW)
    assert _existing_new_tables() == set()
    assert not (column_names("work_items") & NEW_WORK_ITEM_COLUMNS)

    tenant_id = _tenant()
    agent_id = _agent(tenant_id)
    pre_existing_null_tenant = _work_item(agent_id, tenant_id=None, issue_num=1)
    pre_existing_tenanted = _work_item(agent_id, tenant_id=tenant_id, issue_num=2)

    cfg = alembic_config()
    command.upgrade(cfg, REV_DDL)
    assert stamped_revision() == REV_DDL
    assert _existing_new_tables() == set(NEW_TABLES)
    assert NEW_WORK_ITEM_COLUMNS <= column_names("work_items")
    # 0213 must add all six work_items constraints and widened terminal_ck NOT VALID.
    assert _work_item_constraint_validity() == {name: False for name in WORK_ITEM_CONSTRAINTS}
    assert _scheduled_item_terminal_ck_valid() is False
    assert _index_validity("ix_work_items_team_work_type") is None

    command.upgrade(cfg, REV_VALIDATE)
    assert stamped_revision() == REV_VALIDATE
    assert _work_item_constraint_validity() == {name: True for name in WORK_ITEM_CONSTRAINTS}
    assert _scheduled_item_terminal_ck_valid() is True
    assert _index_validity("ix_work_items_team_work_type") is True

    # Pre-existing rows (including null-tenant legacy rows) survive untouched.
    assert sql_rows(
        "SELECT id, tenant_id, team_id, work_type_id, work_type_source, autonomy_level_at_intake "
        "FROM curie.work_items ORDER BY tracker_issue_id"
    ) == [
        (pre_existing_null_tenant, None, None, None, None, None),
        (pre_existing_tenanted, tenant_id, None, None, None, None),
    ]

    # Downgrade 0214 -> 0213 drops only the concurrent index, and re-upgrade restores it.
    command.downgrade(cfg, REV_DDL)
    assert stamped_revision() == REV_DDL
    assert _index_validity("ix_work_items_team_work_type") is None
    command.upgrade(cfg, REV_VALIDATE)
    assert stamped_revision() == REV_VALIDATE
    assert _index_validity("ix_work_items_team_work_type") is True

    # Full downgrade 0214 -> 0212 succeeds cleanly when no new data is present.
    _scheduled_item(
        agent_id,
        key="legacy-reason-ok",
        terminal_reason="already_fixed",
        terminal_at=STAMP,
        settled_at=STAMP,
    )
    command.downgrade(cfg, BELOW)
    assert stamped_revision() == BELOW
    assert _existing_new_tables() == set()
    assert not (column_names("work_items") & NEW_WORK_ITEM_COLUMNS)
    assert _index_validity("ix_work_items_team_work_type") is None
    assert _scheduled_item_terminal_ck_valid() is True
    for rejected_at_0212 in ("policy_off", "admission_denied"):
        with pytest.raises(IntegrityError):
            _scheduled_item(
                agent_id,
                key=f"rejected-0212-{rejected_at_0212}",
                terminal_reason=rejected_at_0212,
                terminal_at=STAMP,
                settled_at=STAMP,
            )

    # Re-upgrading back to head succeeds.
    command.upgrade(cfg, "head")
    assert stamped_revision() == REV_VALIDATE
    assert _existing_new_tables() == set(NEW_TABLES)
    assert _work_item_constraint_validity() == {name: True for name in WORK_ITEM_CONSTRAINTS}
    assert _index_validity("ix_work_items_team_work_type") is True


@pytest.mark.parametrize(
    "case",
    [
        "team_row",
        "backfill_state_row",
        "stamped_work_item",
        "scheduled_policy_off",
        "scheduled_admission_denied",
    ],
)
def test_downgrade_0213_refuses_non_empty_tables_or_stamped_work_items(
    isolated_migration_db: IsolatedMigrationDb,
    case: str,
) -> None:
    isolated_migration_db.at(REV_VALIDATE)
    tenant_id = _tenant()
    agent_id = _agent(tenant_id)

    if case == "team_row":
        _team(tenant_id)
    elif case == "backfill_state_row":
        sql_rows(
            "INSERT INTO curie.coworker_team_backfill_state (id, phase1_completed_at) "
            "VALUES (1, :ts)",
            {"ts": STAMP},
        )
    elif case == "scheduled_policy_off":
        _scheduled_item(
            agent_id,
            key="refuse-policy-off",
            terminal_reason="policy_off",
            terminal_at=STAMP,
            settled_at=STAMP,
        )
    elif case == "scheduled_admission_denied":
        _scheduled_item(
            agent_id,
            key="refuse-admission-denied",
            terminal_reason="admission_denied",
            terminal_at=STAMP,
            settled_at=STAMP,
        )
    else:
        _work_item(agent_id, tenant_id=tenant_id, issue_num=9, autonomy_level_at_intake=2)

    cfg = alembic_config()
    command.downgrade(cfg, REV_DDL)
    assert stamped_revision() == REV_DDL
    with pytest.raises(DBAPIError, match="coworker_teams_data_present"):
        command.downgrade(cfg, BELOW)
    assert stamped_revision() == REV_DDL
    assert _existing_new_tables() == set(NEW_TABLES)
    assert NEW_WORK_ITEM_COLUMNS <= column_names("work_items")


def test_coworker_teams_and_work_types_constraint_rejection_matrix(
    isolated_migration_db: IsolatedMigrationDb,
) -> None:
    isolated_migration_db.at(REV_VALIDATE)
    tenant_a = _tenant("acme-tenant-a")
    tenant_b = _tenant("acme-tenant-b")
    principal_a = _principal(tenant_a, "sub-a")
    principal_b = _principal(tenant_b, "sub-b")
    agent_a = _agent(tenant_a, "acme-bot-a")
    agent_b = _agent(tenant_b, "acme-bot-b")

    team_a1 = _team(tenant_a, slug="a")
    team_a2 = _team(tenant_a, slug="a" * 64)
    team_b = _team(tenant_b, slug="acme-team-b")

    # Invalid coworker_teams rows rejected.
    invalid_team_cases: list[dict[str, Any]] = [
        {"slug": "-leading"},
        {"slug": "trailing-"},
        {"slug": "-"},
        {"slug": "Upper"},
        {"slug": "a" * 65},
        {"slug": ""},
        {"name": "   "},
        {"name": "n" * 121},
        {"description": "d" * 1001},
        {"memory_scope_key": "   "},
        {"memory_scope_key": f"team:{team_a1}"},
        {"slug": "a"},
        {"default_autonomy_level": -1},
        {"default_autonomy_level": 5},
        {"default_question_policy": "q" * 1001},
        {"legacy_policy_version": -1},
        {"version": 0},
        {"policy_version": 0},
        {"updated_by_id": "principal:1"},
        {"updated_by_id": " ", "updated_by_login": "owner", "updated_at": STAMP},
    ]
    for overrides in invalid_team_cases:
        with pytest.raises(IntegrityError):
            _team(tenant_a, **overrides)

    # Global memory_scope_key uniqueness holds even across tenants.
    with pytest.raises(IntegrityError):
        _team(tenant_b, memory_scope_key=f"team:{team_a1}")

    # coworker_team_owners: valid owner accepted, cross-tenant owner rejected.
    sql_rows(
        "INSERT INTO curie.coworker_team_owners (team_id, tenant_id, principal_id) "
        "VALUES (:team, :tenant, :principal)",
        {"team": team_a1, "tenant": tenant_a, "principal": principal_a},
    )
    with pytest.raises(IntegrityError):
        sql_rows(
            "INSERT INTO curie.coworker_team_owners (team_id, tenant_id, principal_id) "
            "VALUES (:team, :tenant, :principal)",
            {"team": team_a1, "tenant": tenant_a, "principal": principal_b},
        )
    with pytest.raises(IntegrityError):
        sql_rows(
            "INSERT INTO curie.coworker_team_owners (team_id, tenant_id, principal_id) "
            "VALUES (:team, :tenant, :principal)",
            {"team": team_a1, "tenant": tenant_b, "principal": principal_b},
        )

    # coworker_team_members: valid member accepted; duplicate agent or cross-tenant rejected.
    sql_rows(
        "INSERT INTO curie.coworker_team_members (team_id, tenant_id, agent_id) "
        "VALUES (:team, :tenant, :agent)",
        {"team": team_a1, "tenant": tenant_a, "agent": agent_a},
    )
    with pytest.raises(IntegrityError):
        sql_rows(
            "INSERT INTO curie.coworker_team_members (team_id, tenant_id, agent_id) "
            "VALUES (:team, :tenant, :agent)",
            {"team": team_a2, "tenant": tenant_a, "agent": agent_a},
        )
    with pytest.raises(IntegrityError):
        sql_rows(
            "INSERT INTO curie.coworker_team_members (team_id, tenant_id, agent_id) "
            "VALUES (:team, :tenant, :agent)",
            {"team": team_a1, "tenant": tenant_a, "agent": agent_b},
        )

    # coworker_team_scopes: valid scope accepted; invalid kind/blanks/cross-tenant/dupe rejected.
    sql_rows(
        "INSERT INTO curie.coworker_team_scopes "
        "(id, tenant_id, team_id, resource_kind, provider_kind, host, external_id, display_name) "
        "VALUES (:id, :tenant, :team, 'repository', 'github', 'github.com', '101', "
        "'acme-corp/acme-bot')",
        {"id": uuid.uuid4(), "tenant": tenant_a, "team": team_a1},
    )
    for scope_row in (
        {
            "tenant": tenant_b,
            "team": team_a1,
            "rk": "repository",
            "pk": "github",
            "host": "github.com",
            "ext": "202",
            "dn": "acme-corp/other",
        },
        {
            "tenant": tenant_a,
            "team": team_a1,
            "rk": "channel",
            "pk": "slack",
            "host": "",
            "ext": "C0EXAMPLE1",
            "dn": "#acme",
        },
        {
            "tenant": tenant_a,
            "team": team_a1,
            "rk": "tracker",
            "pk": " ",
            "host": "github.com",
            "ext": "101",
            "dn": "issues",
        },
        {
            "tenant": tenant_a,
            "team": team_a1,
            "rk": "repository",
            "pk": "github",
            "host": "github.com",
            "ext": "101",
            "dn": "duplicate-identity",
        },
    ):
        with pytest.raises(IntegrityError):
            sql_rows(
                "INSERT INTO curie.coworker_team_scopes "
                "(id, tenant_id, team_id, resource_kind, provider_kind, host, "
                "external_id, display_name) "
                "VALUES (:id, :tenant, :team, :rk, :pk, :host, :ext, :dn)",
                {"id": uuid.uuid4(), **scope_row},
            )

    # coworker_work_types: valid rows accepted; invalid slugs/blanks/bounds/cross-tenant rejected.
    wt_a1 = _work_type(tenant_a, team_a1, slug="selected-issue")
    wt_a2 = _work_type(tenant_a, team_a1, slug="scheduled-ci-repair", autonomy_override=3)
    wt_a_other_team = _work_type(tenant_a, team_a2, slug="selected-issue")
    for overrides in (
        {"slug": "-bad"},
        {"slug": "bad-"},
        {"slug": "a" * 65},
        {"slug": "selected-issue"},
        {"name": " "},
        {"objective": " "},
        {"acceptable_result": " "},
        {"admission_mode": "unknown"},
        {"admission_rule": " "},
        {"autonomy_override": -1},
        {"autonomy_override": 5},
        {"question_policy": "p" * 1001},
    ):
        with pytest.raises(IntegrityError):
            _work_type(tenant_a, team_a1, **overrides)
    with pytest.raises(IntegrityError):
        _work_type(tenant_b, team_a1, slug="wrong-tenant")

    # coworker_work_type_triggers: CI/non-CI shape, partial unique indexes, disabled allowance.
    ci_kwargs: dict[str, Any] = {
        "repo_kind": "github",
        "repo_host": "github.com",
        "repo_project_id": "101",
        "repo_path": "acme-corp/acme-bot",
        "workflow_id": 7,
    }
    _trigger(tenant_a, team_a1, wt_a2, trigger_kind="ci_workflow", **ci_kwargs)
    _trigger(tenant_a, team_a1, wt_a1, trigger_kind="label")
    _trigger(tenant_a, team_a1, wt_a1, trigger_kind="slack_kickoff")
    _trigger(tenant_a, team_a1, wt_a1, trigger_kind="manual_api")

    # Disabled triggers do not collide with enabled ones.
    _trigger(tenant_a, team_a1, wt_a2, trigger_kind="ci_workflow", enabled=False, **ci_kwargs)
    _trigger(tenant_a, team_a1, wt_a2, trigger_kind="label", enabled=False)

    # Invalid trigger shapes and partial unique violations rejected.
    with pytest.raises(IntegrityError):
        _trigger(tenant_a, team_a1, wt_a1, trigger_kind="webhook")
    with pytest.raises(IntegrityError):
        # Missing repo_kind (NULL) on ci_workflow must fail (guards against 3VL UNKNOWN pass).
        _trigger(
            tenant_a,
            team_a1,
            wt_a1,
            trigger_kind="ci_workflow",
            repo_host="github.com",
            repo_project_id="101",
            repo_path="acme-corp/acme-bot",
            workflow_id=8,
        )
    with pytest.raises(IntegrityError):
        _trigger(
            tenant_a,
            team_a1,
            wt_a1,
            trigger_kind="ci_workflow",
            **(ci_kwargs | {"workflow_id": 0}),
        )
    with pytest.raises(IntegrityError):
        _trigger(tenant_a, team_a1, wt_a2, trigger_kind="label", workflow_id=7)
    with pytest.raises(IntegrityError):
        # Second enabled ci_workflow on one work type rejected.
        _trigger(
            tenant_a,
            team_a1,
            wt_a2,
            trigger_kind="ci_workflow",
            **(ci_kwargs | {"workflow_id": 9}),
        )
    with pytest.raises(IntegrityError):
        # Same enabled ci_workflow identity on another work type in the same team rejected.
        _trigger(tenant_a, team_a1, wt_a1, trigger_kind="ci_workflow", **ci_kwargs)
    with pytest.raises(IntegrityError):
        # Duplicate enabled unfiltered kind on same team rejected.
        _trigger(tenant_a, team_a1, wt_a2, trigger_kind="label")
    with pytest.raises(IntegrityError):
        # Cross-team work_type reference rejected.
        _trigger(tenant_a, team_a1, wt_a_other_team, trigger_kind="manual_api")

    # coworker_team_backfill_state singleton check.
    sql_rows("INSERT INTO curie.coworker_team_backfill_state (id) VALUES (1)")
    with pytest.raises(IntegrityError):
        sql_rows("INSERT INTO curie.coworker_team_backfill_state (id) VALUES (2)")

    # work_items valid writes: tenanted admitted, team-only untyped, and legacy null-tenant.
    referenced_item = _work_item(
        agent_a,
        tenant_id=tenant_a,
        issue_num=10,
        team_id=team_a1,
        work_type_id=wt_a1,
        work_type_source="admitted",
        autonomy_level_at_intake=2,
    )
    _work_item(
        agent_a,
        tenant_id=tenant_a,
        issue_num=11,
        team_id=team_a1,
    )
    _work_item(
        agent_a,
        tenant_id=None,
        issue_num=12,
        team_id=team_a1,
        work_type_id=wt_a1,
        work_type_source="derived_backfill",
    )

    # work_items invalid writes rejected.
    invalid_work_item_cases: list[tuple[uuid.UUID | None, dict[str, Any]]] = [
        (tenant_a, {"team_id": team_a1, "work_type_id": wt_a1}),
        (tenant_a, {"team_id": team_a1, "work_type_source": "admitted"}),
        (tenant_a, {"work_type_id": wt_a1, "work_type_source": "admitted"}),
        (
            tenant_a,
            {"team_id": team_a1, "work_type_id": wt_a1, "work_type_source": "inferred"},
        ),
        (tenant_a, {"autonomy_level_at_intake": -1}),
        (tenant_a, {"autonomy_level_at_intake": 5}),
        (
            tenant_a,
            {"team_id": team_a1, "work_type_id": wt_a_other_team, "work_type_source": "admitted"},
        ),
        (tenant_a, {"team_id": team_b}),
        (None, {"team_id": uuid.uuid4()}),
        (
            None,
            {
                "team_id": team_a1,
                "work_type_id": wt_a_other_team,
                "work_type_source": "derived_backfill",
            },
        ),
    ]
    for idx, (wi_tenant, wi_overrides) in enumerate(invalid_work_item_cases, start=100):
        with pytest.raises(IntegrityError):
            _work_item(agent_a, tenant_id=wi_tenant, issue_num=idx, **wi_overrides)

    # Deleting a referenced work type or team is rejected (ON DELETE RESTRICT).
    with pytest.raises(IntegrityError):
        sql_rows("DELETE FROM curie.coworker_work_types WHERE id = :id", {"id": wt_a1})
    with pytest.raises(IntegrityError):
        sql_rows("DELETE FROM curie.coworker_teams WHERE id = :id", {"id": team_a1})

    # Seeded work-type pointers SET NULL on delete when unreferenced by work_items.
    sql_rows(
        "UPDATE curie.coworker_teams SET seeded_ci_work_type_id = :wt WHERE id = :team",
        {"wt": wt_a2, "team": team_a1},
    )
    sql_rows("DELETE FROM curie.coworker_work_types WHERE id = :id", {"id": wt_a2})
    assert sql_rows(
        "SELECT seeded_ci_work_type_id FROM curie.coworker_teams WHERE id = :team",
        {"team": team_a1},
    ) == [(None,)]

    # factory_scheduled_items_terminal_ck accepts policy_off and admission_denied, enforces parity,
    # and rejects unknown reasons.
    for new_reason in ("policy_off", "admission_denied"):
        _scheduled_item(
            agent_id=agent_a,
            key=f"accept-{new_reason}",
            terminal_reason=new_reason,
            terminal_at=STAMP,
            settled_at=STAMP,
        )
    with pytest.raises(IntegrityError):
        _scheduled_item(
            agent_id=agent_a,
            key="reject-unknown",
            terminal_reason="unknown_reason",
            terminal_at=STAMP,
            settled_at=STAMP,
        )
    with pytest.raises(IntegrityError):
        _scheduled_item(
            agent_id=agent_a,
            key="reject-null-parity",
            terminal_reason="policy_off",
            terminal_at=None,
            settled_at=STAMP,
        )

    # Keep referenced_item used and confirm no unintended FK to curie.teams exists.
    assert sql_rows("SELECT id FROM curie.work_items WHERE id = :id", {"id": referenced_item}) == [
        (referenced_item,)
    ]
    assert not constraint_exists("coworker_teams_team_id_fkey")


def test_orm_models_round_trip_against_migrated_schema(
    isolated_migration_db: IsolatedMigrationDb,
) -> None:
    isolated_migration_db.at(REV_VALIDATE)
    tenant_id = _tenant("acme-orm-tenant")
    principal_id = _principal(tenant_id, "sub-orm")
    agent_id = _agent(tenant_id, "acme-orm-bot")

    async def exercise() -> None:
        engine = create_async_engine(get_settings().database_url, poolclass=NullPool)
        try:
            async with AsyncSession(engine, expire_on_commit=False) as session:
                team_id = uuid.uuid4()
                work_type_id = uuid.uuid4()
                team = CoworkerTeam(
                    id=team_id,
                    tenant_id=tenant_id,
                    slug="acme-orm-team",
                    name="Acme ORM Team",
                    memory_scope_key=f"team:{team_id}",
                )
                session.add(team)
                await session.flush()

                session.add(
                    CoworkerTeamOwner(
                        team_id=team_id, tenant_id=tenant_id, principal_id=principal_id
                    )
                )
                session.add(
                    CoworkerTeamMember(team_id=team_id, tenant_id=tenant_id, agent_id=agent_id)
                )
                session.add(
                    CoworkerTeamScope(
                        tenant_id=tenant_id,
                        team_id=team_id,
                        resource_kind="repository",
                        provider_kind="github",
                        host="github.com",
                        external_id="101",
                        display_name="acme-corp/acme-bot",
                    )
                )
                work_type = CoworkerWorkType(
                    id=work_type_id,
                    team_id=team_id,
                    tenant_id=tenant_id,
                    slug="selected-issue",
                    name="Selected issue",
                    objective="Deliver the ticket.",
                    acceptable_result="Merged PR.",
                    admission_rule="Label match.",
                )
                session.add(work_type)
                await session.flush()

                team.seeded_selected_work_type_id = work_type_id
                session.add(
                    CoworkerWorkTypeTrigger(
                        tenant_id=tenant_id,
                        team_id=team_id,
                        work_type_id=work_type_id,
                        trigger_kind="label",
                    )
                )
                session.add(CoworkerTeamBackfillState(id=1, phase1_completed_at=STAMP))
                item = WorkItem(
                    tenant_id=tenant_id,
                    tracker_kind="github",
                    tracker_host="github.com",
                    tracker_scope_id="101",
                    tracker_issue_id="42",
                    code_host_kind="github",
                    code_host_host="github.com",
                    repository_project_id="101",
                    code_host_installation_id=202,
                    agent_id=agent_id,
                    repository_path="acme-corp/acme-bot",
                    conversation_id="conv-orm-42",
                    team_id=team_id,
                    work_type_id=work_type_id,
                    work_type_source="admitted",
                    autonomy_level_at_intake=2,
                )
                session.add(item)
                await session.commit()

                loaded_item = (
                    await session.execute(select(WorkItem).where(WorkItem.id == item.id))
                ).scalar_one()
                assert loaded_item.team_id == team_id
                assert loaded_item.work_type_id == work_type_id
                assert loaded_item.work_type_source == "admitted"
                assert loaded_item.autonomy_level_at_intake == 2

                loaded_state = (
                    await session.execute(select(CoworkerTeamBackfillState))
                ).scalar_one()
                assert loaded_state.id == 1
                assert loaded_state.phase1_completed_at == STAMP
        finally:
            await engine.dispose()

    asyncio.run(exercise())
