"""Database/application compatibility window (#2300).

The planner, serve check, expand rollback, irreversible refusal, redacted
output, and crash/retry resume are the behavior this module pins. Production
code lives in ``curie_api.schema_compat``; this file never migrates by calling
``alembic upgrade head`` from an API pod startup path.
"""

from __future__ import annotations

import asyncio
import json
import os
import shutil
import socket
import threading
import time
import uuid
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any

import asyncpg
import pytest
from _migration_support import ALEMBIC_DIR, IsolatedMigrationDb, alembic_config, sql_rows
from alembic import command
from alembic.config import Config
from alembic.script import ScriptDirectory
from curie_api import schema_compat
from curie_api.config import get_settings
from curie_api.main import create_app
from curie_api.schema_compat import (
    KIND_CONTRACT,
    KIND_EXPAND,
    KIND_IRREVERSIBLE,
    AppWindow,
    apply_upgrade,
    assert_servable,
    can_serve,
    current_revision,
    load_kinds,
    load_window,
    plan_upgrade,
    render_decision,
)
from curie_test_support.valkey import VALKEY_HOST, VALKEY_PORT, VALKEY_PW
from fastapi.testclient import TestClient
from redis import Redis
from redis.asyncio import Redis as AsyncRedis
from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine

CONTRACT = "0041"
# @spec PROTECTED-HOOK-SOURCE-2 and DEPLOY-NOTICE-RELEASE-1.
# Agent reads require deploy notifications after the published source-control ledger,
# the Agent ORM and resolver read the tenant-scope columns of 0101 (#2911), and
# factory status replies read the typed reply target columns of 0102, and
# WorkItems are keyed by their tracker issue (0103 contract, #3831), and
# channel and WorkItem reads carry the trigger label of 0105 (#4361).
# The 0108 join requires both stable reply selectors (0106) and identity links (0107).
# The join requires both start diagnostics (0123) and attachment catalogs (0130).
# The API writes the twelve-hour execution deadlines only 0136 and 0140 admit (#5067).
# @spec AGENT-ROLE-PERSISTENCE-V1-9: policy ORM reads require the 0133 column.
# @spec HTTP-APPROVAL-CONTINUITY-5: approval ORM reads require the 0137 column.
# @spec HTTP-INVOCATION-EXECUTION-21: Grid reports write the 0139 namespace kind.
# Factory base transition ORM reads require the 0144 transition table.
# The 0145 join requires both the stable deadline backport (0140) and 0144.
# The UI evidence tables and deleted-issue cancellation meet at 0148.
# @spec CONNECTOR-REQUESTER-1: agent ORM reads require the 0151 columns.
# Approval ORM reads require the 0153 dynamic approval selection columns, and
# dynamic approval answers require the 0156 answer gate. The factory Slack
# progress loop reads the 0157 thread tables. GitHub host namespaces require
# 0158; owner tuple reads require 0159; personal custody reads and the
# enrollment_fenced cause require 0160; factory CI observations require the
# 0163 table, cached facts and request delivery require the 0164 tables, and
# Slack kickoff thread origin reads require 0166.
# Owner coding profiles and tenant policies require 0165, which stays below
# this floor. Intake notice storage requires 0168, which stays below this floor.
# Requester selection columns require 0169, which stays below this floor.
# Refusal posts require 0170, which stays below this floor.
# Factory retry allowance columns require 0172, which stays below this floor.
# Factory resource gate columns require 0174, which stays below this floor.
# Publication recovery requests require 0175, which stays below this floor.
# Operator retry records require 0176.
# Enrollment inactive intake notices require 0177.
# The factory Slack progress card requires 0178.
# GitHub account link states and display labels require 0179.
# Slack account display labels require 0180.
# Guarded automatic retry dispatch times require 0182.
# Grant notices require 0183.
# Factory question rounds require 0184.
# Learned memory rules require 0185.
# The plain feedback cap requires 0186.
# The triage schema removal, a contract revision, requires 0188, the floor.
# Connector decision facts require the 0198 schema.
# Hosted connector registrations (ADR 0297 Run 2a) require the 0199 schema.
# Hosted connector peer configuration (ADR 0297 Run 6) requires the 0201 schema.
# Source-ticket provenance (ADR 0297 Run 5) requires the 0202 schema.
# Reading sealed execution input requires schema revision 0195.
# Maintenance refusal settlement requires 0197.
# The 0203 merge revision joins both chains.
# Factory autonomy policy (ADR 0299) requires 0204.
# Scheduled CI intake (ADR 0299) requires 0205.
# Addressed factory question rounds require 0209.
# Reply wire 1.5 opt-in reads require 0210.
# HTTP answer policy versioning requires 0211.
# Channel turn records require 0212.
# Co-worker teams and work types (ADR 0307) require 0213 and 0214.
# Reply wire 1.6 opt-in and the approval status outbox (ADR 0309) require 0215.
# The Linear tracker kind and text status comment ids require 0216.
# Hosted connector state token generation (ADR 0311) requires 0217.
# Publication pull request text digests require 0219.
# The 0220 merge revision joins both chains.
# Durable normalized signal occurrences (ADR 0312) require 0221.
# The latest status of a factory Slack root requires 0222, the floor.
APP_SCHEMA_MIN = "0222"
REVIEW_SCHEMA_MIN = "0063"
PREV = "0040"


def _migration_head() -> str:
    heads = ScriptDirectory.from_config(alembic_config()).get_heads()
    assert len(heads) == 1, f"expected one migration head, found {heads}"
    return heads[0]


HEAD = _migration_head()


def _exec(sql: str, params: dict[str, Any] | None = None) -> None:
    async def run() -> None:
        engine = create_async_engine(get_settings().database_url)
        try:
            async with engine.begin() as conn:
                await conn.execute(text(sql), params or {})
        finally:
            await engine.dispose()

    import asyncio

    asyncio.run(run())


def test_released_application_declares_a_machine_readable_window() -> None:
    """@spec PROTECTED-HOOK-SOURCE-2."""
    window = load_window()
    assert window.schema_min == APP_SCHEMA_MIN
    assert window.schema_head == HEAD
    assert HEAD == "0222"
    kinds = load_kinds()
    assert kinds[CONTRACT] == KIND_CONTRACT
    # 0103 drops the GitHub identity columns (ADR 0197): a contract below the floor.
    assert kinds["0103"] == KIND_CONTRACT
    assert kinds["0102"] == KIND_EXPAND
    assert kinds["0070"] == KIND_CONTRACT
    assert kinds[REVIEW_SCHEMA_MIN] == KIND_CONTRACT
    assert kinds["0162"] == KIND_EXPAND
    assert kinds["0163"] == KIND_EXPAND
    assert kinds["0164"] == KIND_EXPAND
    assert kinds["0165"] == KIND_EXPAND
    assert kinds["0166"] == KIND_EXPAND
    assert kinds["0167"] == KIND_EXPAND
    assert kinds["0168"] == KIND_EXPAND
    assert kinds["0169"] == KIND_EXPAND
    assert kinds["0170"] == KIND_EXPAND
    assert kinds["0171"] == KIND_EXPAND
    assert kinds["0172"] == KIND_EXPAND
    assert kinds["0173"] == KIND_EXPAND
    assert kinds["0174"] == KIND_EXPAND
    assert kinds["0175"] == KIND_EXPAND
    assert kinds["0176"] == KIND_EXPAND
    assert kinds["0177"] == KIND_EXPAND
    assert kinds["0178"] == KIND_EXPAND
    assert kinds["0179"] == KIND_EXPAND
    assert kinds["0180"] == KIND_EXPAND
    assert kinds["0182"] == KIND_EXPAND
    assert kinds["0183"] == KIND_EXPAND
    assert kinds["0184"] == KIND_EXPAND
    assert kinds["0185"] == KIND_EXPAND
    assert kinds["0186"] == KIND_EXPAND
    assert kinds["0188"] == KIND_CONTRACT
    assert kinds["0189"] == KIND_EXPAND
    assert kinds["0191"] == KIND_EXPAND
    assert kinds["0219"] == KIND_EXPAND
    assert kinds[PREV] == KIND_EXPAND
    assert kinds["0016"] == KIND_IRREVERSIBLE


@pytest.mark.parametrize("branch_head", ["0093", "0098"])
def test_upgrade_from_either_train_applies_the_missing_sibling_and_preserves_rows(
    isolated_migration_db: IsolatedMigrationDb, branch_head: str
) -> None:
    """A released stable database and a feature database converge at the merge."""
    isolated_migration_db.at(branch_head)
    agent_id = uuid.uuid4()
    _exec(
        "INSERT INTO curie.agents(id,name) VALUES (:id,'merge-example')",
        {"id": agent_id},
    )
    # The tracker identity contract (0103, #3831) is pending, so a rollback-safe
    # upgrade is refused and only a forward-only one converges.
    refused = apply_upgrade(
        forward_only=False, before_apply=lambda: None, alembic_config=alembic_config()
    )
    assert refused.outcome == "refused"
    assert current_revision() == branch_head
    result = apply_upgrade(
        forward_only=True, before_apply=lambda: None, alembic_config=alembic_config()
    )
    assert result.action == "apply"
    assert result.outcome == "applied"
    assert result.rollback_compatible is False
    pending = {step.revision for step in result.pending}
    if branch_head == "0093":
        assert {
            "0082",
            "0091a",
            "0092a",
            "0093a",
            "0098",
            "0099",
            "0100",
            "0101",
            "0102",
            "0103",
            "0105",
            "0106",
            "0107",
            "0108",
            "0120",
            "0121",
            "0122",
            "0123",
            "0130",
            "0131",
            "0136",
            "0132",
            "0133",
            "0137",
            "0138",
            "0139",
            "0140",
            "0141",
            "0143",
            "0144",
            "0145",
            "0146",
            "0147",
            "0148",
            "0149",
            "0151",
            "0152",
            "0153",
            "0154",
            "0156",
            "0157",
            "0158",
            "0159",
            "0160",
            "0162",
            "0163",
            "0164",
            "0165",
            "0166",
            "0167",
            "0168",
            "0169",
            "0170",
            "0171",
            "0172",
            "0173",
            "0174",
            "0175",
            "0176",
            "0177",
            "0178",
            "0179",
            "0180",
            "0182",
            "0183",
            "0184",
            "0185",
            "0186",
            "0188",
            "0189",
            "0196",
            "0191",
            "0194",
            "0195",
            "0193",
            "0197",
            "0198",
            "0199",
            "0200",
            "0201",
            "0202",
            "0203",
            "0204",
            "0205",
            "0206",
            "0207",
            "0208",
            "0209",
            "0210",
            "0211",
            "0212",
            "0213",
            "0214",
            "0215",
            "0216",
            "0217",
            "0219",
            "0220",
            "0221",
            "0222",
        } <= pending
        assert not pending & {"0091", "0092", "0093"}
    else:
        assert pending == {
            "0091",
            "0092",
            "0093",
            "0099",
            "0100",
            "0101",
            "0102",
            "0103",
            "0105",
            "0106",
            "0107",
            "0108",
            "0120",
            "0121",
            "0122",
            "0123",
            "0130",
            "0131",
            "0136",
            "0132",
            "0133",
            "0137",
            "0138",
            "0139",
            "0140",
            "0141",
            "0143",
            "0144",
            "0145",
            "0146",
            "0147",
            "0148",
            "0149",
            "0151",
            "0152",
            "0153",
            "0154",
            "0156",
            "0157",
            "0158",
            "0159",
            "0160",
            "0162",
            "0163",
            "0164",
            "0165",
            "0166",
            "0167",
            "0168",
            "0169",
            "0170",
            "0171",
            "0172",
            "0173",
            "0174",
            "0175",
            "0176",
            "0177",
            "0178",
            "0179",
            "0180",
            "0182",
            "0183",
            "0184",
            "0185",
            "0186",
            "0188",
            "0189",
            "0196",
            "0191",
            "0194",
            "0195",
            "0193",
            "0197",
            "0198",
            "0199",
            "0200",
            "0201",
            "0202",
            "0203",
            "0204",
            "0205",
            "0206",
            "0207",
            "0208",
            "0209",
            "0210",
            "0211",
            "0212",
            "0213",
            "0214",
            "0215",
            "0216",
            "0217",
            "0219",
            "0220",
            "0221",
            "0222",
        }
    assert current_revision() == "0222"
    assert sql_rows("SELECT name FROM curie.agents WHERE id=:id", {"id": agent_id}) == [
        ("merge-example",)
    ]
    columns = {
        (table, column)
        for table, column in sql_rows(
            "SELECT table_name,column_name FROM information_schema.columns "
            "WHERE table_schema='curie'"
        )
    }
    assert {
        ("execution_requests", "owner_lost_retry"),
        ("execution_requests", "start_deferrals"),
        ("factory_terminal_notices", "sync_owner"),
        ("work_items", "base_resolved_request_id"),
        ("work_items", "readmit_base_settle_until"),
        ("work_items", "base_selection_fingerprint"),
        ("work_items", "base_requested_branch"),
        ("work_items", "base_requested_source"),
        ("execution_requests", "base_settle_until"),
        ("factory_base_transitions", "ci_request_id"),
        ("remediation_nominations", "execution_code"),
        ("remediation_nominations", "approval_reason"),
        ("publication_ui_evidence", "status"),
        ("publication_ui_evidence", "candidate_tree"),
        ("publication_ui_evidence_images", "content"),
        ("publication_ui_evidence_images", "sha256"),
        ("publication_lineage_ui_evidence", "ref_commit_sha"),
        ("publication_lineage_ui_evidence", "comment_revision"),
        ("thread_publication_lineages", "published_title_sha256"),
        ("thread_publication_lineages", "published_body_sha256"),
    } <= columns


def test_planner_refuses_0041_contract_without_forward_only() -> None:
    window = AppWindow(schema_min=CONTRACT, schema_head=CONTRACT)
    kinds = {PREV: KIND_EXPAND, CONTRACT: KIND_CONTRACT}
    decision = plan_upgrade(
        current_revision=PREV,
        window=window,
        kinds=kinds,
        pending=(CONTRACT,),
        forward_only=False,
    )
    assert decision.action == "refuse"
    assert decision.rollback_compatible is False
    assert decision.pending[0].revision == CONTRACT
    assert decision.pending[0].kind == KIND_CONTRACT
    assert "forward-only" in decision.reason.lower()


def test_the_route_identity_contract_raises_the_floor_and_needs_forward_only() -> None:
    """@spec PROTECTED-HOOK-SOURCE-2.

    0070 (ADR-0168 decision 3) is a contract, as 0041 was: the app that
    stores `default` cannot serve a database whose 0024 check refuses it."""
    kinds = load_kinds()
    assert kinds["0070"] == KIND_CONTRACT
    retained_window = AppWindow(schema_min="0070", schema_head="0075")
    decision = plan_upgrade(
        current_revision="0069",
        window=retained_window,
        kinds=kinds,
        pending=("0070",),
        forward_only=False,
    )
    assert decision.action == "refuse"
    assert "0070" in decision.reason


def test_agent_reads_refuse_the_schema_before_deploy_notification_expand() -> None:
    """@spec DEPLOY-NOTICE-RELEASE-1."""
    window = load_window()
    known = set(load_kinds())
    for released in (
        "0070",
        "0071",
        "0072",
        "0073",
        "0075",
        "0076",
        "0079",
        "0080",
        "0081",
        "0082",
        "0083",
        "0084",
        "0085",
        "0086",
        "0087",
        "0088",
        "0089",
    ):
        assert can_serve(released, window, known) is False
    # The directory and connect ORM requires the new identity tables/columns.
    # Migration expand compatibility for older images does not mean this image
    # can serve an older database.
    # Factory base transition reads require the 0144 table, and the 0145 join
    # also requires the stable deadline backport (0140). The 0148 join
    # includes UI evidence and deleted-issue cancellation.
    # 0149 stores webhook provenance and a wake-key generation. Agent ORM
    # reads require the 0151 connector requester identity columns, and
    # Approval ORM reads require the 0153 approval selection columns, and
    # dynamic approval answers require the 0156 answer gate. Factory Slack
    # progress reads the 0157 tables. GitHub host namespaces require 0158,
    # execution owner reads require 0159, personal custody reads and
    # enrollment fences require 0160, factory CI observations require the 0163
    # table, cached facts and request delivery require the 0164 tables, and
    # Slack kickoff thread origin reads require 0166.
    # Owner coding profiles and tenant policies require 0165, which stays below
    # this floor. Intake notice storage requires 0168, which stays below this
    # floor. Requester selection columns require 0169, which stays below this
    # floor. Refusal posts require 0170, which stays below this floor.
    # Factory retry allowance columns require 0172, which stays below this
    # floor. Factory resource gate columns require 0174, which stays below this
    # floor. Publication recovery requests require 0175, which stays below this
    # floor. Operator retry records require 0176.
    # Enrollment inactive intake notices require 0177.
    # The factory Slack progress card requires 0178.
    # GitHub account link states and display labels require 0179.
    # Slack account display labels require 0180.
    # Guarded automatic retry dispatch times require 0182.
    # Grant notices require 0183.
    # Factory question rounds require 0184.
    # Learned memory rules require 0185.
    # The plain feedback cap requires 0186.
    # The triage schema removal, a contract revision, requires 0188, the floor.
    # Connector decision facts require the 0198 schema.
    # Hosted connector registrations (ADR 0297 Run 2a) require the 0199 schema.
    # Hosted connector peer configuration (ADR 0297 Run 6) requires the 0201 schema.
    # Source-ticket provenance (ADR 0297 Run 5) requires the 0202 schema.
    # Reading sealed execution input requires schema revision 0195.
    # Maintenance refusal settlement requires 0197.
    # The 0203 merge revision joins both chains.
    # Factory autonomy policy (ADR 0299) requires 0204.
    # Scheduled CI intake (ADR 0299) requires 0205.
    # Addressed factory question rounds require 0209.
    # Reply wire 1.5 opt-in reads require 0210.
    # HTTP answer policy versioning requires 0211.
    # Channel turn records require 0212.
    # Co-worker teams and work types (ADR 0307) require 0213 and 0214.
    # Reply wire 1.6 opt-in and the approval status outbox (ADR 0309) require 0215.
    # The Linear tracker kind and text status comment ids require 0216.
    # Hosted connector state token generation (ADR 0311) requires 0217.
    # Publication pull request text digests require 0219.
    # The 0220 merge revision joins both chains.
    # Durable normalized signal occurrences (ADR 0312) require 0221.
    # The latest status of a factory Slack root requires 0222, the floor.
    for revision in sorted(known - {"0222"}):
        assert can_serve(revision, window, known) is False
    assert can_serve("0140", window, known) is False
    assert can_serve("0141", window, known) is False
    assert can_serve("0143", window, known) is False
    assert can_serve("0144", window, known) is False
    assert can_serve("0145", window, known) is False
    assert can_serve("0146", window, known) is False
    assert can_serve("0147", window, known) is False
    assert can_serve("0148", window, known) is False
    assert can_serve("0149", window, known) is False
    assert can_serve("0151", window, known) is False
    assert can_serve("0152", window, known) is False
    assert can_serve("0153", window, known) is False
    assert can_serve("0154", window, known) is False
    assert can_serve("0156", window, known) is False
    assert can_serve("0157", window, known) is False
    assert can_serve("0158", window, known) is False
    assert can_serve("0159", window, known) is False
    assert can_serve("0160", window, known) is False
    assert can_serve("0162", window, known) is False
    assert can_serve("0163", window, known) is False
    assert can_serve("0164", window, known) is False
    assert can_serve("0165", window, known) is False
    assert can_serve("0166", window, known) is False
    assert can_serve("0167", window, known) is False
    assert can_serve("0168", window, known) is False
    assert can_serve("0169", window, known) is False
    assert can_serve("0170", window, known) is False
    assert can_serve("0171", window, known) is False
    assert can_serve("0172", window, known) is False
    assert can_serve("0173", window, known) is False
    assert can_serve("0174", window, known) is False
    assert can_serve("0175", window, known) is False
    assert can_serve("0176", window, known) is False
    assert can_serve("0177", window, known) is False
    assert can_serve("0178", window, known) is False
    assert can_serve("0179", window, known) is False
    assert can_serve("0180", window, known) is False
    assert can_serve("0182", window, known) is False
    assert can_serve("0183", window, known) is False
    assert can_serve("0184", window, known) is False
    assert can_serve("0185", window, known) is False
    assert can_serve("0186", window, known) is False
    assert can_serve("0188", window, known) is False
    assert can_serve("0189", window, known) is False
    assert can_serve("0196", window, known) is False
    assert can_serve("0191", window, known) is False
    assert can_serve("0194", window, known) is False
    assert can_serve("0195", window, known) is False
    assert can_serve("0193", window, known) is False
    assert can_serve("0197", window, known) is False
    assert can_serve("0198", window, known) is False
    assert can_serve("0199", window, known) is False
    assert can_serve("0200", window, known) is False
    assert can_serve("0201", window, known) is False
    assert can_serve("0202", window, known) is False
    assert can_serve("0203", window, known) is False
    assert can_serve("0204", window, known) is False
    assert can_serve("0205", window, known) is False
    assert can_serve("0206", window, known) is False
    assert can_serve("0208", window, known) is False
    assert can_serve("0209", window, known) is False
    assert can_serve("0210", window, known) is False
    assert can_serve("0211", window, known) is False
    assert can_serve("0212", window, known) is False
    assert can_serve("0213", window, known) is False
    assert can_serve("0214", window, known) is False
    assert can_serve("0215", window, known) is False
    assert can_serve("0216", window, known) is False
    assert can_serve("0217", window, known) is False
    assert can_serve("0219", window, known) is False
    assert can_serve("0220", window, known) is False
    assert can_serve("0221", window, known) is False
    assert can_serve("0222", window, known) is True


def test_planner_refuses_irreversible_before_mutation() -> None:
    window = AppWindow(schema_min="0017", schema_head="0017")
    kinds = {"0016": KIND_IRREVERSIBLE, "0017": KIND_EXPAND}
    decision = plan_upgrade(
        current_revision="0015",
        window=window,
        kinds=kinds,
        pending=("0016", "0017"),
        forward_only=False,
    )
    assert decision.action == "refuse"
    assert decision.rollback_compatible is False
    assert "0016" in decision.reason
    assert "forward-only" in decision.reason.lower()


def test_planner_applies_irreversible_only_with_forward_only() -> None:
    window = AppWindow(schema_min="0017", schema_head="0017")
    kinds = {"0016": KIND_IRREVERSIBLE, "0017": KIND_EXPAND}
    decision = plan_upgrade(
        current_revision="0015",
        window=window,
        kinds=kinds,
        pending=("0016", "0017"),
        forward_only=True,
    )
    assert decision.action == "apply"
    assert decision.rollback_compatible is False
    assert decision.forward_only is True


def test_empty_database_install_does_not_refuse_historical_irreversible() -> None:
    window = AppWindow(schema_min=CONTRACT, schema_head=CONTRACT)
    kinds = load_kinds()
    decision = plan_upgrade(
        current_revision=None,
        window=window,
        kinds=kinds,
        pending=(CONTRACT,),
        forward_only=False,
    )
    assert decision.action == "apply"
    assert decision.rollback_compatible is False


def test_already_at_head_is_noop() -> None:
    window = AppWindow(schema_min=CONTRACT, schema_head=HEAD)
    decision = plan_upgrade(
        current_revision=HEAD,
        window=window,
        kinds=load_kinds(),
        pending=(),
        forward_only=False,
    )
    assert decision.action == "noop"


def test_assert_servable_refuses_below_min(isolated_migration_db: IsolatedMigrationDb) -> None:
    import asyncio

    cfg = alembic_config()
    isolated_migration_db.at(PREV)
    with pytest.raises(RuntimeError, match="below application min"):
        asyncio.run(assert_servable())
    command.upgrade(cfg, HEAD)
    asyncio.run(assert_servable())


def _prepare_schema_startup(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("GITHUB_REVIEW_INGRESS_ENABLED", "false")
    monkeypatch.setenv("RESUME_RECONCILER_ENABLED", "false")
    monkeypatch.setenv("APPROVAL_SWEEP_INTERVAL_S", "0")
    monkeypatch.setenv("DEAD_LETTER_WATCH_INTERVAL_S", "0")
    monkeypatch.setenv("COMMIT_POLL_INTERVAL_S", "0")
    monkeypatch.setenv("OTEL_SDK_DISABLED", "true")
    monkeypatch.setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "")
    get_settings.cache_clear()


@pytest.mark.parametrize("revision", ("0041", "0042", "0044", "0067"))
def test_api_lifespan_refuses_schema_missing_required_consumers(
    isolated_migration_db: IsolatedMigrationDb,
    monkeypatch: pytest.MonkeyPatch,
    revision: str,
) -> None:
    isolated_migration_db.at(revision)
    _prepare_schema_startup(monkeypatch)
    try:
        with pytest.raises(RuntimeError, match="below application min"):
            with TestClient(create_app()) as client:
                client.get("/health")
    finally:
        get_settings.cache_clear()


def test_api_lifespan_serves_current_schema_head(
    isolated_migration_db: IsolatedMigrationDb,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    isolated_migration_db.at(HEAD)
    _prepare_schema_startup(monkeypatch)
    try:
        with TestClient(create_app()) as client:
            response = client.get("/health")
        assert response.status_code == 200
        assert response.json() == {"status": "ok"}
    finally:
        get_settings.cache_clear()


def test_adapter_0045_upgrade_preserves_principal_subject_through_work_items_and_dispatch(
    isolated_migration_db: IsolatedMigrationDb,
) -> None:
    """The stable adapter schema upgrades into the candidate WorkItems train."""
    cfg = alembic_config()
    isolated_migration_db.at("0045")
    assert current_revision() == "0045"

    approval_id = uuid.uuid4()
    audit_id = uuid.uuid4()
    _exec(
        "INSERT INTO curie.approvals (id, conversation_id, author, summary, "
        "reply_kind, reply_channel, reply_placeholder, dedupe_key, status) "
        "VALUES (:id, :conversation_id, :author, :summary, :reply_kind, "
        ":reply_channel, :reply_placeholder, :dedupe_key, 'pending')",
        {
            "id": approval_id,
            "conversation_id": "th-stable-0045-upgrade",
            "author": "U0EXAMPLE1",
            "summary": "seeded adapter audit",
            "reply_kind": "slack",
            "reply_channel": "C0EXAMPLE1",
            "reply_placeholder": None,
            "dedupe_key": uuid.uuid4().hex,
        },
    )
    _exec(
        "INSERT INTO curie.approval_audit_entries "
        "(id, approval_id, action, actor, decision, authorizer, authorized, "
        "principal_kind, principal_subject, authenticated) "
        "VALUES (:id, :approval_id, 'resolved', 'U0EXAMPLE1', 'approved', "
        "'ExplicitUserListAuthorizer', true, 'adapter', :principal_subject, true)",
        {
            "id": audit_id,
            "approval_id": approval_id,
            "principal_subject": "mail-adapter",
        },
    )

    command.upgrade(cfg, "head")
    # Head moves as expand-only revisions land. The assertions below are what
    # must survive that move: the adapter audit row and the work-item columns.
    assert current_revision() == HEAD
    assert sql_rows(
        "SELECT principal_kind, principal_subject "
        "FROM curie.approval_audit_entries WHERE id = :id",
        {"id": audit_id},
    ) == [("adapter", "mail-adapter")]
    assert sql_rows(
        "SELECT to_regclass('curie.work_items')::text, "
        "to_regclass('curie.execution_requests')::text"
    ) == [("curie.work_items", "curie.execution_requests")]
    assert sql_rows(
        "SELECT column_name FROM information_schema.columns "
        "WHERE table_schema = 'curie' AND table_name = 'execution_requests' "
        "AND column_name IN ('dispatch_generation', 'dispatch_owner') "
        "ORDER BY column_name"
    ) == [("dispatch_generation",), ("dispatch_owner",)]


def test_n_minus_one_can_serve_an_unknown_newer_expand() -> None:
    future_expand = "future-expand"
    window = AppWindow(schema_min=CONTRACT, schema_head=HEAD)
    known = {HEAD, CONTRACT, PREV}
    assert can_serve(future_expand, window, known) is True
    assert can_serve(HEAD, window, known) is True
    assert can_serve(CONTRACT, window, known) is True
    assert can_serve(PREV, window, known) is False
    assert can_serve(None, window, known) is False


@pytest.mark.parametrize("future_expand", ("0042", "0043", "0044", "0045"))
def test_0041_image_accepts_review_schema_expands_it_does_not_know(
    future_expand: str,
) -> None:
    window = AppWindow(schema_min=CONTRACT, schema_head=CONTRACT)
    known = {CONTRACT, PREV}
    assert can_serve(future_expand, window, known) is True
    assert can_serve(CONTRACT, window, known) is True
    assert can_serve(PREV, window, known) is False
    assert can_serve(None, window, known) is False


def test_decision_json_is_redacted() -> None:
    window = AppWindow(schema_min=CONTRACT, schema_head=CONTRACT)
    decision = plan_upgrade(
        current_revision=PREV,
        window=window,
        kinds={CONTRACT: KIND_CONTRACT},
        pending=(CONTRACT,),
        forward_only=True,
    )
    payload = json.dumps(render_decision(decision))
    lowered = payload.lower()
    assert "postgresql" not in lowered
    assert "password" not in lowered
    assert "database_url" not in lowered
    assert PREV in payload
    assert CONTRACT in payload


def test_0041_contract_requires_forward_only_and_closes_n_minus_one_window(
    isolated_migration_db: IsolatedMigrationDb,
) -> None:
    """0041 cannot run while N-1 remains eligible to serve the database."""
    cfg = alembic_config()
    isolated_migration_db.at(PREV)
    assert current_revision() == PREV

    approval_id = uuid.uuid4()
    _exec(
        "INSERT INTO curie.approvals (id, conversation_id, author, summary, "
        "reply_kind, reply_channel, reply_placeholder, dedupe_key, status) "
        "VALUES (:id, :conversation_id, :author, :summary, :reply_kind, "
        ":reply_channel, :reply_placeholder, :dedupe_key, 'pending')",
        {
            "id": approval_id,
            "conversation_id": "th-compat-2300",
            "author": "U1",
            "summary": "seeded before contract",
            "reply_kind": "slack",
            "reply_channel": "C0EXAMPLE1",
            "reply_placeholder": None,
            "dedupe_key": uuid.uuid4().hex,
        },
    )

    refused = apply_upgrade(
        forward_only=False, before_apply=lambda: None, alembic_config=cfg
    )
    assert refused.action == "refuse"
    assert refused.outcome == "refused"
    assert refused.rollback_compatible is False
    assert refused.pending[0].kind == KIND_CONTRACT
    assert current_revision() == PREV

    outcome = apply_upgrade(
        forward_only=True, before_apply=lambda: None, alembic_config=cfg
    )
    assert outcome.action == "apply"
    assert outcome.outcome == "applied"
    assert outcome.rollback_compatible is False
    assert outcome.forward_only is True
    assert current_revision() == HEAD

    rows = sql_rows(
        "SELECT summary FROM curie.approvals WHERE id = :id",
        {"id": approval_id},
    )
    assert rows == [("seeded before contract",)]

    # The contract migration preserves rows, but its new schema is N-only.
    col = sql_rows("SELECT outcome_history_ready_at FROM curie.publications LIMIT 0")
    assert col == []
    pubs = sql_rows(
        "SELECT column_name FROM information_schema.columns "
        "WHERE table_schema = 'curie' AND table_name = 'publications' "
        "AND column_name = 'outcome_history_ready_at'"
    )
    assert pubs, "0041 contract column must exist after upgrade"

    # Red-on-revert: the current image still closes the application rollback window.
    n = load_window()
    assert n.schema_min == APP_SCHEMA_MIN
    assert n.schema_head == HEAD
    assert can_serve(PREV, n, {PREV, CONTRACT, HEAD}) is False


def test_crash_retry_does_not_double_apply(
    isolated_migration_db: IsolatedMigrationDb, tmp_path: Path
) -> None:
    """Two pending expands: first lands, second raises, retry resumes.

    Alembic's version table is the durable phase boundary. The first
    revision must not run again; the unique insert in the second must
    land once.
    """
    isolated_migration_db.at(HEAD)
    _exec(
        "CREATE TABLE curie.compat_probe ("
        "rev text primary key, "
        "applied_at timestamptz not null default now())"
    )

    # Synthetic names cannot collide with future production migration numbers.
    alembic_copy = tmp_path / "alembic"
    shutil.copytree(ALEMBIC_DIR, alembic_copy)
    versions = alembic_copy / "versions"
    (versions / "compat_probe_first_compat_first.py").write_text(
        f'''
revision = "compat_probe_first"
down_revision = {HEAD!r}

def upgrade():
    from alembic import op
    op.execute(
        "INSERT INTO curie.compat_probe (rev) VALUES ('compat_probe_first')"
    )

def downgrade():
    from alembic import op
    op.execute("DELETE FROM curie.compat_probe WHERE rev = 'compat_probe_first'")
'''
    )
    (versions / "compat_probe_second_compat_second.py").write_text(
        '''
import os
revision = "compat_probe_second"
down_revision = "compat_probe_first"

def upgrade():
    from alembic import op
    if os.environ.get("CURIE_COMPAT_PROBE_CRASH") == "1":
        raise RuntimeError("injected crash after compat_probe_first")
    op.execute(
        "INSERT INTO curie.compat_probe (rev) VALUES ('compat_probe_second')"
    )

def downgrade():
    from alembic import op
    op.execute("DELETE FROM curie.compat_probe WHERE rev = 'compat_probe_second'")
'''
    )
    probe_cfg = Config()
    probe_cfg.set_main_option("script_location", str(alembic_copy))

    os.environ["CURIE_COMPAT_PROBE_CRASH"] = "1"
    try:
        with pytest.raises(RuntimeError, match="injected crash"):
            apply_upgrade(
                forward_only=False,
                before_apply=lambda: None,
                alembic_config=probe_cfg,
                window=AppWindow(schema_min=HEAD, schema_head="compat_probe_second"),
                kinds={
                    **load_kinds(),
                    "compat_probe_first": KIND_EXPAND,
                    "compat_probe_second": KIND_EXPAND,
                },
            )
    finally:
        os.environ.pop("CURIE_COMPAT_PROBE_CRASH", None)

    assert current_revision() == "compat_probe_first"
    rows = sql_rows("SELECT rev FROM curie.compat_probe ORDER BY rev")
    assert [r[0] for r in rows] == ["compat_probe_first"]

    outcome = apply_upgrade(
        forward_only=False,
        before_apply=lambda: None,
        alembic_config=probe_cfg,
        window=AppWindow(schema_min=HEAD, schema_head="compat_probe_second"),
        kinds={
            **load_kinds(),
            "compat_probe_first": KIND_EXPAND,
            "compat_probe_second": KIND_EXPAND,
        },
    )
    assert outcome.outcome == "applied"
    assert current_revision() == "compat_probe_second"
    rows = sql_rows("SELECT rev FROM curie.compat_probe ORDER BY rev")
    assert [r[0] for r in rows] == ["compat_probe_first", "compat_probe_second"]

    again = apply_upgrade(
        forward_only=False,
        before_apply=lambda: None,
        alembic_config=probe_cfg,
        window=AppWindow(schema_min=HEAD, schema_head="compat_probe_second"),
        kinds={
            **load_kinds(),
            "compat_probe_first": KIND_EXPAND,
            "compat_probe_second": KIND_EXPAND,
        },
    )
    assert again.action == "noop"
    rows = sql_rows("SELECT rev FROM curie.compat_probe ORDER BY rev")
    assert [r[0] for r in rows] == ["compat_probe_first", "compat_probe_second"]


_PAUSE_TEST_LEASE_S = 3.0
_PAUSE_TEST_INTERVAL_S = 1.0


@pytest.fixture
def pause_config(monkeypatch: pytest.MonkeyPatch, valkey: Redis) -> Iterator[dict[str, str]]:
    """Compress the real renewal clocks without replacing time or a store."""
    prefix = f"test:pause-migrate:{uuid.uuid4().hex}"
    settings = {
        "VALKEY_HOST": VALKEY_HOST,
        "VALKEY_PORT": str(VALKEY_PORT),
        "VALKEY_PASSWORD": VALKEY_PW,
        "VALKEY_TLS": "false",
        "CURIE_INSTALLATION_ID": "acme-test",
        "CURIE_UPGRADE_REVISION": "17",
        "CURIE_UPGRADE_LEGACY_QUIESCE": "false",
        "KEY_PREFIX": prefix,
    }
    monkeypatch.delenv("VALKEY_URL", raising=False)
    for name, value in settings.items():
        monkeypatch.setenv(name, value)
    monkeypatch.setattr(schema_compat, "PAUSE_LEASE_S", _PAUSE_TEST_LEASE_S)
    monkeypatch.setattr(schema_compat, "PAUSE_RENEW_INTERVAL_S", _PAUSE_TEST_INTERVAL_S)
    get_settings.cache_clear()
    keys = {
        "authoritative": f"{prefix}:upgrade:quiesce:acme-test",
        "legacy": f"{prefix}:upgrade:quiesce",
    }
    try:
        yield keys
    finally:
        valkey.delete(*keys.values())
        get_settings.cache_clear()


def _pause_probe(
    db: IsolatedMigrationDb,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    *,
    kind: str = KIND_EXPAND,
    noop: bool = False,
) -> tuple[threading.Event, threading.Event]:
    """Drive the real CLI planner and a real, deliberately slow Alembic effect."""
    db.at(HEAD)
    copy = tmp_path / "pause-alembic"
    shutil.copytree(ALEMBIC_DIR, copy)
    (copy / "versions" / "compat_pause_probe_probe.py").write_text(
        f'''
revision = "compat_pause_probe"
down_revision = {HEAD!r}

def upgrade():
    from alembic import op
    op.execute("SELECT pg_sleep(4.5)")
    op.execute("CREATE TABLE curie.compat_pause_probe (value integer primary key)")
    op.execute("INSERT INTO curie.compat_pause_probe (value) VALUES (17)")

def downgrade():
    from alembic import op
    op.execute("DROP TABLE curie.compat_pause_probe")
'''
    )
    cfg = Config()
    cfg.set_main_option("script_location", str(copy))
    original_apply = schema_compat.apply_upgrade

    def apply(*, forward_only: bool, before_apply: Callable[[], None]) -> Any:
        return original_apply(
            forward_only=forward_only,
            before_apply=before_apply,
            alembic_config=cfg,
            window=AppWindow(schema_min=HEAD, schema_head=HEAD if noop else "compat_pause_probe"),
            kinds={**load_kinds(), "compat_pause_probe": kind},
        )

    started = threading.Event()
    finished = threading.Event()
    original_upgrade = command.upgrade

    def upgrade(*args: Any, **kwargs: Any) -> Any:
        started.set()
        try:
            return original_upgrade(*args, **kwargs)
        finally:
            finished.set()

    monkeypatch.setattr(schema_compat, "apply_upgrade", apply)
    monkeypatch.setattr(command, "upgrade", upgrade)
    return started, finished


def _capture_pause_client(
    monkeypatch: pytest.MonkeyPatch,
    action: Callable[[AsyncRedis], Any],
) -> list[asyncio.Task[Any]]:
    """Observe the actual Redis factory; every command uses a real connection."""
    original = AsyncRedis.from_url
    tasks: list[asyncio.Task[Any]] = []

    def from_url(cls: type[AsyncRedis], url: str, **kwargs: Any) -> AsyncRedis:
        client = original(url, **kwargs)
        tasks.append(asyncio.create_task(action(client)))
        return client

    monkeypatch.setattr(AsyncRedis, "from_url", classmethod(from_url))
    return tasks


async def _repoint_pause_client(client: AsyncRedis, host: str, port: int) -> None:
    # The installed redis-py pool reset clears cached connections after disconnect.
    # Source: https://redis.readthedocs.io/en/stable/_modules/redis/asyncio/connection.html
    await client.connection_pool.disconnect()
    client.connection_pool.connection_kwargs["host"] = host
    client.connection_pool.connection_kwargs["port"] = port
    client.connection_pool.reset()


def _observe_pause_renewals(
    monkeypatch: pytest.MonkeyPatch,
    boundary: tuple[threading.Event, threading.Event] | None,
) -> dict[str, Any]:
    """Record real Lua results, transport errors and independent expiry."""
    observed: dict[str, Any] = {
        "renewed": [],
        "during_apply": [],
        "errors": [],
        "inflight": False,
        "expired": [],
        "transport_failed": asyncio.Event(),
        "deadline_expired": asyncio.Event(),
    }
    original_renew = schema_compat.renew_pause
    original_lose = schema_compat._PauseAuthority.lose

    async def renew(*args: Any, **kwargs: Any) -> Any:
        observed["inflight"] = True
        try:
            result = await original_renew(*args, **kwargs)
        except asyncio.CancelledError:
            observed["errors"].append("CancelledError")
            raise
        except Exception as error:
            observed["errors"].append(type(error).__name__)
            observed["transport_failed"].set()
            raise
        else:
            if result == "renewed":
                observed["renewed"].append(time.monotonic())
                if boundary and boundary[0].is_set() and not boundary[1].is_set():
                    observed["during_apply"].append(time.monotonic())
            return result
        finally:
            observed["inflight"] = False

    def lose(authority: Any, reason: str) -> None:
        if reason == "expired":
            observed["expired"].append((time.monotonic(), observed["inflight"]))
            observed["deadline_expired"].set()
        original_lose(authority, reason)

    monkeypatch.setattr(schema_compat, "renew_pause", renew)
    monkeypatch.setattr(schema_compat._PauseAuthority, "lose", lose)
    return observed


def test_upgrade_renews_before_the_first_unreachable_postgres_probe_and_while_waiting(
    pause_config: dict[str, str],
    monkeypatch: pytest.MonkeyPatch,
    valkey: Redis,
) -> None:
    key = pause_config["authoritative"]
    raw = '{"revision":17,"since":"retained"}'
    valkey.set(key, raw, px=30_000)
    renewals = _observe_pause_renewals(monkeypatch, None)
    observed: list[int] = []
    original = asyncpg.connect

    async def connect(*args: Any, **kwargs: Any) -> Any:
        observed.append(len(renewals["renewed"]))
        return await original(*args, **kwargs)

    monkeypatch.setattr(asyncpg, "connect", connect)
    monkeypatch.setattr(schema_compat, "POSTGRES_ATTEMPTS", 3)
    monkeypatch.setattr(schema_compat, "POSTGRES_RETRY_S", _PAUSE_TEST_INTERVAL_S * 1.25)
    with socket.socket() as unreachable:
        unreachable.bind(("127.0.0.1", 0))
        monkeypatch.setenv(
            "DATABASE_URL",
            "postgresql+asyncpg://postgres:EXAMPLE_NOT_A_SECRET@127.0.0.1:"
            f"{unreachable.getsockname()[1]}/postgres",
        )
        get_settings.cache_clear()
        assert schema_compat.main(["upgrade"]) == 1
    assert len(observed) == 3
    assert observed[0] >= 1, "a real same-revision renewal must precede the first probe"
    assert observed[1] > observed[0] and observed[2] > observed[1], observed
    assert valkey.get(key) == raw


@pytest.mark.parametrize("raw", (None, '{"revision":18}', "not-json"))
def test_upgrade_refuses_absent_or_foreign_before_any_postgres_probe(
    isolated_migration_db: IsolatedMigrationDb,
    pause_config: dict[str, str],
    monkeypatch: pytest.MonkeyPatch,
    valkey: Redis,
    raw: str | None,
) -> None:
    isolated_migration_db.at(HEAD)
    key = pause_config["authoritative"]
    if raw is not None:
        valkey.set(key, raw, px=30_000)
    probes: list[object] = []
    original = asyncpg.connect

    async def connect(*args: Any, **kwargs: Any) -> Any:
        probes.append(object())
        return await original(*args, **kwargs)

    monkeypatch.setattr(asyncpg, "connect", connect)
    assert schema_compat.main(["upgrade"]) == 1
    assert not probes
    assert valkey.get(key) == raw
    assert current_revision() == HEAD


def test_upgrade_keeps_renewing_during_real_apply(
    isolated_migration_db: IsolatedMigrationDb,
    pause_config: dict[str, str],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    valkey: Redis,
) -> None:
    boundary = _pause_probe(isolated_migration_db, tmp_path, monkeypatch)
    renewals = _observe_pause_renewals(monkeypatch, boundary)
    key = pause_config["authoritative"]
    valkey.set(key, '{"revision":17}', px=30_000)
    assert schema_compat.main(["upgrade"]) == 0
    assert current_revision() == "compat_pause_probe"
    assert sql_rows("SELECT value FROM curie.compat_pause_probe") == [(17,)]
    assert len(renewals["during_apply"]) >= 2, (
        "real renewal must continue during the 4.5-second apply"
    )


def test_upgrade_losing_authority_during_started_apply_joins_the_real_effect(
    isolated_migration_db: IsolatedMigrationDb,
    pause_config: dict[str, str],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    valkey: Redis,
) -> None:
    started, _finished = _pause_probe(isolated_migration_db, tmp_path, monkeypatch)
    key = pause_config["authoritative"]
    valkey.set(key, '{"revision":17}', px=30_000)

    async def replace_authority(_client: AsyncRedis) -> None:
        while not started.is_set():
            await asyncio.sleep(0.01)
        valkey.set(key, '{"revision":18}', px=30_000)

    tasks = _capture_pause_client(monkeypatch, replace_authority)
    assert schema_compat.main(["upgrade"]) == 1
    assert tasks and tasks[0].done() and tasks[0].exception() is None
    assert current_revision() == "compat_pause_probe"
    assert sql_rows("SELECT value FROM curie.compat_pause_probe") == [(17,)]
    assert valkey.get(key) == '{"revision":18}'


@pytest.mark.parametrize("outcome", ("apply", "noop", "refuse"))
@pytest.mark.parametrize("lose_authority", (False, True))
def test_upgrade_checks_authority_after_planning_and_before_apply(
    isolated_migration_db: IsolatedMigrationDb,
    pause_config: dict[str, str],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    valkey: Redis,
    outcome: str,
    lose_authority: bool,
) -> None:
    started, _finished = _pause_probe(
        isolated_migration_db,
        tmp_path,
        monkeypatch,
        kind=KIND_CONTRACT if outcome == "refuse" else KIND_EXPAND,
        noop=outcome == "noop",
    )
    key = pause_config["authoritative"]
    valkey.set(key, '{"revision":17}', px=30_000)
    if lose_authority:
        original = schema_compat.current_revision

        def revision() -> str | None:
            actual = original()
            valkey.set(key, '{"revision":18}', px=30_000)
            time.sleep(_PAUSE_TEST_LEASE_S)  # The real loop observes foreign authority.
            return actual

        monkeypatch.setattr(schema_compat, "current_revision", revision)
    expected = 1 if lose_authority else 2 if outcome == "refuse" else 0
    assert schema_compat.main(["upgrade"]) == expected
    applied = outcome == "apply" and not lose_authority
    assert started.is_set() is applied
    assert current_revision() == ("compat_pause_probe" if applied else HEAD)
    assert sql_rows("SELECT to_regclass('curie.compat_pause_probe') IS NOT NULL") == [(applied,)]


@pytest.mark.parametrize("recover", (False, True))
def test_initial_real_valkey_connection_failure_never_grants_permission_to_probe(
    isolated_migration_db: IsolatedMigrationDb,
    pause_config: dict[str, str],
    monkeypatch: pytest.MonkeyPatch,
    valkey: Redis,
    recover: bool,
) -> None:
    isolated_migration_db.at(HEAD)
    renewals = _observe_pause_renewals(monkeypatch, None)
    key = pause_config["authoritative"]
    valkey.set(key, '{"revision":17}', px=30_000)
    recovered = False
    recovery_tasks: list[asyncio.Task[None]] = []
    probes: list[bool] = []
    original_connect = asyncpg.connect

    async def connect(*args: Any, **kwargs: Any) -> Any:
        probes.append(recovered)
        return await original_connect(*args, **kwargs)

    monkeypatch.setattr(asyncpg, "connect", connect)
    with socket.socket() as unreachable:
        unreachable.bind(("127.0.0.1", 0))
        original_factory = AsyncRedis.from_url

        def from_url(cls: type[AsyncRedis], url: str, **kwargs: Any) -> AsyncRedis:
            client = original_factory(url, **kwargs)
            client.connection_pool.connection_kwargs["host"] = unreachable.getsockname()[0]
            client.connection_pool.connection_kwargs["port"] = unreachable.getsockname()[1]

            async def restore() -> None:
                nonlocal recovered
                await asyncio.sleep(0.05)
                await _repoint_pause_client(client, VALKEY_HOST, VALKEY_PORT)
                recovered = True

            if recover:
                recovery_tasks.append(asyncio.create_task(restore()))
            return client

        monkeypatch.setattr(AsyncRedis, "from_url", classmethod(from_url))
        assert schema_compat.main(["upgrade"]) == (0 if recover else 1)
    assert all(probes), "an initial transport exception is never confirmed pause ownership"
    assert bool(probes) is recover
    if recover:
        assert len(recovery_tasks) == 1
        assert recovery_tasks[0].done() and recovery_tasks[0].exception() is None
    assert renewals["errors"], "the initial real connection attempt must actually fail"
    assert current_revision() == HEAD


@pytest.mark.parametrize("mode", ("recover", "expire", "late_recover", "stall"))
def test_real_valkey_transport_failure_respects_the_last_confirmation_deadline(
    isolated_migration_db: IsolatedMigrationDb,
    pause_config: dict[str, str],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    valkey: Redis,
    mode: str,
) -> None:
    boundary = _pause_probe(isolated_migration_db, tmp_path, monkeypatch)
    started, _finished = boundary
    renewals = _observe_pause_renewals(monkeypatch, boundary)
    key = pause_config["authoritative"]
    valkey.set(key, '{"revision":17}', px=30_000)
    interrupted = False
    with socket.socket() as outage:
        outage.bind(("127.0.0.1", 0))
        if mode == "stall":
            outage.listen()  # Real TCP connects, but no process answers the RESP request.

        async def interrupt(client: AsyncRedis) -> None:
            nonlocal interrupted
            while not started.is_set():
                await asyncio.sleep(0.01)
            # Begin at a real confirmation after apply starts, so planning and
            # host scheduling cannot consume this test's outage budget.
            count = len(renewals["renewed"])
            while len(renewals["renewed"]) == count:
                await asyncio.sleep(0.01)
            if mode == "stall":
                client.connection_pool.connection_kwargs["socket_timeout"] = 15
            await _repoint_pause_client(client, *outage.getsockname())
            interrupted = True
            if mode == "recover":
                await renewals["transport_failed"].wait()
                await asyncio.sleep(_PAUSE_TEST_INTERVAL_S / 10)
                await _repoint_pause_client(client, VALKEY_HOST, VALKEY_PORT)
            elif mode == "late_recover":
                await renewals["deadline_expired"].wait()
                await _repoint_pause_client(client, VALKEY_HOST, VALKEY_PORT)

        tasks = _capture_pause_client(monkeypatch, interrupt)
        assert schema_compat.main(["upgrade"]) == (0 if mode == "recover" else 1)
    assert interrupted and tasks and tasks[0].done() and tasks[0].exception() is None
    if mode == "recover":
        assert renewals["errors"], "the successful neighbor must contain a real transport failure"
        assert not renewals["expired"]
    else:
        assert renewals["expired"], "unconfirmed authority must expire independently of apply"
    if mode == "stall":
        assert any(inflight for _, inflight in renewals["expired"])
        assert "CancelledError" in renewals["errors"]
        assert "TimeoutError" not in renewals["errors"], (
            "expiry must precede the stalled read timeout"
        )
    assert current_revision() == "compat_pause_probe"
    assert sql_rows("SELECT value FROM curie.compat_pause_probe") == [(17,)]


def test_moved_postgres_wait_preserves_safe_periodic_diagnostics_and_attempt_bound(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    assert schema_compat.POSTGRES_ATTEMPTS == 60
    assert schema_compat.POSTGRES_RETRY_S == 2
    assert schema_compat.POSTGRES_CONNECT_TIMEOUT_S == 2
    assert schema_compat.PAUSE_RENEW_INTERVAL_S == 100
    attempts: list[dict[str, Any]] = []
    original = asyncpg.connect

    async def connect(*args: Any, **kwargs: Any) -> Any:
        attempts.append(kwargs)
        return await original(*args, **kwargs)

    monkeypatch.setattr(asyncpg, "connect", connect)
    monkeypatch.setattr(schema_compat, "POSTGRES_RETRY_S", 0.001)
    with socket.socket() as unreachable:
        unreachable.bind(("127.0.0.1", 0))
        monkeypatch.setenv(
            "DATABASE_URL",
            "postgresql+asyncpg://postgres:EXAMPLE_NOT_A_SECRET@127.0.0.1:"
            f"{unreachable.getsockname()[1]}/postgres",
        )
        get_settings.cache_clear()
        assert asyncio.run(schema_compat.wait_for_postgres()) == 1
    output = capsys.readouterr()
    lines = (output.out + output.err).splitlines()
    error_class = "ConnectionRefusedError"
    assert lines == [f"Waiting for Postgres readiness; probe error class: {error_class}"] + [
        f"Still waiting for Postgres readiness after {n} of 60 attempts; "
        f"probe error class: {error_class}"
        for n in (10, 20, 30, 40, 50)
    ] + [
        "Postgres unavailable after 60 readiness attempts; "
        f"final probe error class: {error_class}"
    ]
    assert len(attempts) == 60
    assert all(item["timeout"] == 2 for item in attempts)
    assert "EXAMPLE_NOT_A_SECRET" not in output.out + output.err
    assert "postgresql" not in output.out + output.err
    get_settings.cache_clear()


def test_moved_postgres_wait_extracts_ssl_without_forwarding_it_as_a_server_setting(
    isolated_migration_db: IsolatedMigrationDb, monkeypatch: pytest.MonkeyPatch
) -> None:
    isolated_migration_db.at(HEAD)
    original = asyncpg.connect
    observed: list[tuple[str, dict[str, Any]]] = []

    async def connect(dsn: str, **kwargs: Any) -> Any:
        observed.append((dsn, kwargs))
        return await original(dsn, **kwargs)

    monkeypatch.setattr(asyncpg, "connect", connect)
    url = get_settings().database_url
    monkeypatch.setenv("DATABASE_URL", url + ("&" if "?" in url else "?") + "ssl=disable")
    get_settings.cache_clear()
    try:
        assert asyncio.run(schema_compat.wait_for_postgres()) == 0
        assert len(observed) == 1
        dsn, kwargs = observed[0]
        assert "postgresql+asyncpg" not in dsn
        assert "ssl=" not in dsn
        assert kwargs == {"timeout": 2, "ssl": "disable"}
    finally:
        get_settings.cache_clear()


@pytest.mark.parametrize("deleted_rows", [False, True])
def test_deleted_issue_migration_refuses_to_discard_cancellation_records(
    isolated_migration_db: IsolatedMigrationDb, deleted_rows: bool
) -> None:
    isolated_migration_db.at("0145")
    original_shape = sql_rows(
        "SELECT pg_get_constraintdef(oid) FROM pg_constraint "
        "WHERE conrelid = 'curie.execution_requests'::regclass "
        "AND conname = 'execution_requests_state_shape_ck'"
    )
    command.upgrade(alembic_config(), "0147")
    if deleted_rows:

        agent_id, item_id, request_id = uuid.uuid4(), uuid.uuid4(), uuid.uuid4()
        _exec(
            "INSERT INTO curie.agents (id, name) VALUES (:id, 'acme-deleted-issue')",
            {"id": agent_id},
        )
        _exec(
            "INSERT INTO curie.work_items (id, tracker_kind, tracker_host, tracker_scope_id, "
            "tracker_issue_id, code_host_kind, code_host_host, repository_project_id, "
            "code_host_installation_id, agent_id, repository_path, conversation_id) "
            "VALUES (:id, 'github', 'github.com', '101', '2573', 'github', 'github.com', "
            "'101', 202, :agent, 'acme-corp/acme-bot', 'acme-deleted-issue')",
            {"id": item_id, "agent": agent_id},
        )
        _exec(
            "INSERT INTO curie.execution_requests "
            "(id, work_item_id, sequence, status, wait_deadline, terminal_at, terminal_cause) "
            "VALUES (:id, :item, 1, 'cancelled', clock_timestamp() + interval '1 hour', "
            "clock_timestamp(), 'issue_deleted')",
            {"id": request_id, "item": item_id},
        )
        assert sql_rows(
            "SELECT terminal_cause FROM curie.execution_requests WHERE id = :id",
            {"id": request_id},
        ) == [("issue_deleted",)]
        with pytest.raises(RuntimeError, match="cannot downgrade"):
            command.downgrade(alembic_config(), "0145")
        assert current_revision() == "0147"
    else:
        command.downgrade(alembic_config(), "0145")
        assert current_revision() == "0145"
        assert (
            sql_rows(
                "SELECT pg_get_constraintdef(oid) FROM pg_constraint "
                "WHERE conrelid = 'curie.execution_requests'::regclass "
                "AND conname = 'execution_requests_state_shape_ck'"
            )
            == original_shape
        )


@pytest.mark.parametrize("missing", [False, True])
def test_deleted_issue_migration_refuses_an_unrecognized_state_shape(
    isolated_migration_db: IsolatedMigrationDb, missing: bool
) -> None:
    isolated_migration_db.at("0145")
    _exec("ALTER TABLE curie.execution_requests DROP CONSTRAINT execution_requests_state_shape_ck")
    if not missing:
        _exec(
            "ALTER TABLE curie.execution_requests "
            "ADD CONSTRAINT execution_requests_state_shape_ck CHECK (true)"
        )
    with pytest.raises(RuntimeError, match="state shape"):
        command.upgrade(alembic_config(), "0147")
    assert current_revision() == "0145"


def test_upgrade_runs_phase1_on_applied_and_already_at_head_and_skips_on_refused(
    isolated_migration_db: IsolatedMigrationDb,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    from curie_api import coworker_backfill
    from curie_api.coworker_backfill import Phase1Result

    for name in schema_compat._PAUSE_ENV:
        monkeypatch.delenv(name, raising=False)

    isolated_migration_db.at(HEAD)
    command.downgrade(alembic_config(), "0212")
    agent_id = uuid.uuid4()
    _exec(
        "INSERT INTO curie.agents (id, name) VALUES (:id, 'acme-upgrade-phase1')",
        {"id": agent_id},
    )
    _exec(
        "INSERT INTO curie.agent_channels (id, agent_id, kind, address) "
        "VALUES (:cid, :id, 'github', 'acme-corp/acme-upgrade')",
        {"cid": uuid.uuid4(), "id": agent_id},
    )
    _exec(
        "INSERT INTO curie.factory_autonomy_policies (agent_id, default_level, version) "
        "VALUES (:id, 3, 4)",
        {"id": agent_id},
    )
    calls: list[str] = []
    real_phase1 = coworker_backfill.backfill_agents_phase1

    async def observe_phase1(sessions: Any) -> Phase1Result:
        calls.append("called")
        return await real_phase1(sessions)

    monkeypatch.setattr(coworker_backfill, "backfill_agents_phase1", observe_phase1)

    assert schema_compat.main(["upgrade"]) == 0
    assert current_revision() == HEAD
    assert len(calls) == 1
    out = capsys.readouterr()
    assert json.loads(out.out.strip().splitlines()[-1])["outcome"] == "applied"
    assert sql_rows(
        "SELECT phase1_completed_at IS NOT NULL FROM curie.coworker_team_backfill_state"
    ) == [(True,)]
    assert sql_rows(
        "SELECT t.default_autonomy_level, t.policy_version, t.legacy_policy_version, "
        "t.seeded_selected_work_type_id IS NOT NULL, t.seeded_ci_work_type_id IS NOT NULL "
        "FROM curie.coworker_teams t "
        "JOIN curie.coworker_team_members m ON m.team_id = t.id "
        "WHERE m.agent_id = :id",
        {"id": agent_id},
    ) == [(3, 4, 4, True, True)]

    # Simulate a crash between DDL and Phase 1: DB is already_at_head with no marker.
    _exec("DELETE FROM curie.coworker_team_backfill_state")
    assert schema_compat.main(["upgrade"]) == 0
    assert len(calls) == 2
    out = capsys.readouterr()
    assert json.loads(out.out.strip().splitlines()[-1])["outcome"] == "already_at_head"
    assert sql_rows(
        "SELECT phase1_completed_at IS NOT NULL FROM curie.coworker_team_backfill_state"
    ) == [(True,)]

    # Refused upgrade must not invoke Phase 1.
    calls.clear()
    _pause_probe(isolated_migration_db, tmp_path, monkeypatch, kind=KIND_CONTRACT)
    assert schema_compat.main(["upgrade"]) == 2
    assert calls == []


def test_upgrade_with_pause_runs_phase1_on_applied_and_already_at_head_and_skips_on_refused(
    isolated_migration_db: IsolatedMigrationDb,
    pause_config: dict[str, str],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    valkey: Redis,
) -> None:
    from curie_api import coworker_backfill
    from curie_api.coworker_backfill import Phase1Result

    key = pause_config["authoritative"]
    valkey.set(key, '{"revision":17}', px=30_000)

    calls: list[str] = []
    real_phase1 = coworker_backfill.backfill_agents_phase1

    async def observe_phase1(sessions: Any) -> Phase1Result:
        calls.append("called")
        return await real_phase1(sessions)

    monkeypatch.setattr(coworker_backfill, "backfill_agents_phase1", observe_phase1)

    isolated_migration_db.at(HEAD)
    command.downgrade(alembic_config(), "0212")
    assert schema_compat.main(["upgrade"]) == 0
    assert current_revision() == HEAD
    assert len(calls) == 1
    assert sql_rows(
        "SELECT phase1_completed_at IS NOT NULL FROM curie.coworker_team_backfill_state"
    ) == [(True,)]

    _exec("DELETE FROM curie.coworker_team_backfill_state")
    assert schema_compat.main(["upgrade"]) == 0
    assert len(calls) == 2
    assert sql_rows(
        "SELECT phase1_completed_at IS NOT NULL FROM curie.coworker_team_backfill_state"
    ) == [(True,)]

    calls.clear()
    _pause_probe(isolated_migration_db, tmp_path, monkeypatch, kind=KIND_CONTRACT)
    assert schema_compat.main(["upgrade"]) == 2
    assert calls == []


@pytest.mark.parametrize("with_pause", [False, True])
def test_upgrade_phase1_failure_redacts_output_exits_one_and_recovers_on_retry(
    isolated_migration_db: IsolatedMigrationDb,
    monkeypatch: pytest.MonkeyPatch,
    valkey: Redis,
    capsys: pytest.CaptureFixture[str],
    with_pause: bool,
) -> None:
    from curie_api import coworker_backfill
    from curie_api.coworker_backfill import Phase1Result

    isolated_migration_db.at(HEAD)
    prefix = f"test:phase1-fail:{uuid.uuid4().hex}"
    auth_key = f"{prefix}:upgrade:quiesce:acme-test"
    if with_pause:
        monkeypatch.delenv("VALKEY_URL", raising=False)
        for name, value in {
            "VALKEY_HOST": VALKEY_HOST,
            "VALKEY_PORT": str(VALKEY_PORT),
            "VALKEY_PASSWORD": VALKEY_PW,
            "VALKEY_TLS": "false",
            "CURIE_INSTALLATION_ID": "acme-test",
            "CURIE_UPGRADE_REVISION": "17",
            "CURIE_UPGRADE_LEGACY_QUIESCE": "false",
            "KEY_PREFIX": prefix,
        }.items():
            monkeypatch.setenv(name, value)
        monkeypatch.setattr(schema_compat, "PAUSE_LEASE_S", _PAUSE_TEST_LEASE_S)
        monkeypatch.setattr(schema_compat, "PAUSE_RENEW_INTERVAL_S", _PAUSE_TEST_INTERVAL_S)
        get_settings.cache_clear()
        valkey.set(auth_key, '{"revision":17}', px=30_000)
    else:
        for name in schema_compat._PAUSE_ENV:
            monkeypatch.delenv(name, raising=False)

    real_phase1 = coworker_backfill.backfill_agents_phase1

    async def failing_phase1(_sessions: Any) -> Phase1Result:
        raise RuntimeError("postgresql+asyncpg://curie:EXAMPLE_NOT_A_SECRET@db/curie")

    try:
        monkeypatch.setattr(coworker_backfill, "backfill_agents_phase1", failing_phase1)
        assert schema_compat.main(["upgrade"]) == 1
        captured = capsys.readouterr()
        assert json.loads(captured.out.strip().splitlines()[-1])["outcome"] == "already_at_head"
        err_lines = [line for line in captured.err.splitlines() if "Phase 1" in line]
        assert len(err_lines) == 1
        assert "RuntimeError" in err_lines[0]
        assert "EXAMPLE_NOT_A_SECRET" not in captured.out + captured.err
        assert "postgresql" not in captured.out + captured.err

        monkeypatch.setattr(coworker_backfill, "backfill_agents_phase1", real_phase1)
        assert schema_compat.main(["upgrade"]) == 0
        assert sql_rows(
            "SELECT phase1_completed_at IS NOT NULL FROM curie.coworker_team_backfill_state"
        ) == [(True,)]
    finally:
        if with_pause:
            valkey.delete(auth_key)
            get_settings.cache_clear()


@pytest.mark.parametrize("locked_table", ["agent", "policy"])
def test_upgrade_phase1_lock_timeout_fails_redacted_and_recovers_on_retry(
    isolated_migration_db: IsolatedMigrationDb,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    locked_table: str,
) -> None:
    assert schema_compat.PHASE1_BACKFILL_LOCK_TIMEOUT_MS == 15_000
    for name in schema_compat._PAUSE_ENV:
        monkeypatch.delenv(name, raising=False)

    isolated_migration_db.at(HEAD)
    agent_id = uuid.uuid4()
    _exec(
        "INSERT INTO curie.agents (id, name) VALUES (:id, 'acme-lock-timeout')",
        {"id": agent_id},
    )
    _exec(
        "INSERT INTO curie.agent_channels (id, agent_id, kind, address) "
        "VALUES (:cid, :id, 'github', 'acme-corp/acme-lock-timeout')",
        {"cid": uuid.uuid4(), "id": agent_id},
    )
    _exec(
        "INSERT INTO curie.factory_autonomy_policies (agent_id, default_level, version) "
        "VALUES (:id, 2, 3)",
        {"id": agent_id},
    )

    monkeypatch.setattr(schema_compat, "PHASE1_BACKFILL_LOCK_TIMEOUT_MS", 200)
    lock_sql = (
        "SELECT 1 FROM curie.agents WHERE id = :id FOR UPDATE"
        if locked_table == "agent"
        else "SELECT 1 FROM curie.factory_autonomy_policies WHERE agent_id = :id FOR UPDATE"
    )
    lock_acquired = threading.Event()
    release_lock = threading.Event()
    holder_errors: list[BaseException] = []
    database_url = get_settings().database_url

    def hold_row_lock() -> None:
        async def run() -> None:
            engine = create_async_engine(database_url, pool_size=1, max_overflow=0)
            try:
                async with engine.begin() as conn:
                    await conn.execute(text(lock_sql), {"id": agent_id})
                    lock_acquired.set()
                    await asyncio.to_thread(release_lock.wait, 15.0)
            finally:
                await engine.dispose()

        try:
            asyncio.run(run())
        except BaseException as exc:  # noqa: BLE001
            holder_errors.append(exc)
            lock_acquired.set()

    holder = threading.Thread(target=hold_row_lock, daemon=True)
    holder.start()
    try:
        assert lock_acquired.wait(timeout=10.0)
        assert holder_errors == []

        started = time.monotonic()
        exit_code = schema_compat.main(["upgrade"])
        elapsed = time.monotonic() - started
        assert exit_code == 1
        assert elapsed < 5.0
        captured = capsys.readouterr()
        assert json.loads(captured.out.strip().splitlines()[-1])["outcome"] == "already_at_head"
        err_lines = [line for line in captured.err.splitlines() if "Phase 1" in line]
        assert len(err_lines) == 1
        assert "DBAPIError" in err_lines[0]
        assert "lock timeout" not in (captured.out + captured.err).lower()
        assert "postgresql" not in captured.out + captured.err
        assert sql_rows("SELECT count(*) FROM curie.coworker_teams") == [(0,)]
        assert sql_rows(
            "SELECT phase1_completed_at IS NOT NULL FROM curie.coworker_team_backfill_state"
        ) in ([], [(False,)])
    finally:
        release_lock.set()
        holder.join(timeout=10.0)
    assert holder_errors == []

    assert schema_compat.main(["upgrade"]) == 0
    assert sql_rows(
        "SELECT phase1_completed_at IS NOT NULL FROM curie.coworker_team_backfill_state"
    ) == [(True,)]
    assert sql_rows(
        "SELECT t.default_autonomy_level, t.policy_version "
        "FROM curie.coworker_teams t "
        "JOIN curie.coworker_team_members m ON m.team_id = t.id "
        "WHERE m.agent_id = :id",
        {"id": agent_id},
    ) == [(2, 3)]


def test_upgrade_phase1_handles_121_char_agent_name_and_clean_retry(
    isolated_migration_db: IsolatedMigrationDb,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    for name in schema_compat._PAUSE_ENV:
        monkeypatch.delenv(name, raising=False)

    isolated_migration_db.at(HEAD)
    command.downgrade(alembic_config(), "0212")

    long_name = "acme-" + ("a" * 116)
    assert len(long_name) == 121
    agent_id = uuid.uuid4()
    _exec(
        "INSERT INTO curie.agents (id, name) VALUES (:id, :name)",
        {"id": agent_id, "name": long_name},
    )
    _exec(
        "INSERT INTO curie.agent_channels (id, agent_id, kind, address) "
        "VALUES (:cid, :id, 'github', 'acme-corp/acme-long-name')",
        {"cid": uuid.uuid4(), "id": agent_id},
    )
    _exec(
        "INSERT INTO curie.factory_autonomy_policies (agent_id, default_level, version) "
        "VALUES (:id, 2, 1)",
        {"id": agent_id},
    )

    assert schema_compat.main(["upgrade"]) == 0
    assert current_revision() == HEAD
    out = capsys.readouterr()
    assert json.loads(out.out.strip().splitlines()[-1])["outcome"] == "applied"
    assert sql_rows(
        "SELECT phase1_completed_at IS NOT NULL FROM curie.coworker_team_backfill_state"
    ) == [(True,)]
    rows = sql_rows(
        "SELECT t.name, t.seeded_selected_work_type_id IS NOT NULL, "
        "t.seeded_ci_work_type_id IS NOT NULL "
        "FROM curie.coworker_teams t "
        "JOIN curie.coworker_team_members m ON m.team_id = t.id "
        "WHERE m.agent_id = :id",
        {"id": agent_id},
    )
    assert len(rows) == 1
    team_name, has_selected, has_ci = rows[0]
    assert isinstance(team_name, str)
    assert 1 <= len(team_name) <= 120
    assert team_name == long_name[:120]
    assert has_selected is True
    assert has_ci is True

    # Retry at head is a clean idempotent no-op, including after a cleared marker.
    assert schema_compat.main(["upgrade"]) == 0
    out = capsys.readouterr()
    assert json.loads(out.out.strip().splitlines()[-1])["outcome"] == "already_at_head"
    assert sql_rows("SELECT count(*) FROM curie.coworker_teams") == [(1,)]

    _exec("DELETE FROM curie.coworker_team_backfill_state")
    assert schema_compat.main(["upgrade"]) == 0
    out = capsys.readouterr()
    assert json.loads(out.out.strip().splitlines()[-1])["outcome"] == "already_at_head"
    assert sql_rows("SELECT count(*) FROM curie.coworker_teams") == [(1,)]
    assert sql_rows(
        "SELECT phase1_completed_at IS NOT NULL FROM curie.coworker_team_backfill_state"
    ) == [(True,)]
