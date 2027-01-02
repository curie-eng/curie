"""Ledger candidate prerequisite, @spec PROTECTED-HOOK-SOURCE-2/10."""

from __future__ import annotations

import json
import re
import tomllib
import uuid
from pathlib import Path

import pytest
import yaml
from _migration_support import IsolatedMigrationDb, alembic_config, sql_dicts, sql_rows
from alembic import command
from curie_api.config import get_settings
from curie_api.main import create_app
from curie_api.schema_compat import current_revision
from curie_protected_hooks.schema_serving import load_window
from fastapi.testclient import TestClient

ROOT = Path(__file__).resolve().parents[3]
CATALOG = ROOT / "cli/src/application_schema_windows.json"


def catalog() -> dict:
    """@spec PROTECTED-HOOK-SOURCE-2."""
    return json.loads(CATALOG.read_text())


@pytest.mark.parametrize("resource", ["api", "cli"])
def test_candidate_requires_deploy_notices_after_ledger_schema(resource: str) -> None:
    """@spec PROTECTED-HOOK-SOURCE-2/10."""
    window = (
        json.loads((ROOT / "apps/api/src/curie_api/schema_compat.json").read_text())
        if resource == "api"
        else catalog()["candidate"]
    )
    # The next-only migrations follow the immutable published 0.12.2 chain.
    # The minimum tracks the newest schema the app reads (#2911's tenant scope);
    # The join requires both start diagnostics (0123) and attachment catalogs (0130).
    # @spec AGENT-ROLE-PERSISTENCE-V1-9: policy ORM reads require 0133.
    # @spec HTTP-APPROVAL-CONTINUITY-5: approval ORM reads require the 0137 column.
    # @spec AUTOMATED-REMEDIATION-15: 0138 only widens a CHECK.
    # @spec HTTP-INVOCATION-EXECUTION-21: Grid reports write the 0139 namespace kind.
    # Workspace recovery reads require the 0141 outcome ledger.
    # The 0145 join requires both the stable deadline backport (0140) and 0144.
    # The UI evidence reconciler reads the 0146 tables, and the 0148 join
    # also requires main's deleted issue cancellation (0147).
    # 0149 stores webhook provenance and a wake-key generation and does not
    # raise the floor. Dynamic approval answers require the 0156 answer gate,
    # and the factory Slack progress loop reads the 0157 tables. GitHub host
    # namespaces require 0158. Execution owner reads require 0159, personal
    # custody reads and enrollment fences require 0160, factory CI
    # observations require the 0163 table, cached facts and request
    # delivery require the 0164 tables, and Slack kickoff thread origin
    # reads require 0166.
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
    # Connector decision facts require the 0198 schema.
    # Hosted connector registrations require the 0199 schema.
    # Hosted connector peer configuration requires the 0201 schema.
    # Source-ticket provenance requires the 0202 schema.
    # Reading sealed execution input requires schema revision 0195.
    # Maintenance refusal settlement requires 0197.
    # The 0203 merge revision joins both chains.
    # Factory autonomy policy settings require 0204.
    # Scheduled CI intake (ADR 0299) requires 0205.
    # Addressed factory question rounds require 0209.
    # Channel turn records require 0212.
    # Co-worker teams and work types (ADR 0307) require 0213 and 0214.
    # Reply wire 1.6 opt-in and the approval status outbox (ADR 0309) require 0215.
    # The Linear tracker kind and text status comment ids require 0216.
    # Hosted connector state token generation and withdrawal trigger (ADR 0311) require 0217.
    # Publication pull request text digests require 0219.
    # The 0220 merge revision joins both chains.
    # Durable normalized signal occurrences (ADR 0312) require 0221.
    # The latest status of a factory Slack root requires 0222, the floor.
    assert window == {"schema_min": "0222", "schema_head": "0222"}


@pytest.mark.parametrize("field", ["cargo", "chart", "app"])
def test_current_release_fields_match_cli_version(field: str) -> None:
    """@spec PROTECTED-HOOK-SOURCE-2."""
    expected = tomllib.loads((ROOT / "cli/Cargo.toml").read_text())["package"]["version"]
    if field == "cargo":
        value = expected
    else:
        chart = yaml.safe_load((ROOT / "charts/curie/Chart.yaml").read_text())
        value = chart["version" if field == "chart" else "appVersion"]
    assert value == expected
    assert value in catalog()["windows"]


def test_new_candidate_has_its_own_window_and_append_only_revision() -> None:
    """@spec PROTECTED-HOOK-SOURCE-2/10."""
    data = catalog()
    assert data["windows"].get("0.12.2") == {"schema_min": "0076", "schema_head": "0081"}
    assert data["windows"].get("0.12.3") == {"schema_min": "0076", "schema_head": "0093"}
    assert data["windows"].get("0.12.4") == {"schema_min": "0076", "schema_head": "0093"}
    assert data["windows"].get("0.12.5") == {"schema_min": "0076", "schema_head": "0106"}
    assert data["windows"].get("0.13.0") == {"schema_min": "0108", "schema_head": "0108"}
    assert data["windows"].get("0.13.1") == {"schema_min": "0108", "schema_head": "0108"}
    assert data["windows"].get("0.13.2") == {"schema_min": "0108", "schema_head": "0108"}
    assert data["windows"].get("0.14.0") == {"schema_min": "0122", "schema_head": "0122"}
    assert data["windows"].get("0.14.1") == {"schema_min": "0123", "schema_head": "0123"}
    assert data["windows"].get("0.14.2") == {"schema_min": "0123", "schema_head": "0123"}
    assert data["windows"].get("0.14.3") == {"schema_min": "0140", "schema_head": "0140"}
    assert data["windows"].get("0.14.4") == {"schema_min": "0140", "schema_head": "0140"}
    assert data["revisions"][-95:] == [
        "0098",
        "0099",
        "0100",
        "0101",
        "0102",
        "0103",
        "0105",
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
    ]
    kinds = json.loads((ROOT / "apps/api/src/curie_api/revision_kinds.json").read_text())
    assert kinds["0102"] == "expand"
    assert kinds["0103"] == "contract"
    assert kinds["0105"] == "expand"
    assert kinds["0106"] == "expand"
    assert kinds["0107"] == "expand"
    assert kinds["0108"] == "expand"
    assert kinds["0120"] == "expand"
    assert kinds["0121"] == "expand"
    assert kinds["0122"] == "expand"
    assert kinds["0130"] == "expand"
    assert kinds["0123"] == "expand"
    assert kinds["0131"] == "expand"
    assert kinds["0136"] == "expand"
    assert kinds["0132"] == "expand"
    assert kinds["0133"] == "expand"
    assert kinds["0137"] == "expand"
    assert kinds["0138"] == "expand"
    assert kinds["0139"] == "expand"
    assert kinds["0140"] == "expand"
    assert kinds["0141"] == "expand"
    assert kinds["0143"] == "expand"
    assert kinds["0144"] == "expand"
    assert kinds["0145"] == "expand"
    assert kinds["0146"] == "expand"
    assert kinds["0147"] == "expand"
    assert kinds["0148"] == "expand"
    assert kinds["0149"] == "expand"
    assert kinds["0151"] == "expand"
    assert kinds["0152"] == "expand"
    assert kinds["0153"] == "expand"
    assert kinds["0154"] == "expand"
    assert kinds["0156"] == "expand"
    assert kinds["0157"] == "expand"
    assert kinds["0158"] == "expand"
    assert kinds["0159"] == "expand"
    assert kinds["0160"] == "expand"
    assert kinds["0162"] == "expand"
    assert kinds["0163"] == "expand"
    assert kinds["0164"] == "expand"
    assert kinds["0165"] == "expand"
    assert kinds["0166"] == "expand"
    assert kinds["0167"] == "expand"
    assert kinds["0168"] == "expand"
    assert kinds["0169"] == "expand"
    assert kinds["0170"] == "expand"
    assert kinds["0171"] == "expand"
    assert kinds["0172"] == "expand"
    assert kinds["0173"] == "expand"
    assert kinds["0174"] == "expand"
    assert kinds["0175"] == "expand"
    assert kinds["0176"] == "expand"
    assert kinds["0177"] == "expand"
    assert kinds["0178"] == "expand"
    assert kinds["0179"] == "expand"
    assert kinds["0180"] == "expand"
    assert kinds["0182"] == "expand"
    assert kinds["0183"] == "expand"
    assert kinds["0184"] == "expand"
    assert kinds["0185"] == "expand"
    assert kinds["0186"] == "expand"
    assert kinds["0188"] == "contract"
    assert kinds["0189"] == "expand"
    assert kinds["0191"] == "expand"


def test_every_prior_registered_window_is_exactly_preserved() -> None:
    """@spec PROTECTED-HOOK-SOURCE-2."""
    # Published historical windows through 0.12.0 are pinned from spec-only2c638e50a.
    # Published 0.12.1 retains its ledger window when the feature train advances.
    expected = json.loads(
        (Path(__file__).parent / "fixtures/source_schema_prior_windows.json").read_text()
    )
    actual = catalog()["windows"]
    assert actual["0.15.3"] == {"schema_min": "0147", "schema_head": "0147"}
    assert {name: actual[name] for name in expected} == expected
    assert actual["0.12.1"] == {"schema_min": "0076", "schema_head": "0076"}
    # `curie dev bump-version` registers a window at the cut, so no window may
    # name a release newer than the in-tree one (ADR-0257).
    cargo = tomllib.loads((ROOT / "cli/Cargo.toml").read_text())
    current = _release_key(cargo["package"]["version"])
    assert [name for name in actual if _release_key(name) > current] == []


def _release_key(version: str) -> tuple[int, int, int, int, int]:
    """Order X.Y.Z and X.Y.Z-rc.N release names; an rc sorts before its release."""
    match = re.fullmatch(r"(\d+)\.(\d+)\.(\d+)(?:-rc\.(\d+))?", version)
    assert match is not None, f"not a release name: {version!r}"
    major, minor, patch, rc = match.groups()
    return int(major), int(minor), int(patch), int(rc is None), int(rc or 0)


def test_released_0076_startup_refuses_without_migrating_then_candidate_starts(
    isolated_migration_db: IsolatedMigrationDb, monkeypatch: pytest.MonkeyPatch
) -> None:
    """@spec PROTECTED-HOOK-SOURCE-2/10."""
    isolated_migration_db.at("0076")
    for name, value in {
        "GITHUB_REVIEW_INGRESS_ENABLED": "false",
        "RESUME_RECONCILER_ENABLED": "false",
        "APPROVAL_SWEEP_INTERVAL_S": "0",
        "DEAD_LETTER_WATCH_INTERVAL_S": "0",
        "COMMIT_POLL_INTERVAL_S": "0",
        "OTEL_SDK_DISABLED": "true",
        "OTEL_EXPORTER_OTLP_ENDPOINT": "",
    }.items():
        monkeypatch.setenv(name, value)
    get_settings.cache_clear()
    try:
        with pytest.raises(RuntimeError, match="below application min"):
            with TestClient(create_app()):
                pass
        assert current_revision() == "0076"
        # 0100 is still below the min: the Agent ORM reads 0101's columns (#2911).
        command.upgrade(alembic_config(), "0100")
        get_settings.cache_clear()
        with pytest.raises(RuntimeError, match="below application min"):
            with TestClient(create_app()):
                pass
        assert current_revision() == "0100"
        command.upgrade(alembic_config(), load_window().schema_head)
        assert current_revision() == "0222"
        with TestClient(create_app()) as client:
            response = client.get("/health")
            assert response.status_code == 200
            assert response.json() == {"status": "ok"}
    finally:
        get_settings.cache_clear()


@pytest.mark.parametrize(
    "source",
    [
        "0105",
        "0107",
        "0106",
        "0123",
        "0130",
        "0131",
        "0140",
        "0144",
        "0146",
        "0147",
        "0217",
        "0219",
    ],
)
def test_both_train_heads_upgrade_without_losing_existing_rows(
    source: str, isolated_migration_db: IsolatedMigrationDb
) -> None:
    """@spec HTTP-PRINCIPAL-ADOPTION-V1-2: retain rows across the candidate upgrade."""
    isolated_migration_db.at(source)
    agent_id = uuid.uuid4()
    sql_rows(
        "INSERT INTO curie.agents (id, name) VALUES (:id, 'acme-retained')",
        {"id": agent_id},
    )
    with pytest.raises(RuntimeError, match="below application min"):
        with TestClient(create_app()):
            pass
    assert current_revision() == source

    if source == "0147":
        assert sql_rows("SELECT to_regclass('curie.publication_ui_evidence')") == [(None,)]
    if source == "0146":
        assert (
            "issue_deleted"
            not in sql_rows(
                "SELECT pg_get_constraintdef(oid) FROM pg_constraint "
                "WHERE conrelid = 'curie.execution_requests'::regclass "
                "AND conname = 'execution_requests_state_shape_ck'"
            )[0][0]
        )

    command.upgrade(alembic_config(), "head")

    assert current_revision() == "0222"
    assert sql_dicts("SELECT name FROM curie.agents WHERE id = :id", {"id": agent_id}) == [
        {"name": "acme-retained"}
    ]
    columns = {
        (row["table_name"], row["column_name"])
        for row in sql_dicts(
            "SELECT table_name, column_name FROM information_schema.columns "
            "WHERE table_schema = 'curie'"
        )
    }
    assert {("approvals", "reply_identity"), ("publications", "reply_identity")} <= columns
    assert {("agent_channels", "trigger_label"), ("work_items", "trigger_label")} <= columns
    assert {("attachment_catalogs", "id"), ("attachment_references", "id")} <= columns
    assert ("execution_requests", "last_start_failure_detail") in columns
    assert ("execution_requests", "publication_scope_verdict") in columns
    assert {
        ("publication_ui_evidence", "publication_id"),
        ("publication_ui_evidence_images", "content"),
        ("publication_lineage_ui_evidence", "ref_commit_sha"),
    } <= columns
    assert (
        "issue_deleted"
        in sql_rows(
            "SELECT pg_get_constraintdef(oid) FROM pg_constraint "
            "WHERE conrelid = 'curie.execution_requests'::regclass "
            "AND conname = 'execution_requests_state_shape_ck'"
        )[0][0]
    )
    assert sql_rows(
        "SELECT indexname FROM pg_indexes WHERE schemaname = 'curie' "
        "AND indexname IN ('ix_publication_ui_evidence_status_lease', "
        "'ix_publication_ui_evidence_lineage_id') ORDER BY indexname"
    ) == [("ix_publication_ui_evidence_lineage_id",), ("ix_publication_ui_evidence_status_lease",)]
    assert {
        ("work_items", "model_auth_mode"),
        ("execution_requests", "owner_principal_id"),
        ("personal_claude_enrollments", "generation"),
        ("personal_claude_custody", "secret_uid"),
        ("factory_slack_threads", "origin"),
        ("requester_coding_profiles", "revision"),
        ("requester_coding_profiles", "sha256"),
        ("requester_coding_policies", "enabled"),
    } <= columns
    assert {
        ("tenant_identity_providers", "http_selection"),
        ("tenant_identity_providers", "lifecycle_generation"),
    } <= columns
    # 0140 (v0.14.3) and 0136 replace the same two checks, so either train's
    # head reaches the twelve-hour bound through the 0145 join.
    checks = {
        row["conname"]: row["definition"]
        for row in sql_dicts(
            "SELECT conname, pg_get_constraintdef(oid) AS definition FROM pg_constraint "
            "WHERE conname IN ('agents_execution_deadline_seconds_ck', "
            "'execution_requests_deadline_ck')"
        )
    }
    assert set(checks) == {"agents_execution_deadline_seconds_ck", "execution_requests_deadline_ck"}
    assert "43200" in checks["agents_execution_deadline_seconds_ck"]
    assert "10800" not in checks["agents_execution_deadline_seconds_ck"]
    assert "'12:00:00'::interval" in checks["execution_requests_deadline_ck"]
    assert "'03:00:00'::interval" not in checks["execution_requests_deadline_ck"]
