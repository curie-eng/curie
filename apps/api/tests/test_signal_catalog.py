"""The read-only catalog reports only implemented code-defined signals (ADR 0312, #6380)."""

from __future__ import annotations

from datetime import UTC, datetime
from types import SimpleNamespace

import pytest
from curie_api.config import get_settings
from curie_api.main import create_app
from curie_api.signal_catalog import (
    PROVIDER_PAIRS,
    SIGNAL_DEFINITIONS,
    ProviderPair,
    SignalCatalogError,
    build_catalog,
)
from curie_api.signal_occurrences import (
    scheduled_failure_envelope,
    scheduled_sub_result_key,
    tracker_selection_envelope,
)
from fastapi.testclient import TestClient

IMPLEMENTED_PAIRS = {
    ("github", "tracker.issue_selected"),
    ("gitlab", "tracker.issue_selected"),
    ("jira_cloud", "tracker.issue_selected"),
    ("github", "ci.scheduled_test_failure"),
}


def _catalog() -> dict[str, object]:
    client = TestClient(create_app())
    response = client.get(
        "/signals/catalog", headers={"X-API-Key": get_settings().api_key}
    )
    assert response.status_code == 200, response.text
    payload: dict[str, object] = response.json()
    return payload


def test_catalog_requires_administrator_auth() -> None:
    client = TestClient(create_app())
    response = client.get("/signals/catalog")
    assert response.status_code == 401


def test_catalog_exposes_implemented_families_definitions_and_provider_matrix() -> None:
    payload = _catalog()

    assert payload["schema_version"] == "1"
    families = {family["key"]: family for family in payload["families"]}
    assert set(families) == {"tracker", "ci"}
    for family in families.values():
        assert family["name"]
        assert family["description"]
        assert family["signals"]

    definitions = {definition["key"]: definition for definition in payload["definitions"]}
    assert set(definitions) == {"tracker.issue_selected", "ci.scheduled_test_failure"}
    for family in families.values():
        assert {signal["key"] for signal in family["signals"]} == {
            definition["key"]
            for definition in definitions.values()
            if definition["family"] == family["key"]
        }

    for key, definition in definitions.items():
        assert definition["family"] in families
        assert definition["schema_version"] == "1"
        assert definition["status"] == "implemented"
        assert definition["state"] == ("selected" if key == "tracker.issue_selected" else "failed")
        fields = {field["name"]: field for field in definition["fields"]}
        assert fields
        for field in fields.values():
            assert field["type"]
            assert field["meaning"]
        sample = definition["sample"]
        assert sample["signal_key"] == key
        assert sample["schema_version"] == "1"
        assert sample["state"] == definition["state"]
        assert sample["logical_work_key"]
        assert sample["source"]["system_kind"]
        assert sample["occurrence"]["provider_event_id"]
        assert sample["occurrence"]["sub_result_key"] is not None
        assert isinstance(sample["evidence_links"], list)
        assert set(sample) == set(fields)

    pairs = payload["provider_pairs"]
    assert pairs == payload["providers"]
    matrix = {(pair["provider_kind"], pair["signal_key"]) for pair in pairs}
    assert matrix == IMPLEMENTED_PAIRS
    assert not any(pair["provider_kind"] == "linear" for pair in pairs)
    for pair in pairs:
        assert pair["status"] == "implemented"
        assert pair["schema_version"] == definitions[pair["signal_key"]]["schema_version"]
        assert pair["adapter"]
        assert pair["provider_name"]


def test_catalog_builder_rejects_a_provider_pair_without_a_definition() -> None:
    orphan = ProviderPair(
        provider_kind="github",
        provider_name="GitHub",
        signal_key="tracker.not_defined",
        schema_version="1",
        adapter="forges.github.tracker",
    )
    with pytest.raises(SignalCatalogError, match="tracker.not_defined"):
        build_catalog(SIGNAL_DEFINITIONS, (*PROVIDER_PAIRS, orphan))


def test_catalog_builder_rejects_a_mismatched_schema_pair() -> None:
    mismatched = ProviderPair(
        provider_kind="github",
        provider_name="GitHub",
        signal_key="tracker.issue_selected",
        schema_version="2",
        adapter="forges.github.tracker",
    )
    with pytest.raises(SignalCatalogError, match="schema"):
        build_catalog(SIGNAL_DEFINITIONS, (mismatched,))


def test_catalog_builder_rejects_an_unsupported_provider() -> None:
    unsupported = ProviderPair(
        provider_kind="bitbucket_cloud",
        provider_name="Bitbucket Cloud",
        signal_key="tracker.issue_selected",
        schema_version="1",
        adapter="forges.bitbucket_cloud.tracker",
    )
    with pytest.raises(SignalCatalogError, match="bitbucket_cloud"):
        build_catalog(SIGNAL_DEFINITIONS, (unsupported,))


def test_catalog_documents_the_jira_creation_event_id() -> None:
    catalog = build_catalog()
    tracker = next(
        definition
        for definition in catalog.definitions
        if definition.key == "tracker.issue_selected"
    )
    event_field = next(field for field in tracker.fields if field.name == "provider_event_id")
    assert "label-add" in event_field.meaning
    assert "creation:" in event_field.meaning
    jira = next(pair for pair in catalog.provider_pairs if pair.provider_kind == "jira_cloud")
    assert "creation" in jira.notes


def test_catalog_builder_reports_the_serialized_provider_issue_fields() -> None:
    catalog = build_catalog()
    assert {pair.signal_key for pair in catalog.provider_pairs} == {
        "tracker.issue_selected",
        "ci.scheduled_test_failure",
    }
    tracker = next(
        definition
        for definition in catalog.definitions
        if definition.key == "tracker.issue_selected"
    )
    field_names = {field.name for field in tracker.fields}
    assert {
        "source_system_kind",
        "source_host",
        "resource_native_id",
        "subject_native_id",
        "signal_key",
        "provider_event_id",
        "sub_result_key",
        "logical_work_key",
        "state",
        "occurred_at",
        "evidence_links",
    } <= field_names


def test_catalog_samples_and_field_names_match_the_production_normalizers() -> None:
    catalog = build_catalog()
    definitions = {definition.key: definition for definition in catalog.definitions}

    tracker = definitions["tracker.issue_selected"]
    assert {field.name for field in tracker.fields} == set(tracker.sample)
    tracker_sample = tracker.sample
    assert tracker_sample == tracker_selection_envelope(
        source_system_kind=tracker_sample["source_system_kind"],
        source_host=tracker_sample["source_host"],
        resource_native_id=tracker_sample["resource_native_id"],
        subject_native_id=tracker_sample["subject_native_id"],
        provider_event_id=tracker_sample["provider_event_id"],
        occurred_at=datetime(2026, 12, 23, 12, 0, tzinfo=UTC),
        label=tracker_sample["label"],
        logical_key=tracker_sample["logical_work_key"],
        actor_id=tracker_sample["actor"]["id"],
        actor_login=tracker_sample["actor"]["login"],
        display_key=tracker_sample["source"]["display_key"],
        evidence_links=tracker_sample["evidence_links"],
    )

    scheduled = definitions["ci.scheduled_test_failure"]
    assert {field.name for field in scheduled.fields} == set(scheduled.sample)
    scheduled_sample = scheduled.sample
    admission = SimpleNamespace(
        child=SimpleNamespace(
            workflow_id=scheduled_sample["child_workflow_id"],
            run_id=scheduled_sample["child_run_id"],
            attempt=scheduled_sample["child_attempt"],
        ),
        failing_test=SimpleNamespace(
            job=scheduled_sample["job"],
            assertion=scheduled_sample["assertion"],
        ),
    )
    assert scheduled_sub_result_key(admission) == scheduled_sample["sub_result_key"]
    assert scheduled_sample == scheduled_failure_envelope(
        source_system_kind=scheduled_sample["source_system_kind"],
        source_host=scheduled_sample["source_host"],
        resource_native_id=scheduled_sample["resource_native_id"],
        subject_native_id=scheduled_sample["subject_native_id"],
        provider_event_id=scheduled_sample["provider_event_id"],
        sub_result_key=scheduled_sample["sub_result_key"],
        occurred_at=datetime(2026, 12, 23, 6, 0, tzinfo=UTC),
        logical_key=scheduled_sample["logical_work_key"],
        wrapper_workflow_id=scheduled_sample["wrapper_workflow_id"],
        wrapper_run_id=scheduled_sample["wrapper_run_id"],
        wrapper_attempt=scheduled_sample["wrapper_attempt"],
        cron=scheduled_sample["cron"],
        target_ref=scheduled_sample["target_ref"],
        child_workflow_id=scheduled_sample["child_workflow_id"],
        child_run_id=scheduled_sample["child_run_id"],
        child_attempt=scheduled_sample["child_attempt"],
        job=scheduled_sample["job"],
        assertion=scheduled_sample["assertion"],
        head_sha=scheduled_sample["head_sha"],
        evidence_links=scheduled_sample["evidence_links"],
    )


def test_catalog_builder_rejects_an_empty_provider_matrix() -> None:
    with pytest.raises(SignalCatalogError, match="provider"):
        build_catalog(SIGNAL_DEFINITIONS, ())


def test_catalog_builder_rejects_an_unsupported_signal_for_a_provider() -> None:
    wrong_pair = ProviderPair(
        provider_kind="gitlab",
        provider_name="GitLab",
        signal_key="ci.scheduled_test_failure",
        schema_version="1",
        adapter="curie_api.forges.gitlab.tracker",
    )
    with pytest.raises(SignalCatalogError, match="gitlab"):
        build_catalog(SIGNAL_DEFINITIONS, (wrong_pair,))


def test_catalog_builder_requires_every_implemented_provider_pair() -> None:
    without_jira = tuple(
        pair for pair in PROVIDER_PAIRS if pair.provider_kind != "jira_cloud"
    )
    assert {pair.signal_key for pair in without_jira} == {
        "tracker.issue_selected",
        "ci.scheduled_test_failure",
    }
    with pytest.raises(SignalCatalogError, match="jira_cloud"):
        build_catalog(SIGNAL_DEFINITIONS, without_jira)
