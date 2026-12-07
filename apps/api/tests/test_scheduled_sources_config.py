"""FACTORY_SCHEDULED_SOURCES parsing: the pilot scope and one source per wrapper."""

from __future__ import annotations

import json
from typing import Any

import pytest
from curie_api.config import ScheduledPilot, Settings, parse_scheduled_sources

PILOT = ScheduledPilot(
    target_ref="main",
    job="UI (lint + vitest + build + Playwright)",
    test_step="Unit tests (vitest)",
    dispatch_job="Dispatch scheduled kind CI",
    verify_job="Verify scheduled kind CI",
)


def _source(**changes: Any) -> dict[str, Any]:
    return {
        "repository": "curie-eng/curie",
        "repository_id": 1290031396,
        "wrapper_workflow_id": 364994617,
        "cron": "15 6 * * *",
        "target_ref": PILOT.target_ref,
        "child_workflow_id": 307513450,
        "job": PILOT.job,
        "test_step": PILOT.test_step,
        **changes,
    }


def test_the_pilot_source_parses() -> None:
    (source,) = parse_scheduled_sources(json.dumps([_source()]))
    assert (source.target_ref, source.job, source.test_step) == (
        "main",
        "UI (lint + vitest + build + Playwright)",
        "Unit tests (vitest)",
    )


@pytest.mark.parametrize(
    "changes",
    [{"target_ref": "next"}, {"job": "API (lint + pytest)"}, {"test_step": "Run tests"}],
)
def test_a_source_outside_the_pilot_refuses_boot(changes: dict[str, str]) -> None:
    with pytest.raises(ValueError, match="outside the configured pilot"):
        Settings(factory_scheduled_sources=[_source(**changes)], factory_scheduled_pilot=PILOT)


def test_sources_without_pilot_refuse_boot() -> None:
    with pytest.raises(ValueError, match="FACTORY_SCHEDULED_PILOT is required"):
        Settings(factory_scheduled_sources=[_source()])


@pytest.mark.parametrize("cron", ["15 6 * * *", "30 9 * * *"])
def test_two_sources_on_one_wrapper_refuse_boot_whatever_the_cron(cron: str) -> None:
    with pytest.raises(ValueError, match="one repository and wrapper workflow twice"):
        parse_scheduled_sources(json.dumps([_source(), _source(cron=cron)]))


def test_sources_on_different_wrappers_parse() -> None:
    sources = parse_scheduled_sources(json.dumps([_source(), _source(wrapper_workflow_id=7)]))
    assert len(sources) == 2
