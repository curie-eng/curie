"""FACTORY_SCHEDULED_SOURCES parsing: the pilot scope and one source per wrapper."""

from __future__ import annotations

import json
from typing import Any

import pytest
from curie_api.config import (
    PILOT_JOB,
    PILOT_TARGET_REF,
    PILOT_TEST_STEP,
    parse_scheduled_sources,
)


def _source(**changes: Any) -> dict[str, Any]:
    return {
        "repository": "curie-eng/curie",
        "repository_id": 1290031396,
        "wrapper_workflow_id": 364994617,
        "cron": "15 6 * * *",
        "target_ref": PILOT_TARGET_REF,
        "child_workflow_id": 307513450,
        "job": PILOT_JOB,
        "test_step": PILOT_TEST_STEP,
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
    with pytest.raises(ValueError, match=r"FACTORY_SCHEDULED_SOURCES\[0\] is invalid"):
        parse_scheduled_sources(json.dumps([_source(**changes)]))


@pytest.mark.parametrize("cron", ["15 6 * * *", "30 9 * * *"])
def test_two_sources_on_one_wrapper_refuse_boot_whatever_the_cron(cron: str) -> None:
    with pytest.raises(ValueError, match="one repository and wrapper workflow twice"):
        parse_scheduled_sources(json.dumps([_source(), _source(cron=cron)]))


def test_sources_on_different_wrappers_parse() -> None:
    sources = parse_scheduled_sources(json.dumps([_source(), _source(wrapper_workflow_id=7)]))
    assert len(sources) == 2
