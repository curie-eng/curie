"""Exercise each acceptance seed at the real Vitest and scheduled resolver boundaries."""

import asyncio

from curie_internal.factory_scope import ChangedPath, classify_changes, load_catalog
from proactive_ci_observation import FixtureTarget, read_object
from test_proactive_ci import JOB
from test_proactive_ci_legs import SCHEDULED


def test_seed_fixture_admits_only_the_failed_assertion_and_classifies_its_repair(tmp_path):
    from proactive_ci_verification import scripted_seeds

    recording = read_object(SCHEDULED)
    target = FixtureTarget(**recording["target"])
    recording["required_checks"] = [JOB]
    rows = asyncio.run(scripted_seeds(tmp_path / "repo", target, recording))
    assert [
        (row["seed"], row["scope"], row["required_level"], row["changed_paths"]) for row in rows
    ] == [
        ("service", "service_structure", 3, ["src/conversion.js", "src/scale.js"]),
        ("github-once", "shared_contract", 4, ["shared/units.js"]),
        ("slack-always", "shared_contract", 4, ["shared/units.js"]),
        ("raised-level", "shared_contract", 4, ["shared/units.js"]),
        ("unknown", "unknown", None, ["label.js"]),
    ]
    assert len({row["fixture_head_sha"] for row in rows}) == 5
    assert len({row["assertion"].split(" > ")[0] for row in rows}) == 5
    assert all(row["admitted_assertions"] == [row["assertion"]] for row in rows)


def test_seed_boundaries_are_read_by_the_production_classifier():
    from test_proactive_ci import FIXTURE

    async def read(path):
        file = FIXTURE / path
        return file.read_text() if file.is_file() else None

    catalog = asyncio.run(load_catalog(read))
    assert (
        classify_changes(
            catalog,
            [ChangedPath("src/conversion.js", "modified"), ChangedPath("src/scale.js", "added")],
        ).required
        == 3
    )
    assert classify_changes(catalog, [ChangedPath("shared/units.js", "modified")]).required == 4
    outside = classify_changes(catalog, [ChangedPath("label.js", "modified")])
    assert (outside.category, outside.required) == ("unknown", None)
