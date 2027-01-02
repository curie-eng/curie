"""Grid organisation namespace schema candidate, @spec HTTP-INVOCATION-EXECUTION-21."""

from __future__ import annotations

import hashlib
import json
from pathlib import Path
from typing import Any

import pytest
from alembic.config import Config
from alembic.script import ScriptDirectory

ROOT = Path(__file__).resolve().parents[3]
MIGRATION = ROOT / "apps/api/alembic/versions/0139_slack_enterprise_namespaces.py"
CANDIDATE = {"schema_min": "0222", "schema_head": "0222"}


def load(relative: str) -> Any:
    """@spec HTTP-INVOCATION-EXECUTION-21."""
    return json.loads((ROOT / relative).read_text(encoding="utf-8"))


def script() -> ScriptDirectory:
    """@spec HTTP-INVOCATION-EXECUTION-21: the actual migration graph, not a copied list."""
    config = Config(str(ROOT / "apps/api/alembic.ini"))
    config.set_main_option("script_location", str(ROOT / "apps/api/alembic"))
    return ScriptDirectory.from_config(config)


def test_migration_0139_keeps_parent_0138_below_factory_base_head() -> None:
    """@spec HTTP-INVOCATION-EXECUTION-21: additive revision after approval provenance."""
    graph = script()
    assert graph.get_heads() == ["0222"]
    revision = graph.get_revision("0139")
    assert revision is not None and revision.down_revision == "0138"
    assert Path(revision.path).resolve() == MIGRATION.resolve()
    known = {item.revision for item in graph.walk_revisions()}
    assert not known & {"0134", "0135"}


@pytest.mark.parametrize(
    "relative,extract",
    [
        ("cli/src/application_schema_windows.json", lambda value: value["candidate"]),
        ("apps/api/src/curie_api/schema_compat.json", lambda value: value),
        (
            "packages/protected-hooks/src/curie_protected_hooks/schema_serving.json",
            lambda value: {key: value[key] for key in ("schema_min", "schema_head")},
        ),
        (
            "charts/curie/files/schema-compat.json",
            lambda value: {key: value[key] for key in ("schema_min", "schema_head")},
        ),
    ],
)
def test_every_coupled_candidate_consumer_requires_0169(relative: str, extract: Any) -> None:
    """@spec HTTP-INVOCATION-EXECUTION-21: Grid reports write slack_enterprise namespaces."""
    assert extract(load(relative)) == CANDIDATE


def test_catalog_kind_parent_and_chart_digest_name_the_exact_migration() -> None:
    """@spec HTTP-INVOCATION-EXECUTION-21: exact graph parent and file digest."""
    revisions = load("cli/src/application_schema_windows.json")["revisions"]
    assert revisions[-76:] == [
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
    kinds = load("apps/api/src/curie_api/revision_kinds.json")
    assert kinds["0139"] == "expand"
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
    serving = load("packages/protected-hooks/src/curie_protected_hooks/schema_serving.json")
    assert serving["revision_parents"]["0139"] == ["0138"]
    assert serving["revision_parents"]["0143"] == ["0141"]
    assert serving["revision_parents"]["0144"] == ["0143"]
    assert serving["revision_parents"]["0145"] == ["0140", "0144"]
    assert serving["revision_parents"]["0146"] == ["0145"]
    assert serving["revision_parents"]["0147"] == ["0145"]
    assert serving["revision_parents"]["0148"] == ["0146", "0147"]
    assert serving["revision_parents"]["0149"] == ["0148"]
    assert serving["revision_parents"]["0151"] == ["0149"]
    assert serving["revision_parents"]["0152"] == ["0151"]
    assert serving["revision_parents"]["0153"] == ["0152"]
    assert serving["revision_parents"]["0154"] == ["0153"]
    assert serving["revision_parents"]["0156"] == ["0154"]
    assert serving["revision_parents"]["0157"] == ["0156"]
    assert serving["revision_parents"]["0158"] == ["0157"]
    assert serving["revision_parents"]["0159"] == ["0158"]
    assert serving["revision_parents"]["0160"] == ["0159"]
    assert serving["revision_parents"]["0162"] == ["0160"]
    assert serving["revision_parents"]["0163"] == ["0162"]
    assert serving["revision_parents"]["0164"] == ["0163"]
    assert serving["revision_parents"]["0165"] == ["0164"]
    assert serving["revision_parents"]["0166"] == ["0165"]
    assert serving["revision_parents"]["0167"] == ["0166"]
    assert serving["revision_parents"]["0168"] == ["0167"]
    assert serving["revision_parents"]["0169"] == ["0168"]
    assert serving["revision_parents"]["0170"] == ["0169"]
    assert serving["revision_parents"]["0171"] == ["0170"]
    assert serving["revision_parents"]["0172"] == ["0171"]
    assert serving["revision_parents"]["0173"] == ["0172"]
    assert serving["revision_parents"]["0174"] == ["0173"]
    assert serving["revision_parents"]["0175"] == ["0174"]
    assert serving["revision_parents"]["0176"] == ["0175"]
    assert serving["revision_parents"]["0177"] == ["0176"]
    assert serving["revision_parents"]["0178"] == ["0177"]
    assert serving["revision_parents"]["0179"] == ["0178"]
    assert serving["revision_parents"]["0180"] == ["0179"]
    assert serving["revision_parents"]["0182"] == ["0180"]
    assert serving["revision_parents"]["0183"] == ["0182"]
    assert serving["revision_parents"]["0184"] == ["0183"]
    assert serving["revision_parents"]["0185"] == ["0184"]
    assert serving["revision_parents"]["0186"] == ["0185"]
    assert serving["revision_parents"]["0188"] == ["0186"]
    assert serving["revision_parents"]["0189"] == ["0188"]
    assert serving["revision_parents"]["0196"] == ["0189"]
    assert serving["revision_parents"]["0191"] == ["0196"]
    chart_rows = load("charts/curie/files/schema-compat.json")["revisions"]
    chart = {row["revision"]: row for row in chart_rows}
    assert chart["0139"] == {
        "kind": "expand",
        "parents": ["0138"],
        "revision": "0139",
        "sha256": hashlib.sha256(MIGRATION.read_bytes()).hexdigest(),
    }


def test_no_released_window_serves_the_unreleased_candidate() -> None:
    """@spec HTTP-INVOCATION-EXECUTION-21: released catalog windows are preserved."""
    windows = load("cli/src/application_schema_windows.json")["windows"]
    assert windows
    for version, window in windows.items():
        assert "0139" not in (window.get("schema_min"), window.get("schema_head")), version
