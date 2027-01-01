"""Installed schema serving owner, @spec PROTECTED-HOOK-SOURCE-2/10."""

from __future__ import annotations

import importlib
import importlib.util
import json
import shutil
import subprocess
import sys
import zipfile
from pathlib import Path
from typing import Any

import pytest
from alembic.script import ScriptDirectory

ROOT = Path(__file__).resolve().parents[3]
RESOURCE = Path("packages/protected-hooks/src/curie_protected_hooks/schema_serving.json")


def shared() -> Any:
    """@spec PROTECTED-HOOK-SOURCE-2."""
    assert importlib.util.find_spec("curie_protected_hooks.schema_serving") is not None, (
        "SOURCE-2 installed application-independent serving decision is missing"
    )
    return importlib.import_module("curie_protected_hooks.schema_serving")


def graph_payload() -> dict[str, Any]:
    """@spec PROTECTED-HOOK-SOURCE-2."""
    script = ScriptDirectory(str(ROOT / "apps/api/alembic"))
    candidate = json.loads((ROOT / "cli/src/application_schema_windows.json").read_text())[
        "candidate"
    ]
    graph = {}
    for revision in script.walk_revisions():
        parent = revision.down_revision
        graph[revision.revision] = (
            list(parent) if isinstance(parent, (list, tuple)) else ([parent] if parent else [])
        )
    return dict(**candidate, revision_parents=graph)


@pytest.mark.parametrize(
    "current,expected",
    [
        (None, False),
        ("0075", False),
        ("0076", False),
        ("0077", True),
        # #2911: 0101 tenant-scopes the core tables the app reads, so the
        # revisions below it are refused. #4397's trigger label expand (0105)
        # is the minimum: this image reads its columns, so 0103 is refused.
        ("0082", False),
        ("0100", False),
        ("0101", False),
        ("0102", False),
        ("0103", False),
        ("0108", False),
        ("0122", False),
        ("0123", False),
        ("0130", False),
        # @spec HTTP-PRINCIPAL-ADOPTION-V1-2/9: authority ORM reads require 0132.
        ("0131", False),
        ("0136", False),
        # @spec AGENT-ROLE-PERSISTENCE-V1-9: policy ORM requires 0133.
        ("0132", False),
        # @spec HTTP-APPROVAL-CONTINUITY-5: approval ORM requires 0137.
        ("0133", False),
        # @spec HTTP-INVOCATION-EXECUTION-21: Grid reports write the 0139 namespace kind.
        ("0137", False),
        # @spec AUTOMATED-REMEDIATION-15: 0138 only widens a CHECK below the floor.
        ("0138", False),
        ("0139", False),
        # #5067: the stable deadline backport alone has none of the feature tables.
        ("0140", False),
        ("0141", False),
        ("0143", False),
        ("0144", False),
        ("0145", False),
        ("0146", False),
        ("0147", False),
        ("0148", False),
        # @spec CONNECTOR-REQUESTER-1: agent ORM reads require the 0151 columns.
        ("0149", False),
        ("0151", False),
        ("0152", False),
        # Approval ORM reads require the 0153 selection columns.
        ("0153", False),
        ("0154", False),
        # Dynamic approval answers require the 0156 answer gate.
        ("0156", False),
        # 0157 adds factory Slack tables, 0158 adds GitHub host namespaces,
        # 0159 adds the execution owner columns, 0160 adds the personal
        # custody table and enrollment fence, and 0162 adds the agent version
        # result policy columns. Factory CI observations require the 0163
        # table, which stays below this floor. Cached facts and request
        # delivery require the 0164 tables, which stay below this floor.
        # Owner coding profiles and tenant policies require 0165, which stays
        # below this floor. Slack kickoff thread origin reads require 0166,
        # which stays below this floor. 0167 adds the execution request
        # completion contract columns this candidate reads.
        ("0157", False),
        ("0158", False),
        ("0159", False),
        ("0160", False),
        ("0162", False),
        ("0163", False),
        ("0164", False),
        ("0165", False),
        ("0166", False),
        ("0167", False),
        ("0168", False),
        ("0169", False),
        ("0170", False),
        ("0171", False),
        ("0172", False),
        ("0173", False),
        ("0174", False),
        ("0175", False),
        ("0176", False),
        ("0177", False),
        ("0178", False),
        ("0179", False),
        ("0180", False),
        ("0182", False),
        ("0183", False),
        ("0184", False),
        ("0185", False),
        ("0186", False),
        ("0188", False),
        ("0189", False),
        ("0196", False),
        ("0191", False),
        ("0194", False),
        ("0195", False),
        ("0193", False),
        ("0197", False),
        ("0198", False),
        ("0199", False),
        ("0200", False),
        ("0201", False),
        ("0202", False),
        ("0203", False),
        ("0204", False),
        ("0205", False),
        ("0206", False),
        ("0207", False),
        ("0208", False),
        ("0209", False),
        ("0210", False),
        ("0211", False),
        ("0212", False),
        ("0213", False),
        ("0214", False),
        ("0215", False),
        ("0219", False),
        ("0222", True),
        ("0000", True),
        ("future-expand", True),
    ],
)
def test_installed_candidate_decision_preserves_unknown_revision_policy(
    current: str | None, expected: bool
) -> None:
    """@spec PROTECTED-HOOK-SOURCE-2."""
    module = shared()
    metadata = module.load_metadata()
    assert (
        module.can_serve(current, metadata.window, metadata.known_revisions, metadata.parents)
        is expected
    )
    from curie_api import schema_compat

    assert (
        schema_compat.can_serve(current, schema_compat.load_window(), schema_compat.load_kinds())
        is expected
    )


def test_candidate_window_requires_schema_for_decision_closure() -> None:
    """@spec CONNECTOR-REQUESTER-1: agent ORM reads require the 0151 requester columns.

    Approval ORM reads require the 0154 reminder cursor, and dynamic approval
    answers require the 0156 answer gate. The factory Slack progress loop reads
    the 0157 tables, and the code host link route writes the github_host kind
    0158 allows. Execution owner reads require 0159, personal custody reads
    and enrollment fences require 0160. Factory CI observations require the
    0163 table. Cached facts and request delivery require the 0164 tables, which
    stay below this floor. Owner coding profiles and tenant policies require
    0165, which stays below this floor. Slack kickoff thread origin reads
    require 0166, which stays below this floor. Intake notice storage requires 0168,
    which stays below this floor. Requester selection columns require 0169,
    which stays below this floor. Refusal posts require 0170, which stays
    below this floor. Factory retry allowance columns require 0172, which stays
    below this floor. Publication candidate retention requires 0173, which stays below
    this floor. Factory resource gate columns require 0174, which stays below
    this floor. Publication recovery requests require 0175, which stays below
    this floor. Operator retry records require 0176.
    Enrollment inactive intake notices require 0177.
    The factory Slack progress card requires 0178.
    GitHub account link states and display labels require 0179.
    Slack account display labels require 0180.
    Guarded automatic retry dispatch times require 0182.
    Grant notices require 0183.
    Factory question rounds require 0184.
    Learned memory rules require 0185.
    The plain feedback cap requires 0186.
    The triage schema removal, a contract revision, requires 0188, the floor.
    Connector decision facts require the 0198 schema.
    Hosted connector registrations require the 0199 schema.
    Connector approval redemptions require the 0200 schema.
    Hosted connector peer configuration requires the 0201 schema.
    Source-ticket provenance requires the 0202 schema.
    Reading sealed execution input requires schema revision 0195.
    Maintenance refusal settlement requires 0197.
    The 0203 merge revision joins both chains.
    Factory autonomy policy (ADR 0299) requires 0204.
    Scheduled CI intake (ADR 0299) requires 0205.
    Publication scope verdicts (ADR 0299) require 0207.
    Closure of decisions after binding removal requires 0208.
    Addressed factory question rounds require 0209.
    Reply wire 1.5 opt-in reads require 0210.
    HTTP answer policy versioning requires 0211.
    Channel turn records require 0212.
    Co-worker teams and work types (ADR 0307) require 0213 and 0214.
    Reply wire 1.6 opt-in and the approval status outbox (ADR 0309) require 0215.
    The settled no-change ending requires 0222, the floor.
    """
    window = shared().load_metadata().window
    assert window.schema_min == "0222"
    assert window.schema_head == "0222"


@pytest.mark.parametrize("mutation", ["bounds", "parent", "cycle", "duplicate", "type"])
def test_malformed_metadata_refuses_with_safe_category(mutation: str) -> None:
    """@spec PROTECTED-HOOK-SOURCE-2."""
    module = shared()
    payload = dict(
        schema_min="base", schema_head="head", revision_parents={"base": [], "head": ["base"]}
    )
    if mutation == "bounds":
        payload["schema_min"] = "not-present"
    elif mutation == "parent":
        payload["revision_parents"]["head"] = ["untrusted-input"]
    elif mutation == "cycle":
        payload["revision_parents"]["base"] = ["head"]
    elif mutation == "type":
        payload["revision_parents"]["head"] = "base"
    raw = json.dumps(payload).encode()
    if mutation == "duplicate":
        raw = (
            b'{"schema_min":"base","schema_min":"untrusted-input",'
            b'"schema_head":"head","revision_parents":{"base":[],"head":["base"]}}'
        )
    with pytest.raises(module.SchemaServingUnavailable) as caught:
        module.parse_metadata(raw)
    assert caught.value.code == "schema_metadata_invalid"
    assert "untrusted-input" not in str(caught.value)


def test_multiple_parent_metadata_and_first_parent_serving_preserve_shortcuts(
    tmp_path: Path,
) -> None:
    """@spec PROTECTED-HOOK-SOURCE-2."""
    module = shared()
    parents = dict(base=[], left=["base"], right=["base"], merge=["left", "right"], head=["merge"])
    paths = tmp_path / "versions"
    paths.mkdir()
    for revision, links in parents.items():
        parent = tuple(links) if len(links) > 1 else links[0] if links else None
        (paths / f"{revision}.py").write_text(
            f"revision={revision!r}\ndown_revision={parent!r}\nbranch_labels=None\ndepends_on=None\n"
        )
    script = ScriptDirectory(str(tmp_path))
    from curie_api import schema_compat

    for minimum, expected_merge in (("left", True), ("right", False)):
        metadata = module.parse_metadata(
            json.dumps(
                dict(schema_min=minimum, schema_head="head", revision_parents=parents)
            ).encode()
        )
        assert metadata.parents["merge"] == ("left", "right")
        assert module.can_serve("head", metadata.window, metadata.known_revisions, metadata.parents)
        assert module.can_serve(
            minimum, metadata.window, metadata.known_revisions, metadata.parents
        )
        assert (
            module.can_serve("merge", metadata.window, metadata.known_revisions, metadata.parents)
            is expected_merge
        )
        assert (
            schema_compat.can_serve(
                "merge", schema_compat.AppWindow(minimum, "head"), parents, script
            )
            is expected_merge
        )
        with pytest.raises(TypeError):
            metadata.parents["merge"] = ("right",)
    historical = module.AppWindow("0041", "0041")
    assert module.can_serve(
        "0042", historical, {"0040", "0041"}, dict({"0040": (), "0041": ("0040",)})
    )
    assert not module.can_serve(
        "0040", historical, {"0040", "0041"}, dict({"0040": (), "0041": ("0040",)})
    )


def test_installed_resource_exactly_matches_actual_graph_and_frozen_windows() -> None:
    """@spec PROTECTED-HOOK-SOURCE-2."""
    module = shared()
    payload = graph_payload()
    assert json.loads((ROOT / RESOURCE).read_text()) == payload
    metadata = module.load_metadata()
    assert metadata.parents == {
        revision: tuple(parents) for revision, parents in payload["revision_parents"].items()
    }
    assert metadata.known_revisions == frozenset(payload["revision_parents"])
    frozen = json.loads(
        (ROOT / "apps/api/tests/fixtures/source_schema_prior_windows.json").read_text()
    )
    windows = json.loads((ROOT / "cli/src/application_schema_windows.json").read_text())["windows"]
    assert {version: windows[version] for version in frozen} == frozen


def test_api_exports_one_shared_window_class() -> None:
    """@spec PROTECTED-HOOK-SOURCE-2."""
    module = shared()
    from curie_api import schema_compat

    assert schema_compat.AppWindow is module.AppWindow
    assert schema_compat.load_window() == module.load_metadata().window


def _write_source_wheel(wheel: Path) -> None:
    """Build an equivalent wheel without a network-resolved build backend."""
    source = ROOT / "packages/protected-hooks/src"
    dist_info = "curie_protected_hooks-0.0.0.dist-info"
    records = []
    with zipfile.ZipFile(wheel, "w", zipfile.ZIP_DEFLATED) as archive:
        for path in sorted((source / "curie_protected_hooks").rglob("*")):
            if not path.is_file():
                continue
            arcname = path.relative_to(source).as_posix()
            archive.write(path, arcname)
            records.append(f"{arcname},,")
        archive.writestr(
            f"{dist_info}/METADATA",
            "Metadata-Version: 2.1\nName: curie-protected-hooks\nVersion: 0.0.0\n",
        )
        archive.writestr(
            f"{dist_info}/WHEEL",
            "Wheel-Version: 1.0\nGenerator: test\nRoot-Is-Purelib: true\nTag: py3-none-any\n",
        )
        records.append(f"{dist_info}/METADATA,,")
        records.append(f"{dist_info}/WHEEL,,")
        records.append(f"{dist_info}/RECORD,,")
        archive.writestr(f"{dist_info}/RECORD", "\n".join(records) + "\n")


def test_built_installed_wheel_loads_without_api_worker_or_alembic(tmp_path: Path) -> None:
    """@spec PROTECTED-HOOK-SOURCE-2."""
    shared()
    wheels = tmp_path / "wheels"
    wheels.mkdir()
    build = subprocess.run(
        ["uv", "build", "packages/protected-hooks", "--wheel", "--out-dir", str(wheels)],
        cwd=ROOT,
        capture_output=True,
        text=True,
        timeout=60,
    )
    if build.returncode != 0 and "hatchling was not found in the cache" in build.stderr:
        wheel = wheels / "curie_protected_hooks-0.0.0-py3-none-any.whl"
        _write_source_wheel(wheel)
    else:
        assert build.returncode == 0, build.stderr
        (wheel,) = wheels.glob("*.whl")
    installed = tmp_path / "installed"
    install = subprocess.run(
        ["uv", "pip", "install", "--no-deps", "--target", str(installed), str(wheel)],
        cwd=ROOT,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert install.returncode == 0, install.stderr
    program = '''
import importlib.abc, sys
sys.path.insert(0, sys.argv[1])
class RejectApplications(importlib.abc.MetaPathFinder):
    """@spec PROTECTED-HOOK-SOURCE-2."""
    def find_spec(self, fullname, path=None, target=None):
        """@spec PROTECTED-HOOK-SOURCE-2."""
        if fullname.split('.')[0] in ('curie_api','curie_worker','alembic'):
            raise ImportError('forbidden_application_import')
sys.meta_path.insert(0,RejectApplications())
try: import curie_api
except ImportError: pass
else: raise AssertionError('import boundary sentinel failed')
from curie_protected_hooks.schema_serving import load_metadata,can_serve
metadata=load_metadata()
assert can_serve(metadata.window.schema_head,metadata.window,
                 metadata.known_revisions,metadata.parents)
assert can_serve('future-expand',metadata.window,metadata.known_revisions,metadata.parents)
assert 'curie_api' not in sys.modules and 'alembic' not in sys.modules
'''
    result = subprocess.run(
        [sys.executable, "-I", "-c", program, str(installed)],
        cwd=tmp_path,
        capture_output=True,
        text=True,
        timeout=15,
    )
    assert result.returncode == 0, result.stderr


@pytest.mark.parametrize("checker", ["check-schema-window.py", "check-alembic-revisions.py"])
def test_actual_checker_refuses_corrupted_shared_runtime_graph(
    tmp_path: Path, checker: str
) -> None:
    """@spec PROTECTED-HOOK-SOURCE-2."""
    paths = [
        "scripts/" + checker,
        "apps/api/src/curie_api/schema_compat.json",
        "apps/api/src/curie_api/revision_kinds.json",
        "cli/src/application_schema_windows.json",
        "charts/curie/Chart.yaml",
        "charts/curie/files/schema-compat.json",
        "docs/architecture-atlas/versions.json",
    ]
    for name in paths:
        target = tmp_path / name
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(ROOT / name, target)
    shutil.copytree(ROOT / "apps/api/alembic", tmp_path / "apps/api/alembic")
    # Alembic's environment imports curie_api; keep the copied checker isolated
    # by resolving that import from beside the script rather than PYTHONPATH.
    shutil.copytree(
        ROOT / "apps/api/src/curie_api", tmp_path / "scripts" / "curie_api"
    )
    resource = tmp_path / RESOURCE
    resource.parent.mkdir(parents=True, exist_ok=True)
    payload = graph_payload()
    resource.write_text(json.dumps(payload, indent=2, sort_keys=True) + "\n")
    command = [sys.executable, str(tmp_path / "scripts" / checker)]
    if checker == "check-schema-window.py":
        command += ["--repo-root", str(tmp_path)]
        # The schema window gate reads a released window from its release tag,
        # so the copied tree is a git repository tagged v<appVersion>.
        app_version = next(
            line.split(":", 1)[1].strip().strip("\"'").removeprefix("v")
            for line in (tmp_path / "charts/curie/Chart.yaml").read_text().splitlines()
            if line.strip().startswith("appVersion:")
        )
        git = [
            "git",
            "-c", "user.name=Schema Serving Test",
            "-c", "user.email=schema-serving@example.invalid",
            "-c", "commit.gpgsign=false",
            "-c", "tag.gpgsign=false",
            "-c", "core.hooksPath=/dev/null",
            "-C", str(tmp_path),
        ]
        subprocess.run(["git", "init", "-q", str(tmp_path)], check=True)
        subprocess.run([*git, "add", "-A"], check=True)
        subprocess.run([*git, "commit", "-q", "-m", f"release {app_version}"], check=True)
        subprocess.run([*git, "tag", f"v{app_version}"], check=True)
    healthy = subprocess.run(
        command, cwd=tmp_path, capture_output=True, text=True, timeout=15
    )
    assert healthy.returncode == 0, healthy.stderr
    payload["revision_parents"]["0076"] = []
    resource.write_text(json.dumps(payload, indent=2, sort_keys=True) + "\n")
    invalid = subprocess.run(
        command, cwd=tmp_path, capture_output=True, text=True, timeout=15
    )
    assert invalid.returncode == 1, "SOURCE-2 checker silently accepts corrupted installed ancestry"
