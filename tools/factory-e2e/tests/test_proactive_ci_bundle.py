"""The harness declares the fixture's verification check in a private bundle copy."""

from __future__ import annotations

import json
import sys
from pathlib import Path

import pytest
from proactive_ci_bundle import DECLARATION, declaration_enabled, verified_bundle
from proactive_ci_transcripts import build

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "runner" / "src"))


def _runner_view(bundle: Path) -> dict:
    """What the runner's own loader makes of the bundle, shaped for the preamble."""
    from curie_runner.verification import _bundle

    lockfile_installs, checks = _bundle(bundle)
    return {
        "source": "bundle",
        "lockfile_installs": lockfile_installs,
        "unreadable": None,
        "report_status": 201,
        "checks": [
            {
                "id": c.id,
                "paths": list(c.paths),
                "command": " ".join(c.command),
                "outcome": "failed",
                "exit_status": 1,
                "install": " ".join(c.install or ()),
                "installed": True,
            }
            for c in checks
        ],
    }


def test_declaration_is_written_to_a_private_copy_and_the_example_is_untouched(tmp_path):
    before = sorted(p.relative_to(ROOT) for p in (ROOT / "examples" / "coder").rglob("*"))
    bundle = verified_bundle(ROOT, tmp_path, {})
    assert bundle != ROOT / "examples" / "coder" and bundle.parent == tmp_path
    written = json.loads((bundle / "verification" / "checks.json").read_text())
    assert written == DECLARATION
    check = written["checks"][0]
    assert written["lockfile_installs"] is True
    assert check["install"][:2] == ["npm", "ci"] and check["command"] == ["npm", "test"]
    assert not (ROOT / "examples" / "coder" / "verification").exists()
    after = sorted(p.relative_to(ROOT) for p in (ROOT / "examples" / "coder").rglob("*"))
    assert before == after


def test_declaration_off_deploys_the_example_bundle_unchanged(tmp_path):
    assert declaration_enabled({"verification_declaration": False}) is False
    assert verified_bundle(ROOT, tmp_path, {"verification_declaration": False}) == (
        ROOT / "examples" / "coder"
    )
    assert not (tmp_path / "verified-bundle").exists()


def test_declaration_flag_must_be_a_boolean():
    with pytest.raises(ValueError):
        declaration_enabled({"verification_declaration": "no"})


def test_declaration_is_accepted_by_the_runner_loader(tmp_path):
    view = _runner_view(verified_bundle(ROOT, tmp_path, {}))
    assert view["lockfile_installs"] is True and [c["id"] for c in view["checks"]] == ["vitest"]


def test_preamble_authorizes_the_lockfile_install_and_allows_the_package_index(tmp_path):
    from curie_runner.__main__ import format_workspace_preamble

    on = format_workspace_preamble(Path("/ws"), _runner_view(verified_bundle(ROOT, tmp_path, {})))
    assert "Only the declared lockfile-pinned install commands may contact a package registry" in on
    assert "Do not contact a package index" not in on
    off = format_workspace_preamble(Path("/ws"), None)
    assert "Do not contact a package index" in off


def test_live_and_scripted_installs_bind_the_declared_bundle():
    source = (ROOT / "tools" / "factory-e2e" / "proactive_ci_live.py").read_text()
    assert 'ROOT / "examples" / "coder"' not in source
    assert source.count("bundle_dir=verified_bundle(ROOT, candidate.workdir, config)") == 2


def test_transcripts_run_no_install_the_preamble_does_not_authorize(tmp_path):
    names = build(tmp_path / "tr")
    assert names
    commands = []
    for name in names:
        transcript = json.loads((tmp_path / "tr" / name).read_text())
        for exchange in transcript["exchanges"]:
            for block in exchange["message"]["content"]:
                if block["type"] == "tool_use" and block["name"] == "Bash":
                    commands.append(block["input"]["command"])
    assert any("npm test" in c for c in commands)
    assert not any("npm ci" in c or "npm install" in c or "pip install" in c for c in commands)


def test_a_failed_scripted_session_keeps_the_tool_results_the_relay_served(tmp_path, monkeypatch):
    from contextlib import contextmanager
    from types import SimpleNamespace

    import proactive_ci_live as live

    @contextmanager
    def relay(*_args, **_kwargs):
        terminal: dict = {}
        try:
            yield terminal
        finally:
            terminal.update(
                served=3, stopped=1, tool_results=[{"text": "SANDBOX_STEP_FAILED npm-test-red"}]
            )

    transcript = tmp_path / "t.json"
    transcript.write_text("{}")
    monkeypatch.setattr(live, "running_scripted_model", relay)
    candidate = SimpleNamespace(
        config=SimpleNamespace(kube_context="ctx"), namespace="ns", candidate="c"
    )
    config = {"scheduled_repair": {"transcript": str(transcript)}}
    with pytest.raises(RuntimeError):
        with live._scheduled_model(config, candidate, None, tmp_path):
            raise RuntimeError("no_pull_request")
    kept = json.loads((tmp_path / "relay.json").read_text())
    assert kept["tool_results"][0]["text"].endswith("npm-test-red") and kept["stopped"] == 1
