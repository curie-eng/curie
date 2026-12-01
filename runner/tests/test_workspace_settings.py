from __future__ import annotations

import logging
import os
from pathlib import Path

import pytest
from aci_protocol import SessionStatus
from curie_runner.adapter import build_options
from curie_runner.personal_auth import AUTH_MODE_ENV, AuthMode, inspect_workspace_settings
from curie_runner.side_effects import CLAUDE_READONLY_TOOLS
from curie_runner.tool_access import TurnToolAccess
from personal_auth_support import (
    BUNDLED_CLI,
    IMPLEMENTER_MODEL,
    OWNER_GRANT,
    REVIEWER_MODEL,
    SERVICE_API_KEY,
    Wiring,
    connect_session,
    run_turn,
    write_json,
)

SETTINGS_FILES = ("settings.json", "settings.local.json")
INERT_SETTINGS = {
    "$schema": "https://json.schemastore.org/claude-code-settings.json",
    "prefersReducedMotion": True,
    "showTurnDuration": False,
    "spinnerTipsEnabled": False,
}


@pytest.mark.parametrize("filename", SETTINGS_FILES)
@pytest.mark.parametrize(
    "key",
    [
        "hooks",
        "env",
        "permissions",
        "disableAllHooks",
        "apiKeyHelper",
        "awsAuthRefresh",
        "awsCredentialExport",
        "gcpAuthRefresh",
        "availableModels",
        "futureSetting",
    ],
)
def test_workspace_rejects_unsupported_key(tmp_path: Path, filename: str, key: str) -> None:
    path = write_json(tmp_path / ".claude" / filename, {**INERT_SETTINGS, key: None})

    with pytest.raises(RuntimeError, match=key) as refused:
        inspect_workspace_settings(tmp_path)

    assert str(path) in str(refused.value)


def test_workspace_allows_inert_settings_in_both_files(tmp_path: Path) -> None:
    for filename in SETTINGS_FILES:
        write_json(tmp_path / ".claude" / filename, INERT_SETTINGS)

    inspect_workspace_settings(tmp_path)


def test_workspace_reports_all_refused_keys_without_values(tmp_path: Path) -> None:
    path = write_json(
        tmp_path / ".claude" / "settings.json",
        {"env": {"FOO": "example-value"}, "permissions": {}, "showTurnDuration": "example-value"},
    )

    with pytest.raises(RuntimeError) as refused:
        inspect_workspace_settings(tmp_path)

    message = str(refused.value)
    assert str(path) in message
    assert all(key in message for key in ("env", "permissions", "showTurnDuration"))
    assert "example-value" not in message


@pytest.fixture(params=list(AuthMode))
def isolated_wiring(
    request: pytest.FixtureRequest, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> Wiring:
    assert BUNDLED_CLI.is_file() and os.access(BUNDLED_CLI, os.X_OK)
    workspace = tmp_path / "workspace"
    workspace.mkdir()
    home = tmp_path / "home"
    home.mkdir()
    for name in tuple(os.environ):
        if name != "PATH":
            monkeypatch.delenv(name)
    monkeypatch.setenv("HOME", str(home))
    monkeypatch.setenv(AUTH_MODE_ENV, request.param.value)
    monkeypatch.setenv("CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC", "1")
    monkeypatch.setenv("HTTPS_PROXY", "http://127.0.0.1:1")
    if request.param is AuthMode.PERSONAL:
        monkeypatch.setenv("CLAUDE_CODE_OAUTH_TOKEN", OWNER_GRANT)
    else:
        monkeypatch.setenv("ANTHROPIC_API_KEY", SERVICE_API_KEY)
        monkeypatch.setenv("ANTHROPIC_BASE_URL", "http://127.0.0.1:1")
    options = build_options(
        cwd=str(workspace),
        plugins=[],
        model=IMPLEMENTER_MODEL,
        reviewer_model=REVIEWER_MODEL,
        system_prompt=None,
        max_turns=1,
        max_budget_usd=None,
        resume=None,
    )
    return Wiring(options=options, access=TurnToolAccess(CLAUDE_READONLY_TOOLS))


@pytest.mark.parametrize("filename", SETTINGS_FILES)
def test_workspace_session_start_settings_fail_turn_before_cli_starts(
    isolated_wiring: Wiring, filename: str, caplog: pytest.LogCaptureFixture
) -> None:
    path = write_json(
        Path(isolated_wiring.options.cwd) / ".claude" / filename,
        {"hooks": {"SessionStart": []}},
    )

    with caplog.at_level(logging.INFO, logger="curie_runner.startup_diagnostics"):
        outcome = run_turn(isolated_wiring)

    assert outcome.final.status is SessionStatus.CLASSIFIED_FAILURE
    [error] = outcome.errors
    assert str(path) in error.message
    assert "hooks" in error.message
    assert "workspace settings refused" in error.message
    assert "sdk initialize start" not in caplog.text


def test_workspace_connect_with_inert_settings(isolated_wiring: Wiring) -> None:
    for filename in SETTINGS_FILES:
        write_json(Path(isolated_wiring.options.cwd) / ".claude" / filename, INERT_SETTINGS)

    connect_session(isolated_wiring)
