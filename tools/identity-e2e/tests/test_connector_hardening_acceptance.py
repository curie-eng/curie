"""Pure checks for ``connector_hardening_acceptance``."""

from __future__ import annotations

from pathlib import Path

import connector_hardening_acceptance as acc
import pytest
import yaml
from identity_target import HarnessError


def test_resolve_runner_tag_defaults_to_image_tag() -> None:
    assert acc.resolve_runner_tag("tag-1", None) == "tag-1"
    assert acc.resolve_runner_tag("tag-1", "") == "tag-1"
    assert acc.resolve_runner_tag("tag-1", "runner-2") == "runner-2"


def test_image_pull_policy_handles_registry_and_local_tags() -> None:
    assert acc.image_pull_policy("") == ("", "Never")
    assert acc.image_pull_policy("ghcr.io/curie-eng/") == ("ghcr.io/curie-eng/", "IfNotPresent")


def test_build_recorder_connectors_yaml_has_no_placeholders_and_valid_port() -> None:
    rendered = acc.build_recorder_connectors_yaml("curie-api:latest")
    assert "${" not in rendered
    parsed = yaml.safe_load(rendered)
    spec = parsed["connectors"][acc.RECORDER_CONNECTOR]
    assert spec["image"] == "curie-api:latest"
    assert spec["port"] == 8000
    assert "RECORDER_B64" in spec["env"]


def test_verify_row1_outcomes_accepts_expected_and_rejects_leaks() -> None:
    neg = {name: 403 for name, _ in acc.ROW1_CASES}
    pos = [("GET", "/mcp", 200), ("DELETE", "/mcp", 200)]
    recorded = [{"method": "GET", "path": "/mcp"}, {"method": "DELETE", "path": "/mcp"}]
    acc.verify_row1_outcomes(neg, 0, pos, recorded)

    bad_neg = {**neg, "dcr-register-post": 200}
    with pytest.raises(HarnessError, match="dcr-register-post"):
        acc.verify_row1_outcomes(bad_neg, 0, pos, recorded)

    with pytest.raises(HarnessError, match="upstream"):
        acc.verify_row1_outcomes(neg, 1, pos, recorded)

    with pytest.raises(HarnessError, match="positive control"):
        acc.verify_row1_outcomes(neg, 0, [("GET", "/mcp", 403), ("DELETE", "/mcp", 200)], recorded)

    with pytest.raises(HarnessError, match="upstream trace"):
        acc.verify_row1_outcomes(neg, 0, pos, [{"method": "GET", "path": "/mcp"}])


def test_check_child_env_hygiene_passes_and_fails_on_every_leaked_var() -> None:
    clean = "PATH=/usr/bin\nACME_CONTROL_ENV=ctrl-123\nCURIE_MODEL=claude-sonnet-5\n"
    acc.check_child_env_hygiene(
        clean, control_value="ctrl-123", expected_secret_fragments=["secret-token"]
    )

    for forbidden in (
        f"{acc.OTLP_HEADERS_ENV}=a=b\nACME_CONTROL_ENV=ctrl-123\n",
        f"{acc.OTLP_TRACES_HEADERS_ENV}=c=d\nACME_CONTROL_ENV=ctrl-123\n",
        f"{acc.CONNECTOR_TOOL_GRANT_ENV}=ctg.1\nACME_CONTROL_ENV=ctrl-123\n",
        "CURIE_CALLER_PROXY_GRANT_STORE_PASSWORD=pw\nACME_CONTROL_ENV=ctrl-123\n",
        "CURIE_CONNECTOR_GRANT_STORE_PASSWORD=pw\nACME_CONTROL_ENV=ctrl-123\n",
        "OTHER=secret-token\nACME_CONTROL_ENV=ctrl-123\n",
        "PATH=/usr/bin\n",
    ):
        with pytest.raises(HarnessError):
            acc.check_child_env_hygiene(
                forbidden, control_value="ctrl-123", expected_secret_fragments=["secret-token"]
            )


def test_parse_env_output_preserves_equals_and_ignores_noise() -> None:
    parsed = acc.parse_env_output(
        "not-a-var\n=missing-key\nCURIE_TOKEN=a=b==\nEMPTY=\n"
    )
    assert parsed == {"CURIE_TOKEN": "a=b==", "EMPTY": ""}


def test_release_scoped_resources_cover_namespace_priority_and_policies() -> None:
    scoped = dict(acc.release_scoped_resources("ns-test", "rel-test"))
    assert scoped["namespace"] == ["ns-test"]
    assert scoped["priorityclass"] == ["ns-test-platform", "ns-test-sandbox"]
    assert "rel-test-runner-resources" in scoped["validatingadmissionpolicy"]
    assert "rel-test-worker-secrets" in scoped["validatingadmissionpolicybinding"]


def test_row2_prove_args_match_ticket_scenario_fields() -> None:
    args = acc.row2_prove_args("agent-r2", wait=120.0)
    assert args.flag_agent == "agent-r2"
    assert args.control_agent is None
    assert args.sender != args.second_sender
    assert args.outsider
    assert args.wait == 120.0


def test_write_gated_bundle_manifest_persists_route_gate(tmp_path: Path) -> None:
    plugin_dir = tmp_path / ".claude-plugin"
    plugin_dir.mkdir(parents=True)
    manifest_file = plugin_dir / "plugin.json"
    manifest_file.write_text('{"name": "probe"}\n', encoding="utf-8")

    updated = acc.write_gated_bundle_manifest(tmp_path, [(acc.RECORDER_GATE, acc.RECORDER_ROUTE)])
    assert acc.RECORDER_ROUTE in str(updated)
    assert acc.RECORDER_GATE in manifest_file.read_text(encoding="utf-8")
