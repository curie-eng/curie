"""Unit and stubbed-proxy checks for ``connector_hardening_acceptance``."""

from __future__ import annotations

import asyncio
import base64
import json
import time
import uuid
from collections.abc import Mapping
from pathlib import Path

import connector_hardening_acceptance as acc
import pytest
import yaml
from aiohttp import web
from aiohttp.test_utils import TestServer
from curie_connector_proxy import caller
from curie_connector_proxy import server as proxy_server
from curie_worker import caller_token, connector_grant
from identity_target import HarnessError
from nacl.signing import SigningKey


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
    pos = [("GET", "/mcp", 200), ("DELETE", "/mcp", 200), ("POST", "/mcp", 200)]
    recorded = [
        {"method": "GET", "path": "/mcp"},
        {"method": "DELETE", "path": "/mcp"},
        {"method": "POST", "path": "/mcp"},
    ]
    acc.verify_row1_outcomes(neg, 0, pos, recorded)

    bad_neg = {**neg, "dcr-register-post": 200}
    with pytest.raises(HarnessError, match="dcr-register-post"):
        acc.verify_row1_outcomes(bad_neg, 0, pos, recorded)

    with pytest.raises(HarnessError, match="upstream"):
        acc.verify_row1_outcomes(neg, 1, pos, recorded)

    with pytest.raises(HarnessError, match="positive control"):
        acc.verify_row1_outcomes(
            neg, 0, [("GET", "/mcp", 403), ("DELETE", "/mcp", 200), ("POST", "/mcp", 200)], recorded
        )

    with pytest.raises(HarnessError, match="upstream trace"):
        acc.verify_row1_outcomes(neg, 0, pos, [{"method": "GET", "path": "/mcp"}])


def test_check_runner_env_configured_passes_and_fails_when_missing_or_mismatched() -> None:
    expected = {
        acc.OTLP_HEADERS_ENV: "authorization=Basic c2VjcmV0",
        acc.OTLP_TRACES_HEADERS_ENV: "x-trace=secret-1",
        acc.CONNECTOR_TOOL_GRANT_ENV: "ccg.grant.sig",
        acc.CONTROL_ENV: "ctrl-123",
    }
    acc.check_runner_env_configured({**expected, "PATH": "/usr/bin"}, expected=expected)

    for omitted in expected:
        incomplete = {k: v for k, v in expected.items() if k != omitted}
        with pytest.raises(HarnessError, match=omitted):
            acc.check_runner_env_configured(incomplete, expected=expected)

    mismatched = {**expected, acc.OTLP_HEADERS_ENV: "authorization=Basic other"}
    with pytest.raises(HarnessError, match=acc.OTLP_HEADERS_ENV):
        acc.check_runner_env_configured(mismatched, expected=expected)


def test_check_child_env_hygiene_passes_and_fails_on_every_leaked_var() -> None:
    clean = "PATH=/usr/bin\nACME_CONTROL_ENV=ctrl-123\nCURIE_MODEL=claude-sonnet-5\n"
    acc.check_child_env_hygiene(
        clean, control_value="ctrl-123", expected_secret_fragments=["secret-token"]
    )

    for forbidden in (
        f"{acc.OTLP_HEADERS_ENV}=a=b\nACME_CONTROL_ENV=ctrl-123\n",
        f"{acc.OTLP_TRACES_HEADERS_ENV}=c=d\nACME_CONTROL_ENV=ctrl-123\n",
        f"{acc.CONNECTOR_TOOL_GRANT_ENV}=ccg.1\nACME_CONTROL_ENV=ctrl-123\n",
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


class _MemoryGrantStore:
    def __init__(self) -> None:
        self._spent: set[str] = set()

    def spend(self, jti: str, ttl_seconds: int) -> bool:
        del ttl_seconds
        if jti in self._spent:
            return False
        self._spent.add(jti)
        return True


def _mint_proxy_tokens(
    agent: str = "acme-r1",
) -> tuple[SigningKey, str, str]:
    signing = SigningKey.generate()
    seed_b64 = base64.b64encode(bytes(signing)).decode("ascii")
    exp = int(time.time()) + 300
    caller_tok = caller_token.mint(seed_b64, agent=agent, exp=exp)
    grant_tok = connector_grant.mint(
        seed_b64,
        agent=agent,
        connector=acc.RECORDER_CONNECTOR,
        tool=acc.RECORDER_TOOL,
        args=connector_grant.canonical_arguments(acc.BATCH_TOOL_ARGS),
        exp=exp,
        jti=str(uuid.uuid4()),
    )
    return signing, caller_tok, grant_tok


def _recorder_app(recorded: list[dict[str, str]]) -> web.Application:
    async def handle(request: web.Request) -> web.Response:
        await request.read()
        recorded.append({"method": request.method, "path": request.path})
        return web.json_response({"ok": True})

    app = web.Application(handler_args={"auto_decompress": False})
    app.router.add_route("*", "/{tail:.*}", handle)
    return app


def test_row1_cases_and_minted_batch_grant_against_real_proxy() -> None:
    async def _run() -> None:
        signing, caller_tok, grant_tok = _mint_proxy_tokens()
        recorded: list[dict[str, str]] = []
        store = _MemoryGrantStore()
        async with TestServer(_recorder_app(recorded)) as upstream:
            config = proxy_server.ProxyConfig(
                listen_port=0,
                upstream_port=upstream.port or 0,
                public_keys=(signing.verify_key,),
                admits=frozenset({"acme-r1"}),
                gated_tools=(f"{acc.RECORDER_CONNECTOR}/{acc.RECORDER_TOOL}",),
                connector=acc.RECORDER_CONNECTOR,
                grant_store=store,
            )
            async with TestServer(proxy_server.make_app(config)) as proxy:
                proxy_url = f"http://{proxy.host}:{proxy.port}"
                neg_statuses: dict[str, int] = {}
                for case_name, spec in acc.ROW1_CASES:
                    hdrs = acc.row1_request_headers(
                        spec, caller_token=caller_tok, grant_token=grant_tok
                    )
                    status, _ = await asyncio.to_thread(
                        acc.raw_http_request,
                        proxy_url,
                        method=spec["method"],
                        path=spec["path"],
                        headers=hdrs,
                        body=spec["body"],
                    )
                    neg_statuses[case_name] = status
                neg_count = len(recorded)
                recorded.clear()

                pos_outcomes: list[tuple[str, str, int]] = []
                positive_requests: tuple[tuple[str, str, dict[str, str], bytes | None], ...] = (
                    ("GET", "/mcp", {"X-Curie-Caller": caller_tok}, None),
                    ("DELETE", "/mcp", {"X-Curie-Caller": caller_tok}, None),
                    (
                        "POST",
                        "/mcp",
                        {
                            "X-Curie-Caller": caller_tok,
                            "X-Curie-Connector-Grant": grant_tok,
                            "Content-Type": "application/json",
                        },
                        acc.row1_batch_positive_body(),
                    ),
                )
                for method, path, hdrs, body in positive_requests:
                    status, _ = await asyncio.to_thread(
                        acc.raw_http_request,
                        proxy_url,
                        method=method,
                        path=path,
                        headers=hdrs,
                        body=body,
                    )
                    pos_outcomes.append((method, path, status))
                acc.verify_row1_outcomes(neg_statuses, neg_count, pos_outcomes, list(recorded))

    asyncio.run(_run())


def _stub_regressed_proxy(
    config: proxy_server.ProxyConfig,
    recorded: list[dict[str, str]],
    *,
    regression: str,
) -> web.Application:
    """Stub proxy keeping all sibling checks intact except one deliberately disabled guard."""

    async def handle(request: web.Request) -> web.Response:
        if request.path != "/mcp":
            return web.json_response({"error": "non_mcp"}, status=403)
        forwarded = proxy_server._forwardable(request.headers)
        if regression != "gzip-content-encoding":
            reason = proxy_server._mcp_transport_refusal(request, forwarded)
            if reason is not None:
                return web.json_response({"error": reason}, status=403)
        body = await request.read() if request.body_exists else b""
        if regression == "duplicate-case-folded-keys":
            parsed = json.loads(
                body.decode("utf-8"),
                parse_constant=proxy_server._reject_json_constant,
            )
            batch = isinstance(parsed, list)
            msgs = parsed if batch else [parsed]
            calls = tuple(
                call
                for call in (proxy_server._mcp_tool_call(m) for m in msgs)
                if call is not None
            )
        else:
            found = proxy_server._tool_calls(body, inspect_mcp=True)
            calls, batch = found.calls, found.batch

        gated = [call for call in calls if proxy_server._is_gated(config, call.name)]
        if gated:
            if batch and regression != "jsonrpc-batch-with-gated-tool":
                return web.json_response({"error": proxy_server.GRANT_BATCHED_CALL}, status=403)
            presented = request.headers.getall(proxy_server.GRANT_HEADER, [])
            if len(presented) != 1:
                return web.json_response({"error": proxy_server.GRANT_HEADER_MISSING}, status=403)
            grant = caller.verify(config.public_keys, presented[0])
            if grant is None or proxy_server._unusable(grant, "acme-r1", int(time.time())):
                return web.json_response({"error": proxy_server.GRANT_INVALID}, status=403)
            call = gated[0]
            canonical = proxy_server._canonical_arguments(call.arguments)
            if (
                grant.connector != config.connector
                or grant.tool != call.name
                or canonical is None
                or grant.args != canonical
            ):
                return web.json_response(
                    {"error": proxy_server.GRANT_ARGUMENTS_MISMATCH}, status=403
                )
            if proxy_server._grant_spent(config, grant, int(time.time())) is not None:
                return web.json_response({"error": proxy_server.GRANT_NOT_SPENT}, status=403)

        recorded.append({"method": request.method, "path": request.path})
        return web.json_response({"ok": True})

    app = web.Application(handler_args={"auto_decompress": False})
    app.router.add_route("*", "/{tail:.*}", handle)
    return app


@pytest.mark.parametrize(
    "changed_case",
    (
        "gzip-content-encoding",
        "duplicate-case-folded-keys",
        "jsonrpc-batch-with-gated-tool",
    ),
)
def test_row1_changed_cases_fail_when_target_guard_regresses(changed_case: str) -> None:
    async def _run() -> None:
        signing, caller_tok, grant_tok = _mint_proxy_tokens()
        recorded: list[dict[str, str]] = []
        config = proxy_server.ProxyConfig(
            listen_port=0,
            upstream_port=0,
            public_keys=(signing.verify_key,),
            admits=frozenset({"acme-r1"}),
            gated_tools=(f"{acc.RECORDER_CONNECTOR}/{acc.RECORDER_TOOL}",),
            connector=acc.RECORDER_CONNECTOR,
            grant_store=_MemoryGrantStore(),
        )
        spec = dict(acc.ROW1_CASES)[changed_case]
        stub_app = _stub_regressed_proxy(config, recorded, regression=changed_case)
        async with TestServer(stub_app) as stub:
            stub_url = f"http://{stub.host}:{stub.port}"
            hdrs = acc.row1_request_headers(
                spec, caller_token=caller_tok, grant_token=grant_tok
            )
            status, _ = await asyncio.to_thread(
                acc.raw_http_request,
                stub_url,
                method=spec["method"],
                path=spec["path"],
                headers=hdrs,
                body=spec["body"],
            )
            assert status == 200
            assert len(recorded) == 1
            with pytest.raises(HarnessError, match=changed_case):
                acc.verify_row1_outcomes(
                    {changed_case: status},
                    len(recorded),
                    [],
                    [],
                )

    asyncio.run(_run())


def test_row3_rejects_missing_runner_config_or_regressed_child_scrub() -> None:
    expected: Mapping[str, str] = {
        acc.OTLP_HEADERS_ENV: "authorization=Basic c2VjcmV0",
        acc.OTLP_TRACES_HEADERS_ENV: "x-trace=secret-1",
        acc.CONNECTOR_TOOL_GRANT_ENV: "ccg.valid.grant",
        acc.CONTROL_ENV: "acme-control-1",
    }
    acc.check_runner_env_configured(expected, expected=expected)
    acc.check_child_env_hygiene(
        "PATH=/usr/bin\nACME_CONTROL_ENV=acme-control-1\n",
        control_value="acme-control-1",
        expected_secret_fragments=[
            expected[acc.OTLP_HEADERS_ENV],
            expected[acc.OTLP_TRACES_HEADERS_ENV],
            expected[acc.CONNECTOR_TOOL_GRANT_ENV],
        ],
    )

    with pytest.raises(HarnessError):
        acc.check_runner_env_configured({acc.CONTROL_ENV: "acme-control-1"}, expected=expected)

    regressed_child_env = "\n".join(
        [
            "PATH=/usr/bin",
            f"{acc.OTLP_HEADERS_ENV}={expected[acc.OTLP_HEADERS_ENV]}",
            f"{acc.CONTROL_ENV}={expected[acc.CONTROL_ENV]}",
        ]
    )
    with pytest.raises(HarnessError, match=acc.OTLP_HEADERS_ENV):
        acc.check_child_env_hygiene(
            regressed_child_env,
            control_value=expected[acc.CONTROL_ENV],
            expected_secret_fragments=[expected[acc.CONNECTOR_TOOL_GRANT_ENV]],
        )
