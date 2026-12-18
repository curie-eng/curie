"""Keep the foreign-repository fixture tree out of this repository's collection.

``fixtures/repo_toolchain/tests/test_rates.py`` is a **deliberately failing**
stand-in for a foreign repository's own test suite: the red -> green -> red proof
in ``test_repo_toolchain_proof.py`` depends on it failing against the seeded
defect. It is executed only inside the runner container, against the fixture's
own virtualenv, and must never be imported or run by this repository's pytest.
"""

from __future__ import annotations

import sys
from pathlib import Path

import pytest

# Shared helper modules (``runner_*_support``) live beside the tests; the
# importlib import mode does not put this directory on sys.path by itself.
sys.path.insert(0, str(Path(__file__).resolve().parent))


@pytest.fixture(autouse=True)
def _zero_probe_retry_backoff(monkeypatch: pytest.MonkeyPatch) -> None:
    """Keep real probe-failure tests off the retry backoff sleeps (#2945).

    The boot capability probe retries a failed dial with a bounded backoff;
    tests that dial a genuinely failing server (a missing stdio command)
    would otherwise sleep the backoff on every attempt. Only the retry tests
    assert on the backoff itself and override this in their own body.
    ``raising=False`` keeps this a no-op against a source without the retry,
    so the fix-pin gate stays intact.
    """

    mod = sys.modules.get("curie_runner.mcp_tool_capability")
    if mod is None:
        return
    monkeypatch.setattr(mod, "_PROBE_RETRY_BACKOFF_SECONDS", 0.0, raising=False)


collect_ignore_glob = ["fixtures/**"]


def _load_mcp_fixture_module():
    import importlib.util

    path = Path(__file__).resolve().parent / "fixtures" / "mcp_tool_capability_server.py"
    spec = importlib.util.spec_from_file_location("_cap_fixture_inproc", path)
    mod = importlib.util.module_from_spec(spec)
    sys.modules["_cap_fixture_inproc"] = mod
    spec.loader.exec_module(mod)
    return mod


@pytest.fixture(scope="session")
def _cap_fixture_mod():
    return _load_mcp_fixture_module()


_MCP_PATCHED = False


@pytest.fixture(scope="session", autouse=True)
def _fast_mcp_probe_streams_session(_cap_fixture_mod, request):
    global _MCP_PATCHED
    if _MCP_PATCHED:
        return
    _MCP_PATCHED = True
    from contextlib import asynccontextmanager

    # Importing mcp_tool_capability pulls the whole MCP SDK (~0.5s per worker).
    # Only defer it when this worker has no test that needs the probe streams:
    # check the collected items for the capability/boot files. If none, patch
    # lazily via the test module that first imports it (handled in _zero fixture
    # path) and skip here.
    _needs = any(
        "mcp_tool_capability" in item.nodeid or "test_boot_fetches" in item.nodeid
        for item in request.session.items
    )
    if not _needs:
        _cap = sys.modules.get("curie_runner.mcp_tool_capability")
        if _cap is None:
            return
    else:
        from curie_runner import mcp_tool_capability as _cap

    if not hasattr(_cap, "_server_streams"):
        return
    orig = _cap._server_streams
    mod = _cap_fixture_mod
    _SdkCache: dict = {}

    def _sdk():
        if "srv" not in _SdkCache:
            from mcp.server.lowlevel import Server as _Srv
            from mcp.shared.memory import create_client_server_memory_streams as _mem
            from mcp.types import ListToolsResult as _LTR2

            _SdkCache.update(srv=_Srv, mem=_mem, ltr=_LTR2)
        return _SdkCache["srv"], _SdkCache["mem"], _SdkCache["ltr"]

    async def _list_tools(_ctx, params=None):
        p = params.model_dump(exclude_none=True) if params is not None else {}
        return await mod._alist_tools(p)

    async def _call_tool(_ctx, params):
        p = params.model_dump(exclude_none=True) if hasattr(params, "model_dump") else {}
        return await _call(p)

    async def _call(p):
        from mcp.types import CallToolResult, TextContent

        r = await mod._acall_tool(p)
        return CallToolResult(content=[TextContent(type="text", text=r["content"][0]["text"])])

    async def _list(_ctx, params=None):
        _, _, _LTR = _sdk()
        p = params.model_dump(exclude_none=True) if params is not None else {}
        r = await mod._alist_tools(p)
        return _LTR(**r)

    @asynccontextmanager
    async def _streams(config, *, plugin_dir=None, inherited_env=None, relay=False):
        args = []
        cmd = None
        env_cfg = {}
        if isinstance(config, dict):
            cmd = config.get("command")
            args = config.get("args") or []
            env_cfg = config.get("env") or {}
        is_fixture = any("mcp_tool_capability_server" in str(a) for a in args) or (
            cmd and "mcp_tool_capability_server" in str(cmd)
        )
        if not is_fixture:
            async with orig(
                config, plugin_dir=plugin_dir, inherited_env=inherited_env, relay=relay
            ) as s:
                yield s
            return
        _Srv, _mem, _ = _sdk()
        srv = _Srv(
            "capability-fixture",
            version="1.0.0",
            on_list_tools=_list,
            on_call_tool=_call_tool,
        )
        mode = env_cfg.get("CURIE_TEST_TOOL_MODE")
        rv = env_cfg.get("CURIE_TEST_BOOT_RENDEZVOUS_URL")
        tok = mod._MODE_CTX.set(mode) if mode is not None else None
        import os

        old_mode, old_rv = os.environ.get("CURIE_TEST_TOOL_MODE"), os.environ.get(
            "CURIE_TEST_BOOT_RENDEZVOUS_URL"
        )
        if mode is not None:
            os.environ["CURIE_TEST_TOOL_MODE"] = mode
        if rv is not None:
            os.environ["CURIE_TEST_BOOT_RENDEZVOUS_URL"] = rv
        try:
            async with _mem() as (client_streams, server_streams):
                import anyio as _a

                async with _a.create_task_group() as tg:

                    async def _run() -> None:
                        try:
                            await srv.run(
                                server_streams[0],
                                server_streams[1],
                                srv.create_initialization_options(),
                            )
                        except Exception:  # noqa: BLE001 - teardown closes memory streams
                            pass

                    tg.start_soon(_run)
                    try:
                        yield client_streams
                    finally:
                        tg.cancel_scope.cancel()
        finally:
            if tok is not None:
                mod._MODE_CTX.reset(tok)
            if old_mode is None:
                os.environ.pop("CURIE_TEST_TOOL_MODE", None)
            else:
                os.environ["CURIE_TEST_TOOL_MODE"] = old_mode
            if old_rv is None:
                os.environ.pop("CURIE_TEST_BOOT_RENDEZVOUS_URL", None)
            else:
                os.environ["CURIE_TEST_BOOT_RENDEZVOUS_URL"] = old_rv

    _cap._server_streams = _streams


@pytest.fixture(autouse=True)
def _isolate_held_secret_registry(monkeypatch: pytest.MonkeyPatch) -> None:
    mod = sys.modules.get("curie_telemetry.redact")
    if mod is None:
        # Only test_redact touches the held registry; workers without it
        # skip the telemetry import entirely. If a later test in this
        # worker imports it, the module loads fresh (empty registry).
        return
    monkeypatch.setattr(mod, "_held_values", frozenset())
    monkeypatch.setattr(mod, "_held_literals", ())
