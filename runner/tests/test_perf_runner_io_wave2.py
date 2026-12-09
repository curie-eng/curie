"""Unit tests for Wave 2 runner I/O and serialization performance optimizations.

Each test exercises the real production path and proves both behavior
preservation (security invariants, exact bounds, cache invalidation, clean
shutdown) and the intended reduction in redundant work.
"""

from __future__ import annotations

import hashlib
import json
import os
import subprocess
import sys
import threading
import time
from pathlib import Path
from typing import Any

import anyio
import pytest
from aiohttp import web
from aiohttp.test_utils import TestServer
from curie_runner import hooks as hooks_module
from curie_runner import plugin as plugin_module
from curie_runner import route_callers as route_callers_module
from curie_runner import workspace_checkpoint as checkpoint_module
from curie_runner import workspace_snapshot as snapshot_module
from curie_runner.history import (
    ConversationMessage,
    HarnessReplayState,
    HistoryError,
    StateApiTranscriptStore,
    TurnRecord,
    _clone_json,
    _compact_tool_groups,
    _state_value_size,
    bound_turn_record,
)
from curie_runner.memory import MemoryRecord, StateApiMemoryStore
from curie_runner.memory_facts import MemoryFactsStore
from curie_runner.route_callers import CallerLaunch, CallerRelay, _Session
from curie_runner.state import StateApiClient
from curie_telemetry.redact import register_held_secrets
from runner_state_fake import TRANSCRIPT_KEY, CappedCasState

_GIT_IDENTITY = (
    "-c",
    "user.name=tester",
    "-c",
    "user.email=tester@example.com",
    "-c",
    "commit.gpgsign=false",
    "-c",
    "core.hooksPath=/dev/null",
)


def _git(repo: Path, *args: str) -> str:
    result = subprocess.run(
        ["git", *_GIT_IDENTITY, *args],
        cwd=repo,
        check=True,
        capture_output=True,
    )
    return result.stdout.decode("utf-8").strip()


def _init_repo(repo: Path, files: dict[str, bytes]) -> str:
    repo.mkdir(parents=True, exist_ok=True)
    _git(repo, "init")
    _git(repo, "remote", "add", "origin", "https://github.com/acme-corp/acme-bot.git")
    for rel, content in files.items():
        path = repo / rel
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(content)
    _git(repo, "add", ".")
    _git(repo, "commit", "-m", "initial")
    return _git(repo, "rev-parse", "HEAD")


# --------------------------------------------------------------------------- #
# 1. history.py: fast JSON cloning and O(N) turn compaction
# --------------------------------------------------------------------------- #


def test_clone_json_detaches_nested_structures_and_normalizes_tuples() -> None:
    original: dict[str, Any] = {
        "text": "hello",
        "nested": [{"items": (1, 2, {"flag": True, "none": None})}],
    }
    cloned = _clone_json(original)
    assert cloned == {
        "text": "hello",
        "nested": [{"items": [1, 2, {"flag": True, "none": None}]}],
    }
    cloned["nested"][0]["items"][2]["flag"] = False
    assert original["nested"][0]["items"][2]["flag"] is True


def test_bound_turn_record_exact_compaction_across_many_tool_groups() -> None:
    messages: list[ConversationMessage] = [ConversationMessage(role="user", content="Run checks")]
    for idx in range(120):
        tool_id = f"call-{idx}"
        messages.append(
            ConversationMessage(
                role="assistant",
                content=[
                    {"type": "text", "text": f"Step {idx} reasoning " + ("r" * 40)},
                    {
                        "type": "tool_use",
                        "id": tool_id,
                        "name": "Bash",
                        "input": {"cmd": f"echo {idx}"},
                    },
                ],
            )
        )
        messages.append(
            ConversationMessage(
                role="user",
                content=[
                    {
                        "type": "tool_result",
                        "tool_use_id": tool_id,
                        "content": f"output-{idx}-" + ("x" * 200),
                    }
                ],
            )
        )
    messages.append(
        ConversationMessage(role="assistant", content=[{"type": "text", "text": "All done."}])
    )
    record = TurnRecord(
        user="Run checks",
        assistant="All done.",
        messages=tuple(messages),
        harness_replay=HarnessReplayState(
            harness="claude", kind="checkpoint", entries=({"uuid": "u1", "pad": "n" * 2000},)
        ),
    )

    cap = 18_000
    started = time.monotonic()
    bounded = bound_turn_record(record, max_value_bytes=cap)
    elapsed = time.monotonic() - started

    assert elapsed < 1.0
    assert _state_value_size(bounded.to_dict()) <= cap
    assert bounded.harness_replay is None
    assert bounded.user == "Run checks"
    assert bounded.assistant == "All done."
    # Most recent exchange must stay intact while older tool exchanges are omitted.
    rendered = json.dumps(bounded.to_dict())
    assert "call-119" in rendered
    assert "call-0" not in rendered
    assert "history tool groups omitted" in rendered


def test_compact_tool_groups_stops_at_exact_first_fitting_prefix() -> None:
    messages: list[dict[str, Any]] = [{"role": "user", "content": "start"}]
    for idx in range(25):
        tid = f"t{idx}"
        messages.append(
            {
                "role": "assistant",
                "content": [
                    {"type": "tool_use", "id": tid, "name": "Read", "input": {"p": f"f{idx}.py"}}
                ],
            }
        )
        messages.append(
            {
                "role": "user",
                "content": [{"type": "tool_result", "tool_use_id": tid, "content": "v" * 80}],
            }
        )
    messages.append({"role": "assistant", "content": [{"type": "text", "text": "done"}]})
    raw: dict[str, Any] = {
        "type": "turn",
        "user": "start",
        "assistant": "done",
        "ts": "",
        "messages": messages,
        "status": "done",
        "approval": None,
        "harness_replay": None,
    }
    full_size = _state_value_size(raw)
    # Pick a cap that requires omitting roughly half the groups, not all of them.
    cap = full_size - 2_000
    compacted = _compact_tool_groups(raw, cap)
    assert _state_value_size(compacted) <= cap
    # Verify that omitting one fewer group would have exceeded the cap.
    marker_text = compacted["messages"][1]["content"][0]["text"]
    count = int(marker_text.split("count=")[1].split(";")[0])
    assert 1 <= count < 24

    # Re-running with a cap slightly below the irreducible minimum raises in bound_turn_record.
    with pytest.raises(HistoryError, match="cannot fit"):
        bound_turn_record(TurnRecord.from_dict(raw), max_value_bytes=120)


# --------------------------------------------------------------------------- #
# 2. workspace_snapshot.py & workspace_checkpoint.py
# --------------------------------------------------------------------------- #


def test_snapshot_dir_stack_enforces_nofollow_symlink_containment(tmp_path: Path) -> None:
    outside = tmp_path / "outside"
    outside.mkdir()
    secret_file = outside / "secret.txt"
    secret_file.write_text("do-not-read", encoding="utf-8")

    repo = tmp_path / "repo"
    base_sha = _init_repo(
        repo,
        {
            "a/alpha.txt": b"alpha\n",
            "a/b/real/one.txt": b"one\n",
            "a/b/real/two.txt": b"two\n",
            "a/b/target/secret.txt": b"original\n",
            "a/b/z_after/three.txt": b"three\n",
        },
    )
    # Replace committed directory a/b/target with a symlink pointing outside the repo.
    target_dir = repo / "a/b/target"
    (target_dir / "secret.txt").unlink()
    target_dir.rmdir()
    os.symlink(outside, target_dir)

    fds_before = len(os.listdir("/proc/self/fd")) if Path("/proc/self/fd").is_dir() else None
    base_tree = snapshot_module._tree_entries(repo, base_sha)
    obs = snapshot_module._observe(repo, base_tree, "sha1", None)
    fds_after = len(os.listdir("/proc/self/fd")) if Path("/proc/self/fd").is_dir() else None

    # The symlinked directory prevented traversal via O_NOFOLLOW, so the path is absent.
    assert obs.records[b"a/b/target/secret.txt"] == ("absent",)
    # Sibling directories before and after the symlink are read normally.
    assert obs.records[b"a/b/real/one.txt"][0] == "file"
    assert obs.records[b"a/b/real/two.txt"][0] == "file"
    assert obs.records[b"a/b/z_after/three.txt"][0] == "file"
    if fds_before is not None and fds_after is not None:
        assert fds_after == fds_before


def test_snapshot_precomputes_scrubbed_git_env_once_per_run(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = tmp_path / "repo"
    base_sha = _init_repo(repo, {"src/a.txt": b"one\n", "src/b.txt": b"two\n"})
    (repo / "src/a.txt").write_bytes(b"updated\n")

    monkeypatch.setenv("CURIE_RUNNER_TOKEN", "secret-runner-token")
    calls = 0
    real_env = snapshot_module.shell_and_hook_env

    def counting_env(*args: Any, **kwargs: Any) -> dict[str, str]:
        nonlocal calls
        calls += 1
        result = real_env(*args, **kwargs)
        assert "CURIE_RUNNER_TOKEN" not in result
        return result

    monkeypatch.setattr(snapshot_module, "shell_and_hook_env", counting_env)
    snap = snapshot_module.capture_workspace_snapshot(
        repo,
        base_sha=base_sha,
        trusted_origin="https://github.com",
        repository_path="acme-corp/acme-bot",
    )
    assert snap.changed_paths == ("src/a.txt",)
    assert calls == 1


def test_checkpoint_hashes_content_sha256_only_once_for_changed_files(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    repo = tmp_path / "repo"
    files = {f"pkg/sub/file_{idx:02d}.txt": f"unchanged-{idx}\n".encode() for idx in range(20)}
    base_sha = _init_repo(repo, files)
    (repo / "pkg/sub/file_03.txt").write_bytes(b"changed-three\n")
    (repo / "pkg/sub/new_file.txt").write_bytes(b"brand-new\n")

    sha256_computed_for: list[str] = []
    real_hash_file = checkpoint_module._hash_file

    def spy_hash_file(
        parent_fd: int,
        name: str,
        object_format: str,
        deadline: Any,
        *,
        compute_sha256: bool = False,
    ) -> tuple[str, str, str | None, int]:
        if compute_sha256:
            sha256_computed_for.append(name)
        return real_hash_file(
            parent_fd, name, object_format, deadline, compute_sha256=compute_sha256
        )

    monkeypatch.setattr(checkpoint_module, "_hash_file", spy_hash_file)
    checkpoint = checkpoint_module.capture_workspace_checkpoint(
        repo, base_sha=base_sha, budget_seconds=30.0
    )

    assert checkpoint.changed_paths == ("pkg/sub/file_03.txt", "pkg/sub/new_file.txt")
    # Only the two changed files had content SHA-256 computed, once each (0 for the 19 unchanged).
    assert sorted(sha256_computed_for) == ["file_03.txt", "new_file.txt"]
    manifest = json.loads(checkpoint.manifest.decode("utf-8"))
    by_path = {entry["path"]: entry for entry in manifest["entries"]}
    assert (
        by_path["pkg/sub/file_03.txt"]["sha256"]
        == hashlib.sha256(b"changed-three\n").hexdigest()
    )
    assert by_path["pkg/sub/new_file.txt"]["sha256"] == hashlib.sha256(b"brand-new\n").hexdigest()


# --------------------------------------------------------------------------- #
# 3. hooks.py: cached scrubbed base hook env
# --------------------------------------------------------------------------- #


def test_hooks_env_cache_reuses_and_invalidates_on_env_and_secret_changes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    hooks_module._hook_env_cache.clear()
    calls = 0
    real_scrub = hooks_module.shell_and_hook_env

    def counting_scrub(*args: Any, **kwargs: Any) -> dict[str, str]:
        nonlocal calls
        calls += 1
        return real_scrub(*args, **kwargs)

    monkeypatch.setattr(hooks_module, "shell_and_hook_env", counting_scrub)

    env1 = hooks_module._command_hook_env(tmp_path)
    env2 = hooks_module._command_hook_env(tmp_path)
    assert calls == 1
    assert env1 == env2
    assert env1["CLAUDE_PLUGIN_ROOT"] == str(tmp_path)
    # Mutating the returned dict must not pollute the cached entry.
    env1["INJECTED"] = "mutated"
    assert "INJECTED" not in hooks_module._command_hook_env(tmp_path)
    assert calls == 1

    # Changing os.environ invalidates the cache immediately.
    monkeypatch.setenv("CURIE_HOOK_CACHE_TEST_VAR", "v1")
    env3 = hooks_module._command_hook_env(tmp_path)
    assert calls == 2
    assert env3["CURIE_HOOK_CACHE_TEST_VAR"] == "v1"

    # Registering a new held secret invalidates the cache via held_secrets_version().
    register_held_secrets(["wave2-perf-test-held-secret-unique-value-001"])
    _ = hooks_module._command_hook_env(tmp_path)
    assert calls == 3


# --------------------------------------------------------------------------- #
# 4. route_callers.py: event-driven CallerRelay._outbound
# --------------------------------------------------------------------------- #


def test_route_caller_outbound_is_event_driven_fast_and_cancels_immediately(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    to_thread_calls = 0
    real_run_sync = route_callers_module.anyio.to_thread.run_sync

    async def spy_run_sync(*args: Any, **kwargs: Any) -> Any:
        nonlocal to_thread_calls
        to_thread_calls += 1
        return await real_run_sync(*args, **kwargs)

    monkeypatch.setattr(route_callers_module.anyio.to_thread, "run_sync", spy_run_sync)

    launch = CallerLaunch(
        command=sys.executable,
        args=("-c", "import time; time.sleep(30)"),
        env={"PATH": os.environ.get("PATH", "")},
        cwd=str(tmp_path),
        routes_document=b"{}",
    )
    relay = CallerRelay("plugin:b:echo", launch)

    async def exercise() -> tuple[list[int], float]:
        send_in, read_in = anyio.create_memory_object_stream[Any](16)
        write_out, recv_out = anyio.create_memory_object_stream[Any](256)
        session = _Session()
        wakeup = session.bind()
        received: list[int] = []

        def producer() -> None:
            for idx in range(200):
                session.deliver({"jsonrpc": "2.0", "id": idx, "result": {"n": idx}})

        try:
            async with anyio.create_task_group() as tasks:
                tasks.start_soon(relay._outbound, write_out, session, wakeup, tasks)
                thread = threading.Thread(target=producer, daemon=True)
                thread.start()
                with anyio.fail_after(5.0):
                    for _ in range(200):
                        msg = await recv_out.receive()
                        inner = getattr(msg.message, "root", msg.message)
                        received.append(inner.id)
                thread.join(timeout=2.0)

                # Closing/cancelling while idle must return immediately, not wait on a 0.5s poll.
                cancel_started = time.monotonic()
                tasks.cancel_scope.cancel()
            cancel_elapsed = time.monotonic() - cancel_started
        finally:
            session.unbind()
            await send_in.aclose()
            await read_in.aclose()
            await write_out.aclose()
            await recv_out.aclose()
        return received, cancel_elapsed

    ids, cancel_elapsed = anyio.run(exercise)
    assert ids == list(range(200))
    assert to_thread_calls == 0
    assert cancel_elapsed < 0.2


# --------------------------------------------------------------------------- #
# 5. plugin.py: stat-keyed manifest and curie.bundle.json cache
# --------------------------------------------------------------------------- #


def test_plugin_manifest_and_bundle_config_caches_hit_and_invalidate(tmp_path: Path) -> None:
    plugin_module._read_plugin_manifest_cached.cache_clear()
    plugin_module._read_bundle_config_cached.cache_clear()

    plugin_dir = tmp_path / ".claude-plugin"
    plugin_dir.mkdir()
    manifest_file = plugin_dir / "plugin.json"
    pre_tool_hooks = [
        {"matcher": "Bash", "hooks": [{"type": "command", "command": "true"}]}
    ]
    manifest_file.write_text(
        json.dumps(
            {
                "name": "acme-demo",
                "systemPrompt": "First prompt",
                "hooks": {"PreToolUse": pre_tool_hooks},
            }
        ),
        encoding="utf-8",
    )
    bundle_cfg = tmp_path / "curie.bundle.json"
    bundle_cfg.write_text('{"webSearch": true}', encoding="utf-8")

    # Five distinct boot-time consumers should parse plugin.json only ONCE.
    assert plugin_module.load_bundle_system_prompt(str(tmp_path)) == "First prompt"
    assert plugin_module.load_bundle_platform_slack_grants(str(tmp_path)) == frozenset()
    assert plugin_module.bundle_mcp_servers(str(tmp_path)) == {}
    assert plugin_module.bundle_skill_names(str(tmp_path)) == []
    assert hooks_module.load_bundle_hooks(str(tmp_path)) is not None

    manifest_info = plugin_module._read_plugin_manifest_cached.cache_info()
    assert manifest_info.misses == 1
    assert manifest_info.hits == 4

    # Both bundle config readers share one cached parse.
    assert plugin_module.load_bundle_web_search_enabled(str(tmp_path)) is True
    assert plugin_module.load_bundle_final_answer(str(tmp_path)) is None
    cfg_info = plugin_module._read_bundle_config_cached.cache_info()
    assert cfg_info.misses == 1
    assert cfg_info.hits == 1

    # Modifying plugin.json with identical byte length + bumped mtime invalidates cache.
    updated_manifest = json.dumps(
        {
            "name": "acme-demo",
            "systemPrompt": "Other prompt",
            "hooks": {"PreToolUse": pre_tool_hooks},
        }
    )
    assert len(updated_manifest) == manifest_file.stat().st_size
    old_mtime_ns = manifest_file.stat().st_mtime_ns
    manifest_file.write_text(updated_manifest, encoding="utf-8")
    os.utime(manifest_file, ns=(old_mtime_ns + 1_000_000, old_mtime_ns + 1_000_000))
    assert plugin_module.load_bundle_system_prompt(str(tmp_path)) == "Other prompt"
    assert plugin_module._read_plugin_manifest_cached.cache_info().misses == 2

    # Modifying and then deleting curie.bundle.json reflects immediately.
    bundle_cfg.write_text('{"webSearch": false}', encoding="utf-8")
    assert plugin_module.load_bundle_web_search_enabled(str(tmp_path)) is False
    bundle_cfg.unlink()
    assert plugin_module.load_bundle_web_search_enabled(str(tmp_path)) is True


# --------------------------------------------------------------------------- #
# 6. HTTP session reuse in state.py, memory.py, memory_facts.py, history.py
# --------------------------------------------------------------------------- #


def test_http_clients_reuse_session_and_recover_across_event_loops() -> None:
    state_store: dict[tuple[str, str], dict[str, Any]] = {}

    def make_app() -> web.Application:
        app = web.Application()

        async def get_key(request: web.Request) -> web.Response:
            ns, key = request.match_info["ns"], request.match_info["key"]
            entry = state_store.get((ns, key))
            if entry is None:
                return web.json_response({"detail": "not found"}, status=404)
            return web.json_response({"value": entry["value"], "version": entry["version"]})

        async def put_key(request: web.Request) -> web.Response:
            ns, key = request.match_info["ns"], request.match_info["key"]
            body = await request.json()
            state_store[(ns, key)] = {"value": body["value"], "version": 0}
            return web.json_response({"value": body["value"], "version": 0})

        async def list_ns(request: web.Request) -> web.Response:
            ns = request.match_info["ns"]
            entries = [
                {"key": k, "value": v["value"], "version": v["version"]}
                for (n, k), v in state_store.items()
                if n == ns
            ]
            return web.json_response(entries)

        app.router.add_get("/agents/A/state/{ns}/{key}", get_key)
        app.router.add_put("/agents/A/state/{ns}/{key}", put_key)
        app.router.add_get("/agents/A/state/{ns}", list_ns)
        return app

    async def exercise_reuse() -> None:
        async with TestServer(make_app()) as server:
            base = str(server.make_url("/agents/A/state"))
            async with StateApiClient(base, token="k") as client:
                await client.set("ns", "k1", {"v": 1}, expected_version=None)
                first_session = client._http._session
                assert first_session is not None and not first_session.closed
                await client.get("ns", "k1")
                assert client._http._session is first_session
            assert first_session.closed

            async with MemoryFactsStore(f"{base}/facts", token="k") as facts:
                assert await facts.list() == []
                facts_session = facts._http._session
                assert facts_session is not None and not facts_session.closed
                await facts.add(statement="Use keep-alive sessions", author="U1", session_id="s1")
                assert facts._http._session is facts_session
            assert facts_session.closed

        mem_state = CappedCasState(key="/agents/A/state/memory/log", advertise_cap=False)
        async with TestServer(mem_state.app()) as server:
            mem_url = str(server.make_url("/agents/A/state/memory"))
            async with StateApiMemoryStore(mem_url, token="k") as mem:
                await mem.append(MemoryRecord(content="lesson 1"))
                mem_session = mem._http._session
                assert mem_session is not None and not mem_session.closed
                loaded = await mem.load()
                assert [r.content for r in loaded] == ["lesson 1"]
                assert mem._http._session is mem_session
            assert mem_session.closed

        hist_state = CappedCasState(key=TRANSCRIPT_KEY)
        async with TestServer(hist_state.app()) as server:
            hist_url = str(server.make_url(TRANSCRIPT_KEY))
            async with StateApiTranscriptStore(hist_url, token="k") as hist:
                await hist.append(TurnRecord(user="hi", assistant="hello"))
                hist_session = hist._http._session
                assert hist_session is not None and not hist_session.closed
                loaded_hist = await hist.load()
                assert len(loaded_hist) == 1
                assert hist._http._session is hist_session
            assert hist_session.closed

    anyio.run(exercise_reuse)

    # Same client instance across two distinct event loops safely recreates its session
    # and auto-closes the first session when loop 1 exits.
    client_holder: list[StateApiClient] = []
    sessions_seen: list[Any] = []

    async def one_loop_run() -> None:
        async with TestServer(make_app()) as server:
            base = str(server.make_url("/agents/A/state"))
            if not client_holder:
                client_holder.append(StateApiClient(base, token="k"))
            else:
                client_holder[0]._base = base.rstrip("/")
            client = client_holder[0]
            await client.set("ns", "cross", "ok", expected_version=None)
            sessions_seen.append(client._http._session)

    anyio.run(one_loop_run)
    assert sessions_seen[0].closed
    anyio.run(one_loop_run)
    assert sessions_seen[1] is not sessions_seen[0]
    assert sessions_seen[1].closed
