"""Static-pool qualification: real shell supervisors running the real runner.

Each shell is ``python -m curie_shell_supervisor`` in its own process, serving
TLS with a throwaway CA, and its child is the real ``python -m curie_runner``
on the fake model. The worker side is the real ``SandboxSubstrate``,
``StaticPoolSandboxClient`` and ``RunnerClient`` against real Valkey. Only the
state API is a stand-in: one aiohttp app holding transcript keys with the
real API's GET, append and compare-and-set shapes, so history survives the
recycling of a shell exactly as it would against the platform.
"""

from __future__ import annotations

import asyncio
import base64
import dataclasses
import gzip
import io
import json
import os
import sys
import tarfile
import threading
import time
import uuid
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any

import pytest
import redis
from aci_protocol import Event, SessionStatus
from aiohttp import web
from curie_test_support.static_shell import (
    CONTROL_TOKEN,
    ShellTls,
    SupervisorProcess,
    free_port,
    make_shell_tls,
    wait_until,
)
from curie_test_support.valkey import VALKEY_HOST, VALKEY_PORT, VALKEY_PW, connect_or_skip
from curie_worker.runner_client import RunnerClient, RunnerError
from curie_worker.sandbox import (
    AffinityStore,
    SandboxSubstrate,
    StaticPoolSandboxClient,
    StaticShellSlot,
    SubstrateConfig,
    shell_ssl_context,
)
from curie_worker.sandbox.quota import capacity_rejection_is_valid
from curie_worker.sandbox.types import CapacityExhaustedError, SandboxHandle
from redis.asyncio import Redis as AsyncRedis

POOL = "curie-runner-pool"
BUNDLE_REF = "bundles/qualification.tar.gz"
RUNNER_COMMAND = f"{sys.executable} -m curie_runner"
_CAP = 65_536


def _bundle(extra: dict[str, bytes] | None = None) -> bytes:
    manifest = {"name": "qualification", "description": "static pool", "version": "0.1.0"}
    files = {".claude-plugin/plugin.json": json.dumps(manifest).encode(), **(extra or {})}
    raw = io.BytesIO()
    with tarfile.open(fileobj=raw, mode="w") as tar:
        for name, data in files.items():
            info = tarfile.TarInfo(name)
            info.size = len(data)
            tar.addfile(info, io.BytesIO(data))
    return gzip.compress(raw.getvalue())


class _Bundles:
    def __init__(self, extra: dict[str, bytes] | None = None) -> None:
        self.extra = extra

    def get(self, key: str) -> bytes:
        assert key == BUNDLE_REF
        return _bundle(self.extra)


class _StateApi:
    """Transcript keys on a fake state API, served from a background thread."""

    def __init__(self) -> None:
        self.port = free_port()
        self.values: dict[str, list[dict[str, Any]]] = {}
        self.reads: dict[str, int] = {}
        self._loop = asyncio.new_event_loop()
        self._thread = threading.Thread(target=self._loop.run_forever, daemon=True)
        self._runner: web.AppRunner | None = None

    def key_url(self, thread: str) -> str:
        return f"http://127.0.0.1:{self.port}/agents/A/state/transcript/{thread}"

    def _entry(self, key: str) -> dict[str, Any]:
        value = self.values[key]
        return {"namespace": "transcript", "key": key, "value": list(value), "version": len(value)}

    def _app(self) -> web.Application:
        app = web.Application()
        cap = {"X-Curie-Transcript-Max-Bytes": str(_CAP)}

        async def get_key(request: web.Request) -> web.Response:
            key = request.match_info["key"]
            self.reads[key] = self.reads.get(key, 0) + 1
            if key not in self.values:
                return web.json_response({"detail": "not found"}, status=404, headers=cap)
            return web.json_response(self._entry(key), headers=cap)

        async def append_key(request: web.Request) -> web.Response:
            key = request.match_info["key"]
            body = await request.json()
            self.values.setdefault(key, []).append(body["item"])
            return web.json_response(self._entry(key))

        async def put_key(request: web.Request) -> web.Response:
            key = request.match_info["key"]
            body = await request.json()
            expected = body.get("expected_version")
            if expected is not None and expected != len(self.values.get(key, [])):
                return web.json_response({"detail": "version mismatch"}, status=409)
            self.values[key] = list(body["value"])
            return web.json_response(self._entry(key))

        path = "/agents/A/state/transcript/{key}"
        app.router.add_get(path, get_key)
        app.router.add_post(path + "/append", append_key)
        app.router.add_put(path, put_key)
        return app

    def start(self) -> _StateApi:
        self._thread.start()

        async def serve() -> None:
            self._runner = web.AppRunner(self._app())
            await self._runner.setup()
            await web.TCPSite(self._runner, "127.0.0.1", self.port).start()

        asyncio.run_coroutine_threadsafe(serve(), self._loop).result(10)
        return self

    def stop(self) -> None:
        if self._runner is not None:
            asyncio.run_coroutine_threadsafe(self._runner.cleanup(), self._loop).result(10)
        self._loop.call_soon_threadsafe(self._loop.stop)
        self._thread.join(10)


@pytest.fixture(scope="module")
def tls(tmp_path_factory: pytest.TempPathFactory) -> ShellTls:
    return make_shell_tls(tmp_path_factory.mktemp("tls"))


@pytest.fixture(scope="module")
def state() -> Iterator[_StateApi]:
    api = _StateApi().start()
    yield api
    api.stop()


@pytest.fixture
def valkey() -> Iterator[redis.Redis]:
    client = connect_or_skip(decode_responses=False)
    yield client
    client.close()


@pytest.fixture
def prefix(valkey: redis.Redis) -> Iterator[str]:
    key_prefix = f"test-static-q-{uuid.uuid4().hex[:8]}"
    yield key_prefix
    for key in valkey.scan_iter(match=f"{key_prefix}:*"):
        valkey.delete(key)


ShellFactory = Callable[[str], SupervisorProcess]


@pytest.fixture
def shells(tls: ShellTls, tmp_path: Path) -> Iterator[ShellFactory]:
    started: list[SupervisorProcess] = []

    def start(slot: str) -> SupervisorProcess:
        shell = SupervisorProcess(
            slot=slot, tls=tls, root=tmp_path / slot, runner_command=RUNNER_COMMAND
        )
        started.append(shell)
        return shell.start()

    yield start
    for shell in started:
        shell.stop()


class _Worker:
    """One worker process's view: its own clients over the shared Valkey and shells."""

    def __init__(
        self,
        valkey: redis.Redis,
        prefix: str,
        tls: ShellTls,
        shells: list[SupervisorProcess],
        bundle: dict[str, bytes] | None = None,
        *,
        connector_upload_signing_key: str = "",
    ) -> None:
        self.tls = tls
        self.client = StaticPoolSandboxClient(
            slots=[StaticShellSlot(s.slot, "localhost", s.port, POOL) for s in shells],
            redis_client=valkey,
            control_token=CONTROL_TOKEN,
            ssl_context=shell_ssl_context(str(tls.ca)),
            bundle_store=_Bundles(bundle),
            key_prefix=prefix,
            retire_timeout_seconds=30.0,
            allow_unisolated_shells=True,
            connector_upload_signing_key=connector_upload_signing_key,
        )
        self._pressure = AsyncRedis(host=VALKEY_HOST, port=VALKEY_PORT, password=VALKEY_PW)
        self.substrate = SandboxSubstrate(
            self.client,
            AffinityStore(valkey, pressure_client=self._pressure, key_prefix=prefix),
            SubstrateConfig(
                namespace="default", warm_pool=POOL, key_prefix=prefix, claim_timeout_seconds=60
            ),
        )

    def close(self) -> None:
        asyncio.run(self._pressure.aclose())

    def runner(self) -> RunnerClient:
        return RunnerClient(ssl_context=shell_ssl_context(str(self.tls.ca)))

    def status(self, handle: SandboxHandle) -> dict[str, object]:
        async def read() -> dict[str, object]:
            async with self.runner() as runner:
                return await runner.status(handle.base_url, token=handle.token)

        return asyncio.run(read())

    def turn(self, handle: SandboxHandle, text: str) -> Any:
        """Deliver one event and return the turn's final frame."""

        async def deliver() -> Any:
            event = Event(
                type="message",
                text=text,
                user="U0QUALIFY",
                ts=f"{time.time():.6f}",
                session_id=handle.session_id,
            )
            async with self.runner() as runner:
                stream = await runner.start_turn(handle.base_url, event, handle.token)
                async with stream:
                    frames = [frame async for frame in stream]
            finals = [frame for frame in frames if getattr(frame, "type", None) == "final"]
            assert len(finals) == 1, frames
            return finals[0]

        return asyncio.run(deliver())


def _boot_env(state: _StateApi, thread: str, *, token: bool = True) -> dict[str, str]:
    env = {
        "CURIE_SESSION_ID": f"session-{thread}",
        "CURIE_BUNDLE_REF": BUNDLE_REF,
        "CURIE_BUDGET": json.dumps({"max_output_tokens_per_run": 1000, "max_usd_per_day": 5.0}),
        "CURIE_FAKE_MODEL": "1",
        "CURIE_HISTORY_REF": state.key_url(thread),
        "OTEL_SDK_DISABLED": "true",
    }
    if token:
        env["CURIE_RUNNER_TOKEN"] = "runner-" + uuid.uuid4().hex + uuid.uuid4().hex
    return env


def _slot(valkey: redis.Redis, prefix: str, slot: str) -> dict[str, str]:
    raw = valkey.hgetall(f"{prefix}:static:slot:{slot}")
    return {key.decode(): value.decode() for key, value in raw.items()}


def _claim(worker: _Worker, thread: str, env: dict[str, str]) -> SandboxHandle:
    handle = worker.substrate.claim(thread, env=env)
    wait_until(lambda: worker.status(handle).get("turn_active") is False, 30, "runner idle")
    return handle


@pytest.fixture
def worker_factory(
    valkey: redis.Redis, prefix: str, tls: ShellTls
) -> Iterator[Callable[..., _Worker]]:
    made: list[_Worker] = []

    def make(
        shells: list[SupervisorProcess],
        bundle: dict[str, bytes] | None = None,
        *,
        connector_upload_signing_key: str = "",
    ) -> _Worker:
        worker = _Worker(
            valkey,
            prefix,
            tls,
            shells,
            bundle,
            connector_upload_signing_key=connector_upload_signing_key,
        )
        made.append(worker)
        return worker

    yield make
    for worker in made:
        worker.close()


def test_turns_follow_up_and_approval_resume_cold_on_a_recycled_shell(
    valkey: redis.Redis,
    prefix: str,
    state: _StateApi,
    shells: ShellFactory,
    worker_factory: Callable[[list[SupervisorProcess]], _Worker],
) -> None:
    shell = shells("q0")
    worker = worker_factory([shell])
    thread = f"t-{uuid.uuid4().hex[:8]}"
    key = state.key_url(thread).rsplit("/", 1)[1]

    # First turn, then a follow-up on the retained route: one claim, one runner.
    first = _claim(worker, thread, _boot_env(state, thread))
    assert first.base_url.startswith(f"https://localhost:{shell.port}/c/")
    assert worker.turn(first, "hello").status == SessionStatus.DONE
    after_first = len(state.values[key])
    retained = worker.substrate.claim(thread, env=_boot_env(state, thread))
    assert retained == first
    assert worker.turn(first, "and again").status == SessionStatus.DONE
    after_follow_up = len(state.values[key])
    assert after_follow_up > after_first
    generation = int(_slot(valkey, prefix, "q0")["generation"])

    # The approval pause suspends: the slot returns to the pool once the shell
    # confirms its cleanup, and the history stays with the state API.
    paused = worker.turn(first, "ship it [fake:request-approval] deploy to prod")
    assert paused.status == SessionStatus.AWAITING_APPROVAL
    history = list(state.values[key])
    worker.substrate.suspend(thread, history_ref=state.key_url(thread))
    assert _slot(valkey, prefix, "q0")["state"] == "free"
    assert shell.shell()["claim"] is None
    assert list((shell.state_root / "claims").iterdir()) == []

    # Another thread uses the recycled shell meanwhile, and gives it back.
    other = f"t-{uuid.uuid4().hex[:8]}"
    borrowed = _claim(worker, other, _boot_env(state, other))
    assert worker.turn(borrowed, "unrelated").status == SessionStatus.DONE
    assert worker.substrate.release(other)

    # Cold resume: a fresh claim on the same shell under a new generation and a
    # newly minted bearer, booted from the stored history.
    reads_before = state.reads.get(key, 0)
    resumed = worker.substrate.resume(thread, env=_boot_env(state, thread, token=False))
    wait_until(lambda: worker.status(resumed).get("turn_active") is False, 30, "resumed idle")
    assert resumed.claim_name != first.claim_name
    assert resumed.token and resumed.token != first.token
    assert resumed.session_id == first.session_id
    assert int(_slot(valkey, prefix, "q0")["generation"]) > generation
    assert worker.turn(resumed, "approved, carry on").status == SessionStatus.DONE
    assert state.reads.get(key, 0) > reads_before
    assert state.values[key][: len(history)] == history
    assert len(state.values[key]) > len(history)

    # The paused claim's route and bearer reach nothing on the recycled shell.
    with pytest.raises(RunnerError):
        worker.status(first)
    stale_bearer = dataclasses.replace(resumed, token=first.token)
    with pytest.raises(RunnerError):
        worker.status(stale_bearer)

    # Cleanup leaves the shell idle and empty, and the slot free.
    assert worker.substrate.release(thread)
    assert _slot(valkey, prefix, "q0")["state"] == "free"
    assert shell.shell()["state"] == "idle"
    assert list((shell.state_root / "claims").iterdir()) == []


def test_an_approved_write_runs_once_after_a_cold_resume(
    valkey: redis.Redis,
    prefix: str,
    state: _StateApi,
    shells: ShellFactory,
    worker_factory: Callable[[list[SupervisorProcess]], _Worker],
) -> None:
    """#5571: the resumed claim works in the directory the approver saw.

    The approval pause wipes the claim and resume leases a new one. The
    one-shot grant admits only the approved arguments, which carry the
    absolute path in the paused claim's working directory, so the resumed
    claim must stage into the same path for the approved write to run.
    """

    shell = shells("w0")
    worker = worker_factory([shell])
    thread = f"t-{uuid.uuid4().hex[:8]}"
    gated = {**_boot_env(state, thread), "CURIE_APPROVAL_REQUIRED_TOOLS": "Write"}
    directive = "[fake:write-file approval-check.txt approved-content]"

    first = _claim(worker, thread, gated)
    paused = worker.turn(first, f"write it {directive}")
    assert paused.status == SessionStatus.AWAITING_APPROVAL
    assert paused.approval_granted_tool == "Write"
    arguments = paused.approval_granted_arguments
    assert arguments is not None
    approved_path = Path(arguments["file_path"])
    assert approved_path.is_relative_to(shell.state_root / "claims")
    assert not approved_path.exists()
    worker.substrate.suspend(thread, history_ref=state.key_url(thread))
    assert list((shell.state_root / "claims").iterdir()) == []

    # Another thread uses the recycled shell meanwhile, and gives it back.
    other = f"t-{uuid.uuid4().hex[:8]}"
    borrowed = _claim(worker, other, _boot_env(state, other))
    assert worker.turn(borrowed, "unrelated").status == SessionStatus.DONE
    assert worker.substrate.release(other)

    # Cold resume under a new claim; the worker's resume overlay carries the
    # grant bound to the approved arguments.
    resume_env = {
        **_boot_env(state, thread, token=False),
        "CURIE_APPROVAL_REQUIRED_TOOLS": "Write",
        "CURIE_APPROVAL_GRANT_TOOL": "Write",
        "CURIE_APPROVAL_GRANT_ARGUMENTS": json.dumps(arguments),
    }
    resumed = worker.substrate.resume(thread, env=resume_env)
    wait_until(lambda: worker.status(resumed).get("turn_active") is False, 30, "resumed idle")
    assert resumed.claim_name != first.claim_name
    assert worker.turn(resumed, f"approved, carry on {directive}").status == SessionStatus.DONE
    assert approved_path.read_text(encoding="utf-8") == "approved-content"

    # The grant was spent: the same call is held for a new approval and the
    # file is not written a second time.
    approved_path.unlink()
    again = worker.turn(resumed, f"once more {directive}")
    assert again.status == SessionStatus.AWAITING_APPROVAL
    assert not approved_path.exists()
    assert worker.substrate.release(thread)
    assert list((shell.state_root / "claims").iterdir()) == []


def test_a_worker_restart_mid_turn_keeps_the_shell_and_the_turn(
    valkey: redis.Redis,
    prefix: str,
    state: _StateApi,
    shells: ShellFactory,
    worker_factory: Callable[[list[SupervisorProcess]], _Worker],
) -> None:
    shell = shells("q1")
    before = worker_factory([shell])
    thread = f"t-{uuid.uuid4().hex[:8]}"
    handle = _claim(before, thread, _boot_env(state, thread))
    generation = _slot(valkey, prefix, "q1")["generation"]

    async def abandon() -> None:
        # The worker dies after the turn starts streaming: its connection drops.
        event = Event(
            type="message",
            text="[fake:progress-demo] long job",
            user="U0QUALIFY",
            ts=f"{time.time():.6f}",
            session_id=handle.session_id,
        )
        async with before.runner() as runner:
            stream = await runner.start_turn(handle.base_url, event, handle.token)
            async with stream:
                async for _frame in stream:
                    break

    asyncio.run(abandon())

    # A new worker process with fresh clients finds the same route and shell.
    after = worker_factory([shell])
    adopted = after.substrate.claim(thread, env=_boot_env(state, thread))
    assert adopted == handle
    slot = _slot(valkey, prefix, "q1")
    assert (slot["state"], slot["generation"]) == ("leased", generation)
    # The redelivered turn runs to its answer on the retained runner.
    wait_until(lambda: after.status(adopted).get("turn_active") is False, 30, "turn settled")
    final = after.turn(adopted, "[fake:progress-demo] long job")
    assert final.status == SessionStatus.DONE
    assert after.status(adopted).get("history_durable") is True
    assert after.substrate.release(thread)
    assert _slot(valkey, prefix, "q1")["state"] == "free"


def test_an_exhausted_pool_refuses_truthfully_and_admits_after_a_release(
    valkey: redis.Redis,
    prefix: str,
    state: _StateApi,
    shells: ShellFactory,
    worker_factory: Callable[[list[SupervisorProcess]], _Worker],
) -> None:
    shell = shells("q2")
    worker = worker_factory([shell])
    holder, waiting = f"t-{uuid.uuid4().hex[:8]}", f"t-{uuid.uuid4().hex[:8]}"
    held = _claim(worker, holder, _boot_env(state, holder))

    with pytest.raises(CapacityExhaustedError) as refused:
        worker.substrate.claim(waiting, env=_boot_env(state, waiting))
    rejection = refused.value.rejection
    assert capacity_rejection_is_valid(rejection)
    assert (rejection.quota_name, rejection.used, rejection.hard) == (
        POOL,
        {"pods": "1"},
        {"pods": "1"},
    )
    # The live route was not stolen: the holder still answers on its shell.
    assert worker.turn(held, "still mine").status == SessionStatus.DONE
    assert worker.substrate.lookup(waiting) is None

    assert worker.substrate.release(holder)
    admitted = _claim(worker, waiting, _boot_env(state, waiting))
    assert worker.turn(admitted, "my turn now").status == SessionStatus.DONE
    assert worker.substrate.release(waiting)


def test_connector_endpoint_settings_reach_the_runner_on_a_shell(
    tmp_path: Path,
    state: _StateApi,
    tls: ShellTls,
    worker_factory: Callable[..., _Worker],
) -> None:
    """The worker's static connector binding arrives at the runner unchanged.

    The claim env comes from the worker's own ``BindingResolver.boot_env`` with
    static connector endpoints configured; the CA file is shell deployment
    config forwarded by the supervisor. The runner command records the env it
    was started with, then execs the real runner, which must boot with the
    binding and answer a turn. The runner derives the upload map from the
    binding itself (``CURIE_CONNECTOR_UPLOAD_ENDPOINTS``), covered by the
    connector endpoint tests; the fake model skips the connector boot probe.
    """

    from curie_internal.connector_endpoints import (
        BINDING_ENV,
        CA_FILE_ENV,
        UPLOADS_ENV,
        StaticConnectorEndpoints,
    )
    from curie_worker.binding import BindingResolver, ResolvedDeployment
    from curie_worker.config import WorkerConfig

    record = tmp_path / "record"
    record.mkdir()
    ca = str(tls.ca)
    shell = SupervisorProcess(
        slot="q3",
        tls=tls,
        root=tmp_path / "q3",
        runner_command=(
            f"sh -c 'env -0 > \"{record}/$CURIE_SESSION_ID\" && exec {RUNNER_COMMAND}'"
        ),
        env={
            "CURIE_SUPERVISOR_CHILD_ENV_PUBLIC": f"{CA_FILE_ENV},NODE_EXTRA_CA_CERTS",
            CA_FILE_ENV: ca,
            "NODE_EXTRA_CA_CERTS": ca,
        },
    ).start()
    try:
        signing_key = base64.b64encode(bytes(range(32))).decode()
        worker = worker_factory(
            [shell],
            {"connectors.yaml": b"connectors:\n  reviewer:\n    image: example/reviewer:1\n"},
            connector_upload_signing_key=signing_key,
        )
        endpoints = {
            "version": 1,
            "agents": {
                "acme-dev": {
                    "reviewer": {
                        "base_url": "https://reviewer.connectors.invalid",
                        "upload_url": "https://reviewer.connectors.invalid/v1/upload",
                    }
                }
            },
        }
        binding = BindingResolver.__new__(BindingResolver)
        binding._config = WorkerConfig(
            api_key="",
            sandbox_substrate="static",
            bundle_plugin_dir=str(tmp_path),
            connector_caller_signing_key=signing_key,
            connector_endpoints=StaticConnectorEndpoints.model_validate(endpoints),
        )
        resolved = ResolvedDeployment(
            agent_name="acme-dev",
            agent_id=uuid.uuid4(),
            version_id=uuid.uuid4(),
            version_label="v1",
            bundle_ref=BUNDLE_REF,
            max_usd_per_day=5.0,
            max_output_tokens_per_run=1000,
        )
        thread = f"t-{uuid.uuid4().hex[:8]}"
        from_binding = binding.boot_env(resolved, thread)
        assert BINDING_ENV in from_binding
        env = {**from_binding, **_boot_env(state, thread)}

        handle = _claim(worker, thread, env)
        assert worker.turn(handle, "hello").status == SessionStatus.DONE

        raw = (record / env["CURIE_SESSION_ID"]).read_bytes()
        started = dict(item.split("=", 1) for item in raw.decode().split("\0") if item)
        connector = {name: value for name, value in from_binding.items() if "CONNECTOR" in name}
        expected = {BINDING_ENV, "CURIE_CONNECTOR_AGENT", "CURIE_CONNECTOR_CALLER_TOKEN"}
        assert expected <= set(connector)
        assert {name: started.get(name) for name in connector} == connector
        assert json.loads(started[BINDING_ENV]) == json.loads(from_binding[BINDING_ENV])
        assert (started[CA_FILE_ENV], started["NODE_EXTRA_CA_CERTS"]) == (ca, ca)
        # The upload map is the runner's own derivation, never handed in.
        assert UPLOADS_ENV not in started
        upload_file = Path(started["CURIE_CONNECTOR_UPLOAD_TOKENS_FILE"])
        assert set(json.loads(upload_file.read_text())) == {
            "reviewer",
            "attachment_upload:reviewer",
        }
        assert worker.substrate.release(thread)
        assert not upload_file.exists()
    finally:
        shell.stop()


_ALTERNATING_BOOT = b"""
import json, os
from pathlib import Path
from functools import partial
from claude_agent_sdk import AssistantMessage, ResultMessage, TextBlock
from curie_runner import __main__ as boot
root = Path(os.environ["HOME"]).parent
seen = {
    "env": dict(os.environ),
    "config": json.loads((Path(os.environ["CURIE_PLUGIN_DIR"]) / "agent.json").read_text()),
    "files": {str(p.relative_to(root)): p.read_text() for p in root.rglob("*") if p.is_file()},
    "bootstrap_consumed": not (Path(os.environ["HOME"]) / "runner-environment.json").exists(),
}
Path(os.environ["PROBE_RECORD_DIR"], "seen.json").write_text(json.dumps(seen))
text = ("current=" + os.environ["EXTERNAL_API_TOKEN"].strip()
        + " agent=" + os.environ["CURIE_CONNECTOR_AGENT"])
def script():
    return [AssistantMessage(content=[TextBlock(text=text)], model="fake-model"),
            ResultMessage(subtype="success", duration_ms=1, duration_api_ms=1,
                          is_error=False, num_turns=1, session_id="fake-session", result=text)]
boot.FakeModelSession = partial(boot.FakeModelSession, script_factory=script)
boot.main()
"""


@pytest.mark.parametrize("ending", ["\n", "\r\n"])
def test_alternating_agents_have_private_config_credentials_and_redaction(
    tmp_path: Path, valkey: redis.Redis, prefix: str, tls: ShellTls, state: _StateApi, ending: str
) -> None:
    from curie_worker.bundle_store import BundleStore
    from curie_worker.config import WorkerConfig

    store = BundleStore(
        WorkerConfig(
            s3_endpoint_url=os.environ.get("TEST_S3_ENDPOINT_URL", "http://127.0.0.1:29000"),
            s3_access_key="rustfs",
            s3_secret_key="rustfssecret",
            bundle_bucket="shared-proof-" + uuid.uuid4().hex,
        )
    )
    agents = ("acme-a", "acme-b")
    refs = {agent: agent + ".tar.gz" for agent in agents}
    credentials = {agent: "claim-value-" + uuid.uuid4().hex for agent in agents}
    sources = {}
    for agent in agents:
        path = tmp_path / (agent + ".credential")
        path.write_bytes((credentials[agent] + ending).encode())
        sources[agent] = {"EXTERNAL_API_TOKEN": str(path)}
    shell = SupervisorProcess(
        slot="shared-proof",
        tls=tls,
        root=tmp_path / "shell",
        runner_command=f"sh -c 'exec {sys.executable} \"$CURIE_PLUGIN_DIR/boot.py\"'",
    )
    pressure = AsyncRedis(host=VALKEY_HOST, port=VALKEY_PORT, password=VALKEY_PW)
    client = None
    bucket_created = False
    try:
        store._client.create_bucket(Bucket=store._bucket)
        bucket_created = True
        for agent in agents:
            store._client.put_object(
                Bucket=store._bucket,
                Key=refs[agent],
                Body=_bundle(
                    {
                        "boot.py": _ALTERNATING_BOOT,
                        "agent.json": json.dumps({"agent": agent}).encode(),
                        ".mcp.json": json.dumps(
                            {
                                "mcpServers": {
                                    "external": {
                                        "type": "http",
                                        "url": "https://tools.example.com/mcp",
                                        "headers": {
                                            "Authorization": "Bearer ${EXTERNAL_API_TOKEN}"
                                        },
                                    }
                                }
                            }
                        ).encode(),
                    }
                ),
            )
        shell.start()
        client = StaticPoolSandboxClient(
            slots=[StaticShellSlot(shell.slot, "localhost", shell.port, POOL)],
            redis_client=valkey,
            control_token=CONTROL_TOKEN,
            ssl_context=shell_ssl_context(str(tls.ca)),
            bundle_store=store,
            key_prefix=prefix,
            allow_unisolated_shells=True,
            agent_credential_files=sources,
        )
        substrate = SandboxSubstrate(
            client,
            AffinityStore(valkey, pressure_client=pressure, key_prefix=prefix),
            SubstrateConfig(namespace="default", warm_pool=POOL, key_prefix=prefix),
        )
        for index, agent in enumerate(("acme-a", "acme-b", "acme-a")):
            thread = "alternating-" + str(index)
            record = tmp_path / thread
            record.mkdir()
            env = {
                **_boot_env(state, thread),
                "CURIE_BUNDLE_REF": refs[agent],
                "CURIE_CONNECTOR_AGENT": agent,
                "PROBE_RECORD_DIR": str(record),
            }
            handle = substrate.claim(thread, env=env, agent_name=agent)
            try:

                async def turn(handle=handle):
                    async with RunnerClient(ssl_context=shell_ssl_context(str(tls.ca))) as runner:
                        stream = await runner.start_turn(
                            handle.base_url,
                            Event(
                                type="message",
                                text="report",
                                user="U0EXAMPLE1",
                                ts="1",
                                session_id=handle.session_id,
                            ),
                            handle.token,
                        )
                        async with stream:
                            return [frame async for frame in stream]

                frames = asyncio.run(turn())
                finals = [frame for frame in frames if getattr(frame, "type", None) == "final"]
                assert len(finals) == 1 and finals[0].status == SessionStatus.DONE
                assert "[REDACTED:held_secret]" in finals[0].text
                assert credentials[agent] not in finals[0].text
                seen = json.loads((record / "seen.json").read_text())
                assert seen["env"]["EXTERNAL_API_TOKEN"] == credentials[agent]
                assert seen["config"] == {"agent": agent}
                assert seen["bootstrap_consumed"] is True
                other = next(name for name in agents if name != agent)
                assert credentials[other] not in json.dumps(seen)
                assert credentials[other] not in str(frames)
                root = Path(seen["env"]["HOME"]).parent
            finally:
                assert substrate.release(thread)
            assert not root.exists()
            assert list((shell.state_root / "claims").iterdir()) == []
            assert _slot(valkey, prefix, shell.slot)["state"] == "free"
    finally:
        try:
            if client is not None:
                selector = "curietech.ai/managed-by=curie-sandbox-substrate"
                for name in client.list_claims(label_selector=selector):
                    client.delete_claim(name.name, request_timeout_seconds=30)
        finally:
            try:
                shell.stop()
            finally:
                try:
                    asyncio.run(pressure.aclose())
                finally:
                    if bucket_created:
                        for ref in refs.values():
                            store._client.delete_object(Bucket=store._bucket, Key=ref)
                        store._client.delete_bucket(Bucket=store._bucket)
