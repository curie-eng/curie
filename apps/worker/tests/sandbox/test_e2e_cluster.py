"""End-to-end proof of the sandbox substrate against a real cluster.

Gated: runs only with ``CURIE_SANDBOX_E2E=1`` plus an explicit
``CURIE_SANDBOX_E2E_CONTEXT``, a private single-context ``KUBECONFIG`` that
selects that context, a cluster-reachable task-owned HTTP(S) state-API base in
``CURIE_SANDBOX_E2E_HISTORY_BASE``, and a reachable task-owned install (explicit
``CURIE_SANDBOX_E2E_NAMESPACE`` and ``CURIE_SANDBOX_E2E_POOL``) that has the
agent-sandbox controller+extensions, the chart's sandbox resources installed
(``agentSandbox.deploy=true``), and the runner image imported. Asserts the full
G1 lifecycle against real machinery:

1. warm-pool claim binds a ready sandbox in under a second,
2. the claimed sandbox answers ``/healthz`` and round-trips an ACI event
   (fake-model NDJSON stream ending in a ``final``), authenticated with the
   bearer the runner enforces (the chart's warm-pod token for a warm claim,
   #3821),
3. consecutive turns land on the SAME pod/process (the cache-affinity
   invariant the substrate owns: no rebind between turns),
4. suspend deletes the pod; resume creates a NEW claim whose pod carries
   ``CURIE_HISTORY_REF`` (the cold-restart rehydrate path, asserted from
   the injected env + a fresh healthy runner),
5. release deletes claim, sandbox, and pod (the reap path).

Out-of-cluster reachability uses ``kubectl port-forward`` to the sandbox pod
(the serviceFQDN is cluster-internal DNS). Every kubectl call carries the same
explicit context, private kubeconfig, and namespace.
"""

from __future__ import annotations

import asyncio
import base64
import contextlib
import json
import os
import select
import socket
import subprocess
import sys
import time
import urllib.request
from collections.abc import Iterator
from pathlib import Path

import pytest
import redis
from curie_worker.sandbox import (
    HISTORY_ENV,
    AffinityStore,
    KubernetesSandboxClient,
    SandboxHandle,
    SandboxSubstrate,
    SubstrateConfig,
)
from redis.asyncio import Redis as AsyncRedis
from redis.asyncio.retry import Retry as AsyncRetry
from redis.backoff import NoBackoff
from redis.maint_notifications import MaintNotificationsConfig

# importlib import mode does not add this test directory to sys.path.
sys.path.insert(0, str(Path(__file__).parent))

from resilience_harness import (  # noqa: E402
    SandboxE2ETarget,
    cleanup_sandbox_resources,
    explicit_client_configuration,
    kubectl_command,
    port_forward_command,
    require_explicit_target,
    runner_token_secret_ref,
    wait_resource_absent,
)

pytestmark = pytest.mark.skipif(
    os.environ.get("CURIE_SANDBOX_E2E") != "1",
    reason=(
        "cluster e2e; set CURIE_SANDBOX_E2E=1 with CURIE_SANDBOX_E2E_CONTEXT, "
        "a private KUBECONFIG, CURIE_SANDBOX_E2E_HISTORY_BASE, "
        "CURIE_SANDBOX_E2E_NAMESPACE, and CURIE_SANDBOX_E2E_POOL"
    ),
)


def _kubectl(target: SandboxE2ETarget, *args: str, timeout: float = 60.0) -> str:
    result = subprocess.run(
        kubectl_command(target, *args),
        check=True,
        capture_output=True,
        text=True,
        timeout=timeout,
    )
    return result.stdout


def _pod_of_sandbox(target: SandboxE2ETarget, sandbox_name: str) -> dict[str, object]:
    raw = _kubectl(target, "get", "pod", sandbox_name, "-o", "json")
    return dict(json.loads(raw))


@contextlib.contextmanager
def _port_forward(
    target: SandboxE2ETarget, pod: str, remote_port: int
) -> Iterator[str]:
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        local_port = probe.getsockname()[1]
    proc = subprocess.Popen(
        port_forward_command(target, pod, remote_port, local_port),
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
    )
    try:
        assert proc.stdout is not None
        line = proc.stdout.readline()
        if "Forwarding from" not in line:
            raise RuntimeError(f"port-forward failed: {line}")
        yield f"http://127.0.0.1:{local_port}"
    finally:
        proc.terminate()
        proc.wait(timeout=10)


def _get_json(base: str, path: str) -> dict[str, object]:
    with urllib.request.urlopen(f"{base}{path}", timeout=10) as resp:
        return dict(json.loads(resp.read()))


def _runner_bearer(target: SandboxE2ETarget, handle: SandboxHandle) -> str:
    """The bearer the claimed runner enforces (#3821).

    A claim that minted a per-claim token carries it on the handle; a warm claim
    carries none, so its runner enforces the chart-owned warm-pod token, read
    from the Secret its pod references.
    """

    if handle.token.strip():
        return handle.token
    ref = runner_token_secret_ref(_pod_of_sandbox(target, handle.sandbox_name))
    assert ref is not None, (
        f"sandbox {handle.sandbox_name} runner carries no CURIE_RUNNER_TOKEN; "
        "a cluster runner must always enforce a bearer (#3821)"
    )
    name, key = ref
    encoded = _kubectl(target, "get", "secret", name, "-o", f"jsonpath={{.data.{key}}}")
    return base64.b64decode(encoded).decode("utf-8")


def _post_event(base: str, text: str, *, token: str) -> list[dict[str, object]]:
    body = json.dumps(
        {"kind": "event", "type": "message", "text": text, "user": "U-e2e", "ts": "1.0"}
    ).encode()
    request = urllib.request.Request(
        f"{base}/v1/event",
        data=body,
        headers={"Content-Type": "application/json", "Authorization": f"Bearer {token}"},
    )
    with urllib.request.urlopen(request, timeout=60) as resp:
        return [json.loads(line) for line in resp.read().splitlines() if line.strip()]


@pytest.fixture(scope="module")
def target() -> SandboxE2ETarget:
    return require_explicit_target()


@pytest.fixture(scope="module")
def substrate(target: SandboxE2ETarget) -> Iterator[SandboxSubstrate]:
    client = redis.Redis(
        host=os.environ.get("TEST_VALKEY_HOST", "localhost"),
        port=int(os.environ.get("TEST_VALKEY_PORT", "26379")),
        password=os.environ.get("TEST_VALKEY_PW", "valkeypass") or None,
    )
    pressure_client = AsyncRedis(
        host=os.environ.get("TEST_VALKEY_HOST", "localhost"),
        port=int(os.environ.get("TEST_VALKEY_PORT", "26379")),
        password=os.environ.get("TEST_VALKEY_PW", "valkeypass") or None,
        socket_timeout=1.0,
        socket_connect_timeout=1.0,
        retry=AsyncRetry(NoBackoff(), 0),
        driver_info=None,
        maint_notifications_config=MaintNotificationsConfig(enabled=False),
    )
    client.ping()
    prefix = f"e2e:curie:sandbox:{target.run_id}"
    config = SubstrateConfig(
        namespace=target.namespace,
        warm_pool=target.pool,
        claim_timeout_seconds=120.0,
        poll_interval_seconds=0.02,
        key_prefix=prefix,
    )
    yield SandboxSubstrate(
        KubernetesSandboxClient(
            target.namespace, configuration=explicit_client_configuration(target)
        ),
        AffinityStore(client, pressure_client=pressure_client, key_prefix=prefix),
        config,
    )
    keys = list(client.scan_iter(match=f"{prefix}:*"))
    if keys:
        client.delete(*keys)
    assert list(client.scan_iter(match=f"{prefix}:*")) == []
    client.close()
    asyncio.run(pressure_client.aclose())


def _ready_replicas(pool: dict[str, object]) -> int:
    status = pool.get("status")
    if not isinstance(status, dict):
        return 0
    try:
        return int(status.get("readyReplicas") or 0)
    except (TypeError, ValueError):
        return 0


def _await_pool_ready(target: SandboxE2ETarget, timeout: float = 180.0) -> None:
    raw = _kubectl(
        target,
        "get",
        "sandboxwarmpool",
        target.pool,
        "-o",
        "json",
        timeout=timeout,
    )
    if _ready_replicas(json.loads(raw)) >= 1:
        return
    deadline = time.monotonic() + timeout
    proc = subprocess.Popen(
        kubectl_command(
            target,
            "get",
            "sandboxwarmpool",
            target.pool,
            "--watch",
            "-o",
            "json",
        ),
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    decoder = json.JSONDecoder()
    buffer = ""
    try:
        assert proc.stdout is not None
        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise AssertionError(f"warm pool {target.pool} never became ready")
            readable, _, _ = select.select([proc.stdout], [], [], remaining)
            if not readable:
                raise AssertionError(f"warm pool {target.pool} never became ready")
            line = proc.stdout.readline()
            if not line:
                stderr = proc.stderr.read().strip() if proc.stderr is not None else ""
                raise AssertionError(
                    f"warm pool {target.pool} watch ended before readiness: {stderr}"
                )
            buffer += line
            while True:
                stripped = buffer.lstrip()
                if not stripped:
                    buffer = ""
                    break
                try:
                    update, end = decoder.raw_decode(stripped)
                except json.JSONDecodeError:
                    break
                buffer = stripped[end:]
                if isinstance(update, dict) and _ready_replicas(update) >= 1:
                    return
    finally:
        proc.terminate()
        try:
            proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait()


def _wait_pod_gone(
    target: SandboxE2ETarget,
    pod: str,
    *,
    timeout: float = 60.0,
    message: str | None = None,
) -> None:
    wait_resource_absent(
        lambda *args: _kubectl(target, *args),
        "pod",
        pod,
        timeout=timeout,
        message=message,
    )


def test_full_lifecycle_on_cluster(substrate: SandboxSubstrate, target: SandboxE2ETarget) -> None:
    _await_pool_ready(target)
    thread = f"e2e-{target.run_id}-{time.time_ns()}"
    history_ref = f"{target.history_base}/{thread}"
    owned_handles: list[SandboxHandle] = []
    try:
        # 1. Warm claim binds sub-second.
        started = time.monotonic()
        handle: SandboxHandle = substrate.claim(thread)
        owned_handles.append(handle)
        claim_latency = time.monotonic() - started
        print(f"\nEVIDENCE claim_latency_seconds={claim_latency:.3f}")
        assert claim_latency < 1.0, f"warm claim took {claim_latency:.3f}s (>= 1s)"
        assert handle.service_fqdn.endswith(f"{target.namespace}.svc.cluster.local")

        pod_before = _pod_of_sandbox(target, handle.sandbox_name)
        uid_before = pod_before["metadata"]["uid"]  # type: ignore[index]

        bearer = _runner_bearer(target, handle)
        with _port_forward(target, handle.sandbox_name, handle.port) as base:
            # 2. Health + ACI event round-trip through the real runner image.
            assert _get_json(base, "/healthz") == {"ok": True}
            frames = _post_event(base, "hello from the G1 e2e", token=bearer)
            types = [f.get("type") for f in frames]
            print(f"EVIDENCE first_turn_frames={types}")
            assert types[-1] == "final"

            # 3. Consecutive turn, same claim -> same pod, same process.
            frames2 = _post_event(base, "second turn, same session", token=bearer)
            assert [f.get("type") for f in frames2][-1] == "final"
            again = substrate.claim(thread)
            assert again.sandbox_name == handle.sandbox_name
        pod_after_turns = _pod_of_sandbox(target, handle.sandbox_name)
        assert pod_after_turns["metadata"]["uid"] == uid_before  # type: ignore[index]
        print(f"EVIDENCE same_pod_across_turns uid={uid_before}")

        # 4. Suspend deletes the pod; resume rehydrates via a fresh claim with
        #    CURIE_HISTORY_REF injected.
        substrate.suspend(thread, history_ref=history_ref)
        _wait_pod_gone(
            target,
            handle.sandbox_name,
            message="suspended sandbox pod was never deleted",
        )
        print("EVIDENCE suspend_deleted_pod=true")

        resumed = substrate.resume(thread)
        owned_handles.append(resumed)
        assert resumed.claim_name != handle.claim_name
        assert resumed.history_ref == history_ref
        resumed_pod = _pod_of_sandbox(target, resumed.sandbox_name)
        env = {
            e.get("name"): e.get("value")
            for c in resumed_pod["spec"]["containers"]  # type: ignore[index,union-attr]
            for e in c.get("env", [])
        }
        assert env[HISTORY_ENV] == history_ref
        with _port_forward(target, resumed.sandbox_name, resumed.port) as base:
            assert _get_json(base, "/healthz") == {"ok": True}
        print(f"EVIDENCE resume_injected_history_ref pod={resumed.sandbox_name}")

        # 5. Release reaps claim, sandbox, pod.
        assert substrate.release(thread)
        _wait_pod_gone(
            target,
            resumed.sandbox_name,
            message="released sandbox pod was never deleted",
        )
        assert substrate.lookup(thread) is None
        print("EVIDENCE release_reaped_pod=true")
    finally:
        cleanup_sandbox_resources(
            thread,
            owned_handles,
            lambda owned: substrate.release_claim(thread, owned),
            lambda *args: _kubectl(target, *args),
        )
