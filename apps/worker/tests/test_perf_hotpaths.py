"""Focused unit tests for low-risk worker hot-path optimizations."""

from __future__ import annotations

import asyncio
import io
import json
import tarfile
import threading
import time
import uuid
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from types import SimpleNamespace
from typing import Any

import boto3
import httpx
import pytest
from aiohttp import web
from aiohttp.test_utils import TestServer
from curie_worker import run
from curie_worker.binding import BindingResolver
from curie_worker.bundle_store import BundleStore
from curie_worker.config import WorkerConfig
from curie_worker.connector_loop import HttpManifestSource
from curie_worker.eval import stream as eval_stream
from curie_worker.sandbox import k8s as k8s_module
from curie_worker.sandbox.k8s import KubernetesSandboxClient
from curie_worker.sandbox.substrate import SandboxSubstrate
from curie_worker.sandbox.types import (
    ClaimView,
    KubeTransientError,
    SandboxView,
    SubstrateConfig,
)
from curie_worker.worker_lifecycle import WorkerResources
from kubernetes import client as k8s_client

_AGENT = uuid.UUID("11111111-1111-4111-8111-111111111111")
_DEPLOYMENT = uuid.UUID("22222222-2222-4222-8222-222222222222")


def _bundle_tar_gz(suite_payload: dict[str, Any]) -> bytes:
    buf = io.BytesIO()
    with tarfile.open(fileobj=buf, mode="w:gz") as tar:
        payload = json.dumps(suite_payload).encode("utf-8")
        info = tarfile.TarInfo(name="evals/cases.json")
        info.size = len(payload)
        tar.addfile(info, io.BytesIO(payload))
    return buf.getvalue()


def test_eval_extract_runs_off_event_loop_thread(monkeypatch: pytest.MonkeyPatch) -> None:
    """Target 1: _extract_eval_files runs in a worker thread, not on the event loop."""

    bundle_bytes = _bundle_tar_gz(
        {
            "name": "smoke",
            "cases": [
                {
                    "id": "case-1",
                    "input": "say hi",
                    "grader": {"kind": "contains", "expected": "hi"},
                }
            ],
        }
    )
    real_extract = eval_stream._extract_eval_files
    observed_threads: list[int] = []

    def tracking_extract(*args: Any, **kwargs: Any) -> dict[str, bytes]:
        observed_threads.append(threading.get_ident())
        return real_extract(*args, **kwargs)

    monkeypatch.setattr(eval_stream, "_extract_eval_files", tracking_extract)

    class _FakeBundleStore:
        def get(self, _ref: str) -> bytes:
            return bundle_bytes

    consumer = eval_stream.EvalStreamConsumer.__new__(eval_stream.EvalStreamConsumer)
    consumer._bundles = _FakeBundleStore()  # type: ignore[assignment]
    consumer._config = WorkerConfig()

    async def go() -> None:
        loop_thread = threading.get_ident()
        job = SimpleNamespace(bundle_ref="bundles/acme/v1.tar.gz", suite="evals/cases.json")
        loaded = await consumer._load_suite(job)  # type: ignore[arg-type]
        assert loaded is not None
        assert observed_threads, "_extract_eval_files was not called"
        assert observed_threads[0] != loop_thread
        assert len(loaded.suite.cases) == 1
        assert loaded.suite.cases[0].id == "case-1"

    asyncio.run(go())


def test_bundle_store_reuses_injected_s3_client(monkeypatch: pytest.MonkeyPatch) -> None:
    """Target 2: BundleStore accepts a shared S3 client without constructing a new one."""

    def _fail_boto(*_args: Any, **_kwargs: Any) -> Any:
        raise AssertionError("boto3.client must not be called when a client is injected")

    monkeypatch.setattr(boto3, "client", _fail_boto)
    sentinel = object()
    store = BundleStore(WorkerConfig(), client=sentinel)  # type: ignore[arg-type]
    assert store._client is sentinel


def test_build_shares_s3_and_recovery_clients_and_closes_each_once(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Target 2 & 7: build() creates one standard S3 client and one recovery S3 client,
    shares eval_http with BindingResolver, shares HttpManifestSource, and closes each once."""

    created_standard: list[Any] = []
    created_recovery: list[Any] = []

    class _RecordingS3:
        def __init__(self, bucket_list: list[Any]) -> None:
            self.closes = 0
            bucket_list.append(self)

        def close(self) -> None:
            self.closes += 1

    monkeypatch.setattr(
        run,
        "build_s3_client",
        lambda **_kwargs: _RecordingS3(created_standard),
    )
    monkeypatch.setattr(
        run,
        "build_recovery_s3_client",
        lambda **_kwargs: _RecordingS3(created_recovery),
    )
    monkeypatch.setattr(
        run,
        "_sandbox_client",
        lambda config, env, sub_config, *, redis_client=None, bundle_store=None: SimpleNamespace(
            bundle_store=bundle_store
        ),
    )
    monkeypatch.setattr(run, "_build_publication_loop", lambda *_a, **_k: None)

    manifest_closes: list[bool] = []
    real_manifest_close = HttpManifestSource.close

    def _observe_manifest_close(self: HttpManifestSource) -> None:
        manifest_closes.append(True)
        real_manifest_close(self)

    monkeypatch.setattr(HttpManifestSource, "close", _observe_manifest_close)

    import curie_worker.connector_k8s as connector_k8s

    monkeypatch.setattr(connector_k8s, "KubernetesConnectorClient", lambda: object())
    monkeypatch.setattr(connector_k8s, "connector_deployments_api", lambda: object())

    async def go() -> None:
        owner = WorkerResources()
        config = WorkerConfig(
            internal_worker_token="worker-token-test",
            workspace_enabled=True,
            workspace_recovery_enabled=True,
            publication_candidates_enabled=True,
            connector_reconcile_enabled=True,
            action_executor_enabled=True,
            connector_release="curie",
            connector_namespace="curie",
            connector_app_name="curie",
        )
        runtime = run.build(config, {}, resources=owner)
        try:
            assert len(created_standard) == 1
            assert len(created_recovery) == 1
            shared_s3 = created_standard[0]
            recovery_s3 = created_recovery[0]

            # Every bundle store and workspace store shares the one standard S3 client.
            assert runtime.cron_loop._source._reader._client is shared_s3  # type: ignore[union-attr]
            assert runtime.consumer._kernel._bundles._client is shared_s3  # type: ignore[union-attr]
            assert runtime.eval_consumer._bundles._client is shared_s3
            assert runtime.consumer._kernel._workspace is not None
            assert (
                runtime.consumer._kernel._workspace.preparer.objects._client is shared_s3
            )

            # Both recovery and candidate GC share the one recovery S3 client.
            assert runtime.workspace_recovery_gc is not None
            assert runtime.publication_candidates_gc is not None
            assert runtime.workspace_recovery_gc._store._client is recovery_s3
            assert runtime.publication_candidates_gc._store._client is recovery_s3

            # BindingResolver reuses the shared eval_http client.
            assert runtime.consumer._kernel._binding is not None
            assert runtime.consumer._kernel._binding._http_client is runtime.eval_http

            # Connector reconciler and action executor share one HttpManifestSource.
            assert runtime.connector_loop is not None
            assert runtime.action_executor is not None
            executor_bindings = runtime.action_executor._in_force_digest.__self__  # type: ignore[union-attr]
            assert runtime.connector_loop._source is executor_bindings._manifests
        finally:
            await owner.aclose()

        # Each owned client closed exactly once; repeated aclose is a no-op.
        assert created_standard[0].closes == 1
        assert created_recovery[0].closes == 1
        assert manifest_closes == [True]
        await owner.aclose()
        assert created_standard[0].closes == 1
        assert created_recovery[0].closes == 1
        assert manifest_closes == [True]

    asyncio.run(go())


def test_await_bound_skips_unschedulable_probe_on_fast_warm_bind() -> None:
    """Target 6a: fast warm-pool binds (1-2 polls) issue zero pod_unschedulable reads."""

    class _FastWarmK8s:
        def __init__(self) -> None:
            self.claim_reads = 0
            self.pod_reads: list[str] = []

        def get_claim(
            self, name: str, *, request_timeout_seconds: float | None = None
        ) -> ClaimView:
            self.claim_reads += 1
            if self.claim_reads == 1:
                return ClaimView(
                    name=name,
                    ready=False,
                    sandbox_name=None,
                    created_at=None,
                    quota_rejection=None,
                    ready_reason=None,
                    ready_message=None,
                )
            return ClaimView(
                name=name,
                ready=True,
                sandbox_name="sb-warm-1",
                created_at=None,
                quota_rejection=None,
                ready_reason=None,
                ready_message=None,
            )

        def pod_unschedulable(
            self, name: str, *, request_timeout_seconds: float | None = None
        ) -> str | None:
            self.pod_reads.append(name)
            return None

    k8s = _FastWarmK8s()
    substrate = SandboxSubstrate.__new__(SandboxSubstrate)
    substrate._k8s = k8s  # type: ignore[assignment]
    substrate._config = SubstrateConfig(
        namespace="curie",
        warm_pool="curie-pool",
        claim_timeout_seconds=5.0,
        poll_interval_seconds=0.001,
    )

    sandbox_name = substrate._await_bound("claim-fast-1", time.monotonic() + 2.0)
    assert sandbox_name == "sb-warm-1"
    assert k8s.claim_reads == 2
    assert k8s.pod_reads == []


def test_await_bound_throttles_unschedulable_probes_during_cold_boot() -> None:
    """Target 6a: cold-boot polling throttles pod_unschedulable reads instead of every tick."""

    class _ColdBootK8s:
        def __init__(self) -> None:
            self.claim_reads = 0
            self.pod_reads: list[str] = []

        def get_claim(
            self, name: str, *, request_timeout_seconds: float | None = None
        ) -> ClaimView:
            self.claim_reads += 1
            if self.claim_reads < 10:
                return ClaimView(
                    name=name,
                    ready=False,
                    sandbox_name=None,
                    created_at=None,
                    quota_rejection=None,
                    ready_reason=None,
                    ready_message=None,
                )
            return ClaimView(
                name=name,
                ready=True,
                sandbox_name="sb-cold-1",
                created_at=None,
                quota_rejection=None,
                ready_reason=None,
                ready_message=None,
            )

        def pod_unschedulable(
            self, name: str, *, request_timeout_seconds: float | None = None
        ) -> str | None:
            self.pod_reads.append(name)
            return None

    k8s = _ColdBootK8s()
    substrate = SandboxSubstrate.__new__(SandboxSubstrate)
    substrate._k8s = k8s  # type: ignore[assignment]
    substrate._config = SubstrateConfig(
        namespace="curie",
        warm_pool="curie-pool",
        claim_timeout_seconds=5.0,
        poll_interval_seconds=0.001,
    )

    sandbox_name = substrate._await_bound("claim-cold-1", time.monotonic() + 2.0)
    assert sandbox_name == "sb-cold-1"
    assert k8s.claim_reads == 10
    # Polls 1..9 are not ready; probes happen on polls 3 and 7 only (2 instead of 9).
    assert len(k8s.pod_reads) == 2


def test_runtime_class_overhead_is_cached_within_ttl_and_refreshes_on_expiry(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Target 6b: successful RuntimeClass overhead lookups cache for TTL and refresh on expiry."""

    now = [1000.0]
    monkeypatch.setattr(k8s_module.time, "monotonic", lambda: now[0])

    reads: list[str] = []
    overhead_value = [{"cpu": "100m", "memory": "64Mi"}]

    class _FakeNodeApi:
        def read_runtime_class(self, name: str, **_kwargs: Any) -> Any:
            reads.append(name)
            return SimpleNamespace(overhead=SimpleNamespace(pod_fixed=dict(overhead_value[0])))

    client = KubernetesSandboxClient.__new__(KubernetesSandboxClient)
    client._node_api = _FakeNodeApi()  # type: ignore[assignment]

    spec = {"runtimeClassName": "kata", "containers": [{"name": "runner"}]}
    first = client._capacity_pod_spec(
        spec, runtime_class_overheads={}, request_timeout_seconds=5.0
    )
    second = client._capacity_pod_spec(
        spec, runtime_class_overheads={}, request_timeout_seconds=5.0
    )
    assert first["overhead"] == {"cpu": "100m", "memory": "64Mi"}
    assert second["overhead"] == {"cpu": "100m", "memory": "64Mi"}
    assert reads == ["kata"], "second call within TTL must hit the cache"

    # Mutating the returned dict must not poison the cache.
    first["overhead"]["cpu"] = "999m"
    third = client._capacity_pod_spec(
        spec, runtime_class_overheads={}, request_timeout_seconds=5.0
    )
    assert third["overhead"]["cpu"] == "100m"
    assert reads == ["kata"]

    # After TTL expires, the next lookup re-reads from the apiserver.
    now[0] += k8s_module._RUNTIME_CLASS_OVERHEAD_TTL_S + 1.0
    overhead_value[0] = {"cpu": "250m", "memory": "128Mi"}
    refreshed = client._capacity_pod_spec(
        spec, runtime_class_overheads={}, request_timeout_seconds=5.0
    )
    assert refreshed["overhead"] == {"cpu": "250m", "memory": "128Mi"}
    assert reads == ["kata", "kata"]


def test_runtime_class_overhead_errors_are_not_cached() -> None:
    """Target 6b: transient or API errors on read_runtime_class are never cached."""

    attempts = [0]

    class _FlakyNodeApi:
        def read_runtime_class(self, _name: str, **_kwargs: Any) -> Any:
            attempts[0] += 1
            if attempts[0] == 1:
                raise k8s_client.ApiException(status=503, reason="Service Unavailable")
            return SimpleNamespace(overhead=SimpleNamespace(pod_fixed={"cpu": "50m"}))

    client = KubernetesSandboxClient.__new__(KubernetesSandboxClient)
    client._node_api = _FlakyNodeApi()  # type: ignore[assignment]
    spec = {"runtimeClassName": "kata", "containers": [{"name": "runner"}]}

    with pytest.raises(KubeTransientError):
        client._capacity_pod_spec(spec, runtime_class_overheads={}, request_timeout_seconds=5.0)

    recovered = client._capacity_pod_spec(
        spec, runtime_class_overheads={}, request_timeout_seconds=5.0
    )
    assert recovered["overhead"] == {"cpu": "50m"}
    assert attempts[0] == 2


@asynccontextmanager
async def _local_api() -> AsyncIterator[tuple[str, list[dict[str, Any]]]]:
    seen: list[dict[str, Any]] = []

    async def handler(request: web.Request) -> web.Response:
        seen.append({"path": request.path, "body": await request.json()})
        if request.path.endswith("/channel-read/context"):
            return web.json_response(
                {
                    "token": "chr.tok.sig",
                    "generation": 1,
                    "expires_at": 1_900_000_000,
                    "turn_key": "turn-key-1",
                }
            )
        return web.Response(status=204)

    app = web.Application()
    app.router.add_route("*", "/{tail:.*}", handler)
    server = TestServer(app)
    await server.start_server()
    try:
        yield f"http://127.0.0.1:{server.port}", seen
    finally:
        await server.close()


def test_binding_reuses_injected_http_client(monkeypatch: pytest.MonkeyPatch) -> None:
    """Target 7: close_turn_memory and channel_read_context reuse an injected AsyncClient."""

    async def go() -> None:
        async with _local_api() as (url, seen), httpx.AsyncClient(timeout=10.0) as shared:
            def _forbid_new_client(*_args: Any, **_kwargs: Any) -> Any:
                raise AssertionError("must reuse injected httpx.AsyncClient")

            monkeypatch.setattr(httpx, "AsyncClient", _forbid_new_client)

            resolver = BindingResolver.__new__(BindingResolver)
            resolver._config = WorkerConfig(  # type: ignore[attr-defined]
                api_base_url=url, internal_worker_token="tok-shared"
            )
            resolver._http_client = shared  # type: ignore[attr-defined]

            await resolver.close_turn_memory(_AGENT, "evt-1#a")
            mint = await resolver.channel_read_context(
                agent_id=_AGENT,
                deployment_id=_DEPLOYMENT,
                event_id="evt-1",
                mode="open",
                owner="owner-1",
                default=("slack", "C0EXAMPLE1"),
                ttl_s=60,
            )
            assert mint is not None and mint.token == "chr.tok.sig"
            assert [call["path"] for call in seen] == [
                "/v1/internal/memory/closed-turns",
                "/v1/internal/channel-read/context",
            ]

    asyncio.run(go())


def test_http_manifest_source_reuses_single_client_and_closes_it(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Target 7: HttpManifestSource lazily creates one httpx.Client, reuses it, and closes it."""

    created: list[httpx.Client] = []
    calls: list[tuple[str, str]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        calls.append((request.method, request.url.path))
        if request.method == "GET":
            return httpx.Response(
                200,
                json={
                    "manifests": [],
                    "owned_secret_name": "sec",
                    "owned_secret_keys": [],
                    "proxy_identities": [],
                },
            )
        return httpx.Response(204)

    real_client = httpx.Client

    def tracking_client(*args: Any, **kwargs: Any) -> httpx.Client:
        kwargs["transport"] = httpx.MockTransport(handler)
        client = real_client(*args, **kwargs)
        created.append(client)
        return client

    monkeypatch.setattr(httpx, "Client", tracking_client)

    source = HttpManifestSource(
        api_base_url="http://api.example.com",
        api_key="k",
        release="curie",
        namespace="curie",
        app_name="curie",
    )
    assert created == [], "client should be lazily created on first request"

    source.rendered(agent_id="a-1", version_id="v-1")
    source.register_peer_credential(
        agent_id="a-1", connector="github", credential_sha256="a" * 64
    )
    source.register_proxy_public_key(
        agent_id="a-1", connector="github", key_generation=1, proxy_public_key="pub"
    )

    assert len(created) == 1, "all calls must reuse the same httpx.Client"
    assert not created[0].is_closed
    assert [m for m, _p in calls] == ["GET", "PUT", "PUT"]

    source.close()
    assert created[0].is_closed
    # Calling close() a second time is safe.
    source.close()


# Keep SandboxView imported for type/surface completeness checks if extended later.
_ = SandboxView
