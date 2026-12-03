"""Unit tests for API hot-path caching, batching, middleware, and I/O reuse."""

from __future__ import annotations

import asyncio
import hashlib
import io
import json
import re
import tarfile
import threading
import uuid
from types import SimpleNamespace
from typing import Any

import httpx
import pytest
from aci_protocol import QueuedTurn, ReplyHandle, TurnSource
from curie_api import action_undoable, auth, bundles, deploy, langfuse
from curie_api import workitem_reconciler as reconciler_mod
from curie_api.config import Settings, get_settings
from curie_api.deps import get_langfuse, get_pod_lister, get_pod_log_reader
from curie_api.k8s import KubernetesPodLister, LazyPodLister, NullPodLister
from curie_api.langfuse import LangfuseClient, LangfuseReadLimitExceeded
from curie_api.main import (
    HttpTelemetryMiddleware,
    _route_template,
    _RouteTemplateIndex,
    create_app,
)
from curie_api.models import AgentVersion, ConsoleSession, Principal
from curie_api.routers import observability as observability_router
from curie_api.routers import runs as runs_router
from curie_api.workitem_reconciler import WorkItemReconciler
from fastapi import FastAPI
from fastapi.testclient import TestClient
from redis.exceptions import ResponseError
from starlette.requests import Request


def _make_bundle_bytes(
    *,
    connectors_yaml: str | None = None,
    deploy_yaml: str | None = None,
    approval_policy: dict[str, Any] | None = None,
    extra_files: dict[str, bytes] | None = None,
) -> bytes:
    manifest: dict[str, Any] = {
        "name": "acme-perf-bot",
        "version": "0.1.0",
        "description": "test bundle",
    }
    if approval_policy is not None:
        manifest["approvalPolicy"] = approval_policy
    files: dict[str, bytes] = {
        ".claude-plugin/plugin.json": json.dumps(manifest).encode("utf-8"),
        "skills/acme-perf-bot/SKILL.md": (
            b"---\nname: acme-perf-bot\ndescription: test\n---\nhello\n"
        ),
    }
    if connectors_yaml is not None:
        files["connectors.yaml"] = connectors_yaml.encode("utf-8")
    if deploy_yaml is not None:
        files["deploy.yaml"] = deploy_yaml.encode("utf-8")
    if extra_files:
        files.update(extra_files)
    buf = io.BytesIO()
    with tarfile.open(fileobj=buf, mode="w:gz") as tf:
        for rel, content in files.items():
            info = tarfile.TarInfo(f"acme-perf-bot/{rel}")
            info.size = len(content)
            tf.addfile(info, io.BytesIO(content))
    return buf.getvalue()


class _CountingObjectStore:
    def __init__(self, objects: dict[str, bytes]) -> None:
        self._objects = dict(objects)
        self.get_calls: list[str] = []
        self.put_calls: list[tuple[str, bytes, str]] = []
        self.fail_keys: set[str] = set()

    async def get(self, key: str) -> bytes:
        self.get_calls.append(key)
        if key in self.fail_keys:
            raise RuntimeError("transient object store outage")
        return self._objects[key]

    async def put(self, key: str, data: bytes, content_type: str) -> None:
        self.put_calls.append((key, data, content_type))
        self._objects[key] = data


# --------------------------------------------------------------------------- #
# 1. action_undoable: immutable bundle_ref -> _sealed_connectors LRU cache
# --------------------------------------------------------------------------- #


def test_sealing_custody_caches_immutable_bundle_ref_and_never_caches_errors(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    action_undoable._SEALED_CONNECTORS.clear()
    agent_id = uuid.uuid4()
    digest = "sha256:" + "ab" * 32
    sealed_yaml = (
        "connectors:\n"
        "  k8s:\n"
        f"    image: ghcr.io/example/k8s@{digest}\n"
        "    secrets:\n"
        "      - name: SNAPSHOT_SEALING_KEY\n"
        "        from_secret: k8s-seal\n"
    )
    unsealed_yaml = f"connectors:\n  k8s:\n    image: ghcr.io/example/k8s@{digest}\n"
    ref_v1 = f"bundles/{agent_id}/{uuid.uuid4()}.tar.gz"
    ref_v2 = f"bundles/{agent_id}/{uuid.uuid4()}.tar.gz"
    store = _CountingObjectStore(
        {
            ref_v1: _make_bundle_bytes(connectors_yaml=sealed_yaml),
            ref_v2: _make_bundle_bytes(connectors_yaml=unsealed_yaml),
        }
    )

    current_ref = {"ref": ref_v1}

    async def fake_in_force(_session: Any, _wanted: Any) -> dict[uuid.UUID, str]:
        return {agent_id: current_ref["ref"]}

    monkeypatch.setattr(action_undoable, "in_force_bundle_refs", fake_in_force)

    # Transient S3 error fails closed and is NOT cached.
    store.fail_keys.add(ref_v1)
    first = asyncio.run(action_undoable.sealing_custody(None, store, [agent_id]))  # type: ignore[arg-type]
    assert first == {agent_id: frozenset()}
    assert ref_v1 not in action_undoable._SEALED_CONNECTORS
    assert store.get_calls == [ref_v1]

    # Once S3 recovers, custody resolves and is cached on subsequent calls.
    store.fail_keys.remove(ref_v1)
    second = asyncio.run(action_undoable.sealing_custody(None, store, [agent_id]))  # type: ignore[arg-type]
    third = asyncio.run(action_undoable.sealing_custody(None, store, [agent_id]))  # type: ignore[arg-type]
    assert second == {agent_id: frozenset({"k8s"})}
    assert third == {agent_id: frozenset({"k8s"})}
    assert store.get_calls == [ref_v1, ref_v1]

    # Deploying a new version changes in_force_bundle_refs immediately.
    current_ref["ref"] = ref_v2
    fourth = asyncio.run(action_undoable.sealing_custody(None, store, [agent_id]))  # type: ignore[arg-type]
    assert fourth == {agent_id: frozenset()}
    assert store.get_calls == [ref_v1, ref_v1, ref_v2]
    action_undoable._SEALED_CONNECTORS.clear()


def test_sealing_custody_cache_evicts_lru_entries(monkeypatch: pytest.MonkeyPatch) -> None:
    action_undoable._SEALED_CONNECTORS.clear()
    monkeypatch.setattr(action_undoable, "_SEALED_CONNECTORS_LIMIT", 2)
    agent_id = uuid.uuid4()
    bundle_bytes = _make_bundle_bytes()
    refs = [f"bundles/{agent_id}/{i}.tar.gz" for i in range(3)]
    store = _CountingObjectStore(dict.fromkeys(refs, bundle_bytes))
    current = {"ref": refs[0]}

    async def fake_in_force(_session: Any, _wanted: Any) -> dict[uuid.UUID, str]:
        return {agent_id: current["ref"]}

    monkeypatch.setattr(action_undoable, "in_force_bundle_refs", fake_in_force)

    for ref in refs:
        current["ref"] = ref
        asyncio.run(action_undoable.sealing_custody(None, store, [agent_id]))  # type: ignore[arg-type]

    assert list(action_undoable._SEALED_CONNECTORS) == [refs[1], refs[2]]
    action_undoable._SEALED_CONNECTORS.clear()


# --------------------------------------------------------------------------- #
# 2. deploy & gitflow single-fetch / single-extract & off-loop sha256
# --------------------------------------------------------------------------- #


def test_check_stored_bundle_for_deploy_fetches_and_extracts_once(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    version_id = uuid.uuid4()
    bundle_ref = f"bundles/{uuid.uuid4()}/{version_id}.tar.gz"
    archive = _make_bundle_bytes(
        approval_policy={"gates": [{"gate": "shell", "route": "ops"}]}
    )
    store = _CountingObjectStore({bundle_ref: archive})
    version = AgentVersion(
        id=version_id,
        agent_id=uuid.uuid4(),
        version_label="v1",
        created_by="test",
        bundle_ref=bundle_ref,
    )

    extract_calls = 0
    real_extract = bundles.extract_stored_bundle

    def spy_extract(*args: Any, **kwargs: Any) -> None:
        nonlocal extract_calls
        extract_calls += 1
        real_extract(*args, **kwargs)

    monkeypatch.setattr(bundles, "extract_stored_bundle", spy_extract)

    asyncio.run(
        deploy.check_stored_bundle_for_deploy(store, version, {"ops": {"kind": "slack"}})
    )
    assert store.get_calls == [bundle_ref]
    assert extract_calls == 1

    # Unbound route still fails closed with ApprovalRoutesUnbound.
    with pytest.raises(deploy.ApprovalRoutesUnbound):
        asyncio.run(deploy.check_stored_bundle_for_deploy(store, version, {}))

    # Over-cap archive still fails with BundleTooLarge before intake/routes.
    tight = Settings(bundle_max_uncompressed_bytes=10)
    with pytest.raises(deploy.BundleTooLarge):
        asyncio.run(deploy.check_stored_bundle_for_deploy(store, version, {}, tight))

    # Intake checks preserve refusal order: SealingKeyCustody before retired result,
    # and retired result before unbound approval routes.
    bad_custody_ref = f"bundles/{uuid.uuid4()}/{uuid.uuid4()}.tar.gz"
    retired_ref = f"bundles/{uuid.uuid4()}/{uuid.uuid4()}.tar.gz"
    digest = "sha256:" + "ab" * 32
    bad_custody_archive = _make_bundle_bytes(
        connectors_yaml=(
            "connectors:\n"
            "  k8s:\n"
            f"    image: ghcr.io/example/k8s@{digest}\n"
            "    secrets: [SNAPSHOT_SEALING_KEY]\n"
        ),
        approval_policy={"gates": [{"gate": "shell", "route": "ops"}]},
        extra_files={"workflow/result.json": b"{}"},
    )
    retired_archive = _make_bundle_bytes(
        approval_policy={"gates": [{"gate": "shell", "route": "ops"}]},
        extra_files={"workflow/result.json": b"{}"},
    )
    intake_store = _CountingObjectStore(
        {bad_custody_ref: bad_custody_archive, retired_ref: retired_archive}
    )
    bad_custody_ver = AgentVersion(
        id=uuid.uuid4(),
        agent_id=uuid.uuid4(),
        version_label="v2",
        created_by="test",
        bundle_ref=bad_custody_ref,
    )
    with pytest.raises(deploy.SealingKeyCustody):
        asyncio.run(deploy.check_stored_bundle_for_deploy(intake_store, bad_custody_ver, {}))
    assert intake_store.get_calls == [bad_custody_ref]

    retired_ver = AgentVersion(
        id=uuid.uuid4(),
        agent_id=uuid.uuid4(),
        version_label="v3",
        created_by="test",
        bundle_ref=retired_ref,
    )
    with pytest.raises(deploy.BundleInvalid) as exc_info:
        asyncio.run(deploy.check_stored_bundle_for_deploy(intake_store, retired_ver, {}))
    assert any(
        err.get("code") == bundles.RETIRED_RESULT_DECLARATION_CODE
        for err in exc_info.value.errors
    )
    assert intake_store.get_calls == [bad_custody_ref, retired_ref]


def test_validate_archive_for_gitflow_extracts_once(monkeypatch: pytest.MonkeyPatch) -> None:
    archive = _make_bundle_bytes(
        deploy_yaml="targets:\n  dev:\n    env: dev\n    agent: acme-dev\n",
        approval_policy={"gates": [{"gate": "shell", "route": "ops"}]},
    )
    extract_calls = 0
    real_extract = bundles.extract_and_validate

    def spy_extract(*args: Any, **kwargs: Any) -> Any:
        nonlocal extract_calls
        extract_calls += 1
        return real_extract(*args, **kwargs)

    monkeypatch.setattr(bundles, "extract_and_validate", spy_extract)

    inspected = deploy.validate_archive_for_gitflow(archive, Settings())
    assert extract_calls == 1
    assert inspected.extension == ".tar.gz"
    assert inspected.targets is not None
    assert inspected.targets.targets["dev"].agent == "acme-dev"
    assert inspected.route_map == {"shell": "ops"}


def test_store_bundle_computes_sha256_off_event_loop(monkeypatch: pytest.MonkeyPatch) -> None:
    payload = b"bundle-bytes-for-offloop-digest"
    agent_id = uuid.uuid4()
    version = AgentVersion(
        id=uuid.uuid4(),
        agent_id=agent_id,
        version_label="v1",
        created_by="test",
    )
    store = _CountingObjectStore({})
    hash_thread_ids: list[int] = []
    real_sha256_hex = deploy._sha256_hex

    def spy_sha256_hex(data: bytes) -> str:
        hash_thread_ids.append(threading.get_ident())
        return real_sha256_hex(data)

    async def fake_attach(
        _session: Any, ver: AgentVersion, key: str, digest: str
    ) -> AgentVersion:
        ver.bundle_ref = key
        ver.bundle_sha256 = digest
        return ver

    monkeypatch.setattr(deploy, "_sha256_hex", spy_sha256_hex)
    monkeypatch.setattr(deploy.crud_versions, "attach_bundle", fake_attach)

    async def run() -> tuple[int, Any]:
        loop_tid = threading.get_ident()
        out = await deploy.store_bundle(
            store,
            None,  # type: ignore[arg-type]
            agent_id,
            version,
            payload,
            ".tar.gz",
            "application/gzip",
        )
        return loop_tid, out

    loop_tid, out = asyncio.run(run())
    assert hash_thread_ids and hash_thread_ids[0] != loop_tid
    assert out.bundle_sha256 == hashlib.sha256(payload).hexdigest()
    assert out.size_bytes == len(payload)


# --------------------------------------------------------------------------- #
# 4. HttpTelemetryMiddleware: _RouteTemplateIndex parity & O(1) static fast path
# --------------------------------------------------------------------------- #


def _concrete_path_for(template: str) -> str:
    def replace(match: re.Match[str]) -> str:
        raw = match.group(1)
        if ":path" in raw:
            return "nested/segment/key"
        return "00000000-0000-0000-0000-000000000001"

    return re.sub(r"\{([^}]+)\}", replace, template)


def test_route_template_index_matches_linear_scan_for_every_api_route() -> None:
    app = create_app()
    index = _RouteTemplateIndex(app.routes)
    middleware = HttpTelemetryMiddleware(app, application=app)

    assert index._fallbacks == []

    leaf_routes: list[Any] = []
    for route in app.routes:
        included = getattr(route, "original_router", None)
        if included is not None and not getattr(route, "path", None):
            leaf_routes.extend(getattr(included, "routes", ()))
        else:
            leaf_routes.append(route)

    checked = 0
    for route in leaf_routes:
        path_template = getattr(route, "path", None)
        methods = getattr(route, "methods", None)
        if not path_template or not methods:
            continue
        concrete = _concrete_path_for(str(path_template))
        for method in (*sorted(methods), "PROPFIND"):
            scope: dict[str, Any] = {"type": "http", "method": method, "path": concrete}
            expected = _route_template(app, Request(scope))
            assert index.resolve(scope) == expected, (method, concrete, path_template)
            assert middleware._resolve_operation(scope) == expected
            checked += 1

    assert checked > 500
    assert ("GET", "/health") in index._static_full
    assert ("GET", "/ready") in index._static_full
    assert ("GET", "/actions") in index._static_full
    assert ("POST", "/channels/turns") in index._static_full

    for bogus in ("/does-not-exist", "/agents/a/b/c/d/e/f", "/not/a/route/123"):
        scope = {"type": "http", "method": "GET", "path": bogus}
        assert index.resolve(scope) == _route_template(app, Request(scope)) == "unmatched"

    # Dynamically added routes trigger index refresh.
    @app.get("/dynamic-test-route")
    async def _dynamic() -> dict[str, str]:
        return {"ok": "yes"}

    dyn_scope: dict[str, Any] = {"type": "http", "method": "GET", "path": "/dynamic-test-route"}
    assert middleware._resolve_operation(dyn_scope) == "/dynamic-test-route"


# --------------------------------------------------------------------------- #
# 5. auth.authenticate_administrator passes live_row to avoid duplicate lookup
# --------------------------------------------------------------------------- #


def test_authenticate_administrator_passes_live_row_to_authorized_console_principal(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    principal_id = uuid.uuid4()
    session_row = ConsoleSession(id=uuid.uuid4(), principal_id=principal_id)
    principal = Principal(
        id=principal_id,
        tenant_id=uuid.uuid4(),
        idp_issuer="https://idp.example.com",
        idp_subject="sub-1",
    )

    class _FakeSessionCtx:
        async def __aenter__(self) -> object:
            return object()

        async def __aexit__(self, *_args: object) -> None:
            return None

    app = FastAPI()
    app.state.sessionmaker = lambda: _FakeSessionCtx()
    scope = {
        "type": "http",
        "asgi": {"version": "3.0"},
        "http_version": "1.1",
        "method": "GET",
        "scheme": "https",
        "path": "/agents",
        "raw_path": b"/agents",
        "query_string": b"",
        "headers": [(b"cookie", f"{auth.CONSOLE_SESSION_COOKIE}=tok-123".encode())],
        "client": ("127.0.0.1", 5000),
        "server": ("testserver", 443),
        "root_path": "",
        "app": app,
    }
    request = Request(scope)

    live_calls = 0
    received_live_rows: list[Any] = []

    async def fake_live_console_session(_session: Any, _token: str) -> ConsoleSession:
        nonlocal live_calls
        live_calls += 1
        return session_row

    async def fake_authorized_console_principal(
        _session: Any, _token: str, *, live_row: ConsoleSession | None = None
    ) -> Principal:
        received_live_rows.append(live_row)
        return principal

    from curie_api.crud import console as crud_console

    monkeypatch.setattr(crud_console, "live_console_session", fake_live_console_session)
    monkeypatch.setattr(auth, "authorized_console_principal", fake_authorized_console_principal)

    actor = asyncio.run(auth.authenticate_administrator(request, None))
    assert actor.kind == "console_session"
    assert actor.subject == f"principal:{principal_id}"
    assert live_calls == 1
    assert received_live_rows == [session_row]


# --------------------------------------------------------------------------- #
# 6. WorkItemReconciler: reused httpx.AsyncClient & cached XGROUP CREATE
# --------------------------------------------------------------------------- #


def test_work_item_reconciler_reuses_http_client_and_closes_cleanly() -> None:
    reconciler = WorkItemReconciler(None, None, Settings())  # type: ignore[arg-type]

    async def exercise() -> None:
        first = reconciler._get_http_client()
        second = reconciler._get_http_client()
        assert first is second
        assert not first.is_closed
        await reconciler.aclose()
        assert first.is_closed
        third = reconciler._get_http_client()
        assert third is not first
        await reconciler.aclose()

    asyncio.run(exercise())


def test_work_item_reconciler_ensures_group_once_and_recovers_from_nogroup(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    ensure_calls: list[tuple[str, str]] = []

    async def fake_ensure_group(
        _valkey: Any, stream: str, group: str, *, start_id: str = "$"
    ) -> None:
        del start_id
        ensure_calls.append((stream, group))

    class _FakeValkey:
        def __init__(self) -> None:
            self.fail_next_xadd = False
            self.xadd_calls = 0
            self.eval_calls = 0

        async def xadd(self, _stream: str, _fields: Any) -> str:
            self.xadd_calls += 1
            if self.fail_next_xadd:
                self.fail_next_xadd = False
                raise ResponseError("NOGROUP No such key or consumer group")
            return f"0-{self.xadd_calls}"

        async def eval(self, *_args: Any) -> int:
            self.eval_calls += 1
            return 1

    monkeypatch.setattr(reconciler_mod, "ensure_group", fake_ensure_group)
    fake_valkey = _FakeValkey()
    reconciler = WorkItemReconciler(None, fake_valkey, Settings())  # type: ignore[arg-type]
    turn = QueuedTurn(
        event_id="evt-1",
        conversation_id="C0EXAMPLE1",
        author="U0EXAMPLE1",
        text="hello",
        source=TurnSource.WEBHOOK,
        reply_handle=ReplyHandle(kind="slack", channel="C0EXAMPLE1", placeholder=None),
        received_at="2026-10-03T00:00:00+00:00",
    )

    async def exercise() -> None:
        await reconciler._xadd(turn)
        await reconciler._xadd(turn)
        await reconciler._xadd(turn, marker=("marker-1", 60))
        assert len(ensure_calls) == 1
        assert fake_valkey.xadd_calls == 2
        assert fake_valkey.eval_calls == 1

        # Defensive recovery when stream/group disappears mid-run.
        fake_valkey.fail_next_xadd = True
        await reconciler._xadd(turn)
        assert len(ensure_calls) == 2
        assert fake_valkey.xadd_calls == 4

    asyncio.run(exercise())


# --------------------------------------------------------------------------- #
# 7. Langfuse parallel paging / v4 batches, concurrent runs fetch, pod check
# --------------------------------------------------------------------------- #


def test_langfuse_get_all_fetches_pages_concurrently_and_preserves_order() -> None:
    in_flight = 0
    max_in_flight = 0
    second_wave_entered = asyncio.Event()

    async def handler(request: httpx.Request) -> httpx.Response:
        nonlocal in_flight, max_in_flight
        page = int(request.url.params["page"])
        limit = int(request.url.params["limit"])
        if page > 1:
            in_flight += 1
            max_in_flight = max(max_in_flight, in_flight)
            if in_flight >= 2:
                second_wave_entered.set()
            try:
                await asyncio.wait_for(second_wave_entered.wait(), timeout=2.0)
            finally:
                in_flight -= 1
        start = (page - 1) * limit
        data = [{"id": f"t-{i}"} for i in range(start, start + limit)]
        return httpx.Response(200, json={"data": data, "meta": {"totalPages": 4}})

    async def exercise() -> list[dict[str, Any]]:
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http:
            client = LangfuseClient(Settings(), http)
            return await client.list_traces_by_tags(["eval"])

    rows = asyncio.run(exercise())
    assert max_in_flight >= 2
    assert len(rows) == 400
    assert [row["id"] for row in rows[:3]] == ["t-0", "t-1", "t-2"]
    assert [row["id"] for row in rows[-3:]] == ["t-397", "t-398", "t-399"]


def test_langfuse_v4_list_traces_batches_concurrently_within_limit() -> None:
    in_flight = 0
    max_in_flight = 0
    both_entered = asyncio.Event()
    total_traces = 150
    all_obs = [
        {
            "id": f"root-{i}",
            "traceId": f"t{i:03d}",
            "type": "SPAN",
            "name": "agent.run",
            "traceName": f"curie-run:agent-A-{i}",
            "startTime": f"2026-11-17T10:{i // 60:02d}:{i % 60:02d}.000Z",
            "parentObservationId": None,
            "isRootObservation": True,
            "tags": [],
        }
        for i in range(total_traces)
    ]
    all_obs.reverse()

    async def handler(request: httpx.Request) -> httpx.Response:
        nonlocal in_flight, max_in_flight
        params = request.url.params
        if params.get("isRootObservation") == "true":
            in_flight += 1
            max_in_flight = max(max_in_flight, in_flight)
            if in_flight >= 2:
                both_entered.set()
            try:
                await asyncio.wait_for(both_entered.wait(), timeout=2.0)
            finally:
                in_flight -= 1
            filters = json.loads(params["filter"])
            wanted = set(filters[0]["value"])
            matched = [o for o in all_obs if o["traceId"] in wanted]
            return httpx.Response(200, json={"data": matched, "meta": {}})
        limit = int(params.get("limit", "100"))
        cursor = int(params.get("cursor", "0"))
        page = all_obs[cursor : cursor + limit]
        meta = {"cursor": str(cursor + limit)} if cursor + limit < len(all_obs) else {}
        return httpx.Response(200, json={"data": page, "meta": meta})

    async def exercise() -> list[dict[str, Any]]:
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http:
            client = LangfuseClient(Settings(langfuse_api_version="v4"), http)
            return await client.list_traces(limit=total_traces)

    traces = asyncio.run(exercise())
    assert 2 <= max_in_flight <= langfuse._MAX_CONCURRENT_REQUESTS
    assert [t["id"] for t in traces] == [f"t{i:03d}" for i in range(total_traces - 1, -1, -1)]


def test_runs_router_fetches_observations_and_trace_concurrently() -> None:
    both_started = asyncio.Event()
    started_count = 0

    class _BarrierLangfuse:
        async def get_observations(self, trace_id: str) -> list[dict[str, Any]]:
            nonlocal started_count
            started_count += 1
            if started_count == 2:
                both_started.set()
            await asyncio.wait_for(both_started.wait(), timeout=2.0)
            return [{"id": "root", "type": "SPAN", "name": "agent.run", "startTime": "1"}]

        async def get_trace(self, trace_id: str) -> dict[str, Any]:
            nonlocal started_count
            started_count += 1
            if started_count == 2:
                both_started.set()
            await asyncio.wait_for(both_started.wait(), timeout=2.0)
            return {"id": trace_id, "name": "demo"}

    app = FastAPI()
    app.include_router(runs_router.router)
    app.dependency_overrides[get_langfuse] = lambda: _BarrierLangfuse()
    headers = {"X-API-Key": get_settings().api_key}
    with TestClient(app) as client:
        resp = client.get("/langfuse/traces/abc", headers=headers)
    assert resp.status_code == 200
    assert resp.json()["trace"]["id"] == "abc"
    assert started_count == 2


def test_kubernetes_pod_lister_is_runner_pod_uses_field_selector() -> None:
    recorded: list[dict[str, Any]] = []

    class _FakeCoreV1:
        def list_namespaced_pod(self, **kwargs: Any) -> Any:
            recorded.append(kwargs)
            return SimpleNamespace(
                items=[SimpleNamespace(metadata=SimpleNamespace(name="runner-abc"))]
            )

    lister = KubernetesPodLister(_FakeCoreV1())
    assert lister.is_runner_pod("curie", "app.kubernetes.io/component=runner-sandbox", "runner-abc")
    assert recorded == [
        {
            "namespace": "curie",
            "label_selector": "app.kubernetes.io/component=runner-sandbox",
            "field_selector": "metadata.name=runner-abc",
        }
    ]
    assert not lister.is_runner_pod("curie", "app=runner", "bad,pod=1")
    assert len(recorded) == 1

    # LazyPodLister delegates to is_runner_pod when available.
    lazy = LazyPodLister(lambda: lister)
    assert lazy.is_runner_pod("curie", "app=runner", "runner-abc")
    assert recorded[-1]["field_selector"] == "metadata.name=runner-abc"

    # NullPodLister degrades to 503 via NoClusterConfigured.
    with pytest.raises(Exception, match="no kubernetes cluster"):
        NullPodLister().is_runner_pod("curie", "app=runner", "runner-abc")


def test_runner_logs_route_prefers_is_runner_pod_over_full_list() -> None:
    calls: list[tuple[str, str, str, str]] = []

    class _TargetedLister:
        def list_runner_pods(self, namespace: str, label_selector: str) -> list[str]:
            calls.append(("list", namespace, label_selector, ""))
            return []

        def is_runner_pod(self, namespace: str, label_selector: str, pod: str) -> bool:
            calls.append(("is_runner_pod", namespace, label_selector, pod))
            return pod == "runner-abc"

    class _FakeReader:
        def read(
            self,
            namespace: str,
            pod: str,
            container: str | None,
            tail_lines: int | None,
            previous: bool,
        ) -> str:
            return f"logs:{namespace}/{pod}"

    app = FastAPI()
    app.include_router(observability_router.router)
    app.dependency_overrides[get_pod_lister] = lambda: _TargetedLister()
    app.dependency_overrides[get_pod_log_reader] = lambda: _FakeReader()
    headers = {"X-API-Key": get_settings().api_key}
    with TestClient(app) as client:
        ok = client.get("/observability/runners/curie/runner-abc/logs", headers=headers)
        denied = client.get("/observability/runners/curie/other-pod/logs", headers=headers)
    assert ok.status_code == 200
    assert ok.json()["logs"] == "logs:curie/runner-abc"
    assert denied.status_code == 403
    assert [c[0] for c in calls] == ["is_runner_pod", "is_runner_pod"]


def test_langfuse_get_all_respects_require_complete_bound() -> None:
    def handler(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json={"data": [{"id": "1"}], "meta": {"totalPages": 10}})

    async def exercise() -> None:
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http:
            client = LangfuseClient(Settings(), http)
            with pytest.raises(LangfuseReadLimitExceeded):
                await client._get_all(
                    "/api/public/traces", {}, max_pages=3, require_complete=True
                )

    asyncio.run(exercise())


def test_ready_probe_uses_lightweight_agents_select() -> None:
    executed_sql: list[str] = []

    class _RecordingSession:
        async def __aenter__(self) -> _RecordingSession:
            return self

        async def __aexit__(self, *_args: object) -> None:
            return None

        async def execute(self, statement: Any) -> object:
            executed_sql.append(str(statement))
            return object()

    app = create_app()
    app.state.liveness_sessionmaker = lambda: _RecordingSession()
    ready_endpoint = next(
        route.endpoint
        for route in app.routes
        if getattr(route, "path", None) == "/ready"
    )
    scope: dict[str, Any] = {
        "type": "http",
        "method": "GET",
        "path": "/ready",
        "headers": [],
        "app": app,
    }
    result = asyncio.run(ready_endpoint(Request(scope)))
    assert result == {"status": "ok"}
    assert len(executed_sql) == 1
    sql = executed_sql[0].lower()
    assert "agents" in sql
    assert "limit" in sql
    assert "agent_channels" not in sql
    assert "order by" not in sql
