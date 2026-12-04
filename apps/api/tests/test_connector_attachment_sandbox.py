"""Verified upload through the kernel, static sandbox, proxy, and API signer."""

from __future__ import annotations

import asyncio
import json
import ssl
import sys
import time
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from uuid import UUID, uuid4

import httpx
import pytest
import redis
import redis.asyncio as aredis
from aci_protocol import Attachment
from aiohttp import web
from aiohttp.test_utils import TestServer
from curie_api.config import get_settings
from curie_api.connector_proofs import ConnectorProofSigner
from curie_connector_auth import PinnedKeys, Verifier, upload_sha256
from curie_connector_proxy import caller, proof, server
from curie_internal.connector_endpoints import BINDING_ENV
from curie_test_support.static_shell import CONTROL_TOKEN, SupervisorProcess, make_shell_tls
from curie_worker import caller_token
from curie_worker.attachments import AttachmentCoordinator, AttachmentLimits
from curie_worker.behaviorpacks import BehaviorPacks
from curie_worker.binding import HttpIdentityBinding
from curie_worker.bundle_store import BundleStore
from curie_worker.config import WorkerConfig
from curie_worker.delivery_lease import DeliveryLeaseStore
from curie_worker.kernel.core import Kernel
from curie_worker.ledger_client import ThreadAttachmentLedgerClient
from curie_worker.markers import Markers
from curie_worker.runner_client import RunnerClient
from curie_worker.sandbox import (
    AffinityStore,
    SandboxSubstrate,
    StaticPoolSandboxClient,
    StaticShellSlot,
    SubstrateConfig,
    shell_ssl_context,
)
from curie_worker.threadlock import ThreadLock
from curie_worker.workspace import WorkspaceObjectStore
from fastapi.testclient import TestClient

from apps.api.tests.test_connector_workload_exchange import (
    _CALLER_PUBLIC,
    _CALLER_SEED,
    _create_agent,
    _provision_proxy_key,
    _upload_bundle,
    proof_env,  # noqa: F401
)
from apps.worker.tests.attachment_fixtures import FakeSlackFiles
from apps.worker.tests.queue_fixtures import qevent
from apps.worker.tests.sandbox.test_static_qualification import _bundle
from apps.worker.tests.test_connector_proxy_proof import _https_server, _make_tls_bundle

_INBOUND = b"an original inbound file"
_OUTPUT = b"generated scratch data"
_BUNDLE_REF = "connector-fixture.tar.gz"
_UPLOAD = "/v1/upload"
_EXCHANGE = "/v1/connector-proofs/exchange"
_BOOT = b"""
import asyncio
import os
import runpy
import subprocess
import sys

from curie_runner import fake
from curie_runner.subprocess_env import cli_parent_env


class FixtureModel(fake.FakeModelSession):
    async def query(self, text):
        await asyncio.to_thread(
            subprocess.run,
            [sys.executable, "-I", "-m", "curie_runner.shell_launcher", "-c",
             'exec "$CURIE_SHELL_PYTHON" "$CURIE_PLUGIN_DIR/upload.py"'],
            env=cli_parent_env(os.environ), check=True, timeout=15,
        )
        await super().query(text)


fake.FakeModelSession = FixtureModel
runpy.run_module("curie_runner", run_name="__main__")
"""
_UPLOAD_FIXTURE = b"""
import json
import os
import urllib.error
import urllib.request
from pathlib import Path

bundle = Path(os.environ["CURIE_PLUGIN_DIR"])
original = (bundle.parent / "attachments" / "inbound.txt").read_bytes()
scratch = Path(os.environ["HOME"]) / "output.txt"
scratch.write_bytes(b"generated scratch data")
endpoint = json.loads(os.environ["CURIE_CONNECTOR_UPLOAD_ENDPOINTS"])["billing"]
token_file = Path(os.environ["CURIE_CONNECTOR_UPLOAD_TOKENS_FILE"])
credentials = json.loads(token_file.read_text())
statuses = []
for payload, require_attachment in (
    (original, True),
    (scratch.read_bytes(), True),
    (original + b" changed", True),
    (scratch.read_bytes(), False),
):
    token_key = "attachment_upload:billing" if require_attachment else "billing"
    headers = {"X-Curie-Caller": credentials[token_key]}
    if require_attachment:
        headers["X-Curie-Require-Attachment"] = "1"
    request = urllib.request.Request(endpoint, data=payload, headers=headers)
    try:
        with urllib.request.urlopen(request, timeout=4) as response:
            statuses.append(response.status)
    except urllib.error.HTTPError as response:
        statuses.append(response.code)
(Path(os.environ["HOME"]) / "upload-status.json").write_text(json.dumps(statuses))
"""


class _Binding:
    def __init__(self, agent: dict[str, Any], tenant: str, upload: str) -> None:
        self.agent_id = UUID(agent["id"])
        self.tenant = UUID(tenant)
        self.upload = upload

    async def resolve(self, _kind: str, _adapter: str | None, _channel: str) -> Any:
        return SimpleNamespace(
            agent_id=self.agent_id,
            agent_name="acme-dev",
            deployment_id=None,
            workspace_enabled=False,
            endpoint=None,
            adapter=None,
        )

    async def identity_binding(self, kind: str, adapter: str | None, address: str) -> Any:
        return HttpIdentityBinding(
            tenant_id=self.tenant,
            agent_id=self.agent_id,
            binding_id=uuid4(),
            binding_generation=1,
            http_identity_required=False,
        )

    def packs_for(self, _resolved: object) -> BehaviorPacks:
        return BehaviorPacks()

    def boot_env(self, _resolved: object, _thread: str, **_kwargs: object) -> dict[str, str]:
        return {
            "CURIE_FAKE_MODEL": "1",
            "CURIE_BUNDLE_REF": _BUNDLE_REF,
            "CURIE_RUNNER_TOKEN": "runner-fixture-" + uuid4().hex,
            "CURIE_CONNECTOR_CALLER_TOKEN": caller_token.mint(
                _CALLER_SEED,
                agent="acme-dev",
                exp=int(time.time()) + 60,
            ),
            "CURIE_SESSION_ID": "attachment-fixture-" + uuid4().hex,
            "CURIE_BUDGET": '{"max_output_tokens_per_run":1000,"max_usd_per_day":1}',
            "OTEL_SDK_DISABLED": "true",
            BINDING_ENV: json.dumps(
                {
                    "version": 1,
                    "agent": "acme-dev",
                    "connectors": {"billing": {"base_url": self.upload, "upload_url": self.upload}},
                }
            ),
        }


class _Replies:
    async def emit(self, event: Any, **kwargs: Any) -> None:
        return None


@pytest.mark.usefixtures("clean_db", "proof_env")
def test_worker_and_sandbox_upload_only_verified_attachment_bytes(
    client: TestClient,
    auth_headers: dict[str, str],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    prefix = f"test-attachment-upload:{uuid4().hex}"
    monkeypatch.setenv("KEY_PREFIX", prefix)
    monkeypatch.setenv("ATTACHMENT_SANDBOX_KEY_PREFIX", prefix + ":sandbox")
    get_settings.cache_clear()
    settings = get_settings()
    agent = _create_agent(client, auth_headers, "acme-dev")
    version = _upload_bundle(
        client,
        auth_headers,
        agent["id"],
        "connectors:\n  billing:\n    image: acme/billing:1.0\n"
        "    workload_proof_verification: true\n",
    )
    registration = client.put(
        f"/agents/{agent['id']}/connectors/billing",
        json={"proof_required": True},
        headers=auth_headers,
    ).json()
    rendered = client.get(
        f"/agents/{agent['id']}/versions/{version}/connectors",
        params={"release": "test", "namespace": "test", "app_name": "curie"},
        headers=auth_headers,
    )
    assert rendered.status_code == 200, rendered.text
    identity, _ = _provision_proxy_key(client, auth_headers, agent["id"], rendered.json())
    proof_signer = ConnectorProofSigner(settings)
    issuer, audience = proof_signer.issuer, registration["audience"]
    verifier = Verifier(
        issuer,
        audience,
        PinnedKeys(
            client.get("/.well-known/curie/workload/jwks.json").content,
            client.get("/.well-known/curie/approval/jwks.json").content,
        ),
    )

    async def run() -> None:
        received = []

        async def forward_api(req: web.Request) -> web.Response:
            payload = await req.json()
            auth = proof.PROXY_AUTH_HEADER if req.path == _EXCHANGE else "X-Curie-Worker-Token"
            result = await asyncio.to_thread(
                client.post,
                "https://testserver" + req.path,
                json=payload,
                headers={auth: req.headers[auth]},
            )
            return web.Response(body=result.content, status=result.status_code)

        async def receive(req: web.Request) -> web.Response:
            body = await req.read()
            scope = "attachment_upload" if body == _INBOUND else "upload"
            verified = verifier.verify_workload(
                list(req.headers.items()), scope, upload_sha256([body])
            )
            received.append((body, verified.scope))
            return web.Response()

        ca, _, cert, key = _make_tls_bundle(tmp_path)
        tls = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        tls.load_cert_chain(cert, key)
        api = web.Application()
        api.router.add_post(_EXCHANGE, forward_api)
        api.router.add_post("/v1/internal/thread-attachments/query", forward_api)
        api.router.add_post("/v1/internal/thread-attachments/append", forward_api)
        receiver = web.Application()
        receiver.router.add_post(_UPLOAD, receive)
        async with _https_server(api, tls) as port, TestServer(receiver) as upstream:
            identity_file = tmp_path / "proxy.json"
            identity_file.write_text(json.dumps(identity))
            config = proof.load_proof_config(
                issuer=issuer,
                audience=audience,
                exchange_url=f"https://localhost:{port}{_EXCHANGE}",
                ca_file=str(ca),
                identity_file=str(identity_file),
            )
            proxy = server.ProxyConfig(
                listen_port=1,
                upstream_port=upstream.port,
                admits=frozenset({"acme-dev"}),
                public_keys=(caller.public_key(_CALLER_PUBLIC),),
                connector="billing",
                routes=(server.RouteConfig(_UPLOAD, frozenset({"POST"}), 1024),),
                upload_only=True,
                proof=config,
            )
            async with TestServer(server.make_app(proxy)) as listener:
                async with httpx.AsyncClient(
                    verify=ssl.create_default_context(cafile=str(ca)),
                    base_url=f"https://localhost:{port}",
                ) as ledger_http:
                    await run_turn(str(listener.make_url(_UPLOAD)), ledger_http)
        assert received == [(_INBOUND, "attachment_upload"), (_OUTPUT, "upload")]

    async def run_turn(url: str, ledger_http: httpx.AsyncClient) -> None:
        config = WorkerConfig(
            key_prefix=prefix,
            max_attempts=1,
            s3_endpoint_url=settings.s3_endpoint_url,
            s3_access_key="rustfs",
            s3_secret_key="rustfssecret",
            bundle_bucket=prefix.replace(":", "-"),
        )
        objects = BundleStore(config)
        objects._client.create_bucket(Bucket=objects._bucket)
        objects._client.put_object(
            Bucket=objects._bucket,
            Key=_BUNDLE_REF,
            Body=_bundle(
                {
                    "boot.py": _BOOT,
                    "upload.py": _UPLOAD_FIXTURE,
                    "connectors.yaml": b"connectors:\n  billing:\n    image: acme/billing:1.0\n",
                }
            ),
        )
        slot = "attachment-upload"
        shell_tls = make_shell_tls(tmp_path / "shell-tls")
        shell = SupervisorProcess(
            slot=slot,
            tls=shell_tls,
            root=tmp_path / "shell",
            runner_command=f"sh -c 'exec {sys.executable} \"$CURIE_PLUGIN_DIR/boot.py\"'",
        )
        ssl_context = shell_ssl_context(str(shell_tls.ca))
        kv = redis.Redis.from_url(settings.valkey_dsn())
        av = aredis.Redis.from_url(settings.valkey_dsn())
        try:
            await asyncio.to_thread(shell.start)
            pool = StaticPoolSandboxClient(
                slots=[StaticShellSlot(slot, "localhost", shell.port, "test-pool")],
                redis_client=kv,
                control_token=CONTROL_TOKEN,
                ssl_context=ssl_context,
                bundle_store=objects,
                key_prefix=prefix,
                allow_unisolated_shells=True,
                connector_upload_signing_key=_CALLER_SEED,
            )
            substrate = SandboxSubstrate(
                pool,
                AffinityStore(kv, pressure_client=av, key_prefix=prefix + ":sandbox"),
                SubstrateConfig(
                    namespace="test",
                    warm_pool="test-pool",
                    key_prefix=prefix,
                    claim_timeout_seconds=15,
                ),
            )
            lane = AttachmentCoordinator(
                files=FakeSlackFiles({"FEXAMPLE1": [_INBOUND]}),
                objects=WorkspaceObjectStore(client=objects._client, bucket=objects._bucket),
                limits=AttachmentLimits(max_file_bytes=1024),
            )
            markers = Markers(av, config)
            locks = ThreadLock(av, ttl_ms=30_000, acquire_timeout_s=5, poll_interval_s=0.01)
            async with RunnerClient(ssl_context=ssl_context) as runner:
                kernel = Kernel(
                    substrate=substrate,
                    runner=runner,
                    sink=_Replies(),
                    lock=locks,
                    pressure_lock=locks,
                    markers=markers,
                    config=config,
                    binding=_Binding(agent, registration["tenant_id"], url),
                    attachments=lane,
                    attachment_ledger=ThreadAttachmentLedgerClient(
                        api_base_url=str(ledger_http.base_url),
                        worker_token=settings.internal_worker_token,
                        client=ledger_http,
                    ),
                )
                event = qevent(
                    "Read the attached fixture",
                    thread="1700000000.000099",
                    channel="C0EXAMPLE1",
                    attachments=[Attachment(id="FEXAMPLE1", name="inbound.txt")],
                )
                stream, group = f"{prefix}:runs", "upload-test"
                await av.xgroup_create(stream, group, mkstream=True)
                entry = await av.xadd(stream, {"event": event.model_dump_json()})
                await av.xreadgroup(group, "worker", {stream: ">"})
                lease = await DeliveryLeaseStore(av, config).acquire(
                    stream,
                    group,
                    entry.decode(),
                    consumer="worker",
                )
                await kernel.process_event(event, lease=lease)
                status_files = list(shell.state_root.glob("claims/*/home/upload-status.json"))
                assert len(status_files) == 1, shell.log_path.read_text()[-3000:]
                assert await markers.is_terminal(event.event_id)
                [status_file] = status_files
                assert json.loads(status_file.read_text()) == [200, 403, 403, 200]
        finally:
            await asyncio.to_thread(shell.stop)
            await av.aclose()
            keys = list(kv.scan_iter(match=f"{prefix}:*"))
            if keys:
                kv.delete(*keys)
            kv.close()
            for obj in objects._client.list_objects_v2(Bucket=objects._bucket).get("Contents", []):
                objects._client.delete_object(Bucket=objects._bucket, Key=obj["Key"])
            objects._client.delete_bucket(Bucket=objects._bucket)

    try:
        asyncio.run(run())
    finally:
        get_settings.cache_clear()
