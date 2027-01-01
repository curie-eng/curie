#!/usr/bin/env python3
"""Offline checks for the worker sandbox e2e target and teardown helpers."""

from __future__ import annotations

import contextlib
import importlib.util
import io
import json
import os
import subprocess
import sys
import tempfile
import threading
import types
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "apps/worker/tests/sandbox"))

import resilience_harness as harness  # noqa: E402


def _kubeconfig(path: Path, context: str) -> Path:
    path.write_text(
        json.dumps(
            {
                "apiVersion": "v1",
                "kind": "Config",
                "current-context": context,
                "contexts": [
                    {
                        "name": context,
                        "context": {"cluster": "self-test", "user": "self-test"},
                    }
                ],
                "clusters": [
                    {
                        "name": "self-test",
                        "cluster": {"server": "https://127.0.0.1:6443"},
                    }
                ],
                "users": [{"name": "self-test", "user": {"token": "fixture"}}],
            }
        )
    )
    path.chmod(0o600)
    return path


def _check_target() -> None:
    require = getattr(harness, "require_explicit_target", None)
    assert callable(require), "require_explicit_target is missing"
    with tempfile.TemporaryDirectory() as directory:
        tmp = Path(directory)
        config = _kubeconfig(tmp / "config", "kind-ci-fixture")
        for key, value in {
            "CURIE_SANDBOX_E2E_CONTEXT": "kind-ci-fixture",
            "CURIE_SANDBOX_E2E_NAMESPACE": "test-owned-run",
            "CURIE_SANDBOX_E2E_POOL": "test-owned-run-runner-pool",
            "CURIE_SANDBOX_E2E_HISTORY_BASE": "http://history.test/agents/e2e/state/transcript",
            "KUBECONFIG": str(config),
        }.items():
            os.environ[key] = value
        target = require()
        assert target.context == "kind-ci-fixture"
        assert target.run_id
        assert target.history_base == "http://history.test/agents/e2e/state/transcript"
        assert harness.kubectl_command(target, "get", "pods") == [
            "kubectl",
            "--context",
            "kind-ci-fixture",
            "--kubeconfig",
            str(config.resolve()),
            "-n",
            "test-owned-run",
            "get",
            "pods",
        ]
        assert harness.port_forward_command(target, "sbx-1", 1808, 8080) == [
            "kubectl",
            "--context",
            "kind-ci-fixture",
            "--kubeconfig",
            str(config.resolve()),
            "-n",
            "test-owned-run",
            "port-forward",
            "pod/sbx-1",
            "8080:1808",
        ]
        calls: dict[str, object] = {}
        client = types.SimpleNamespace(
            Configuration=type("Configuration", (), {"retries": 3})
        )
        kube_config = types.SimpleNamespace(
            load_kube_config=lambda **kwargs: calls.update(kwargs)
        )
        sys.modules["kubernetes"] = types.SimpleNamespace(client=client, config=kube_config)
        sys.modules["kubernetes.client"] = client
        sys.modules["kubernetes.config"] = kube_config
        configuration = harness.explicit_client_configuration(target)
        assert configuration.retries == 0
        assert calls["context"] == "kind-ci-fixture"
        assert calls["config_file"] == str(config.resolve())
        assert calls["client_configuration"] is configuration
        for malformed in (
            "http://",
            "http://:8080/transcript",
            "http://history.test/run?",
            "http://history.test/run#",
            "http://history.test:bad/run",
        ):
            os.environ["CURIE_SANDBOX_E2E_HISTORY_BASE"] = malformed
            try:
                require()
            except AssertionError:
                pass
            else:
                raise AssertionError(f"malformed history prefix was accepted: {malformed}")


def _check_cleanup_and_waits() -> None:
    cleanup = getattr(harness, "cleanup_sandbox_resources", None)
    assert callable(cleanup), "cleanup_sandbox_resources is missing"
    wait_absent = getattr(harness, "wait_resource_absent", None)
    assert callable(wait_absent), "wait_resource_absent is missing"
    normalized = {"sandboxclaims": "sandboxclaim", "sandboxes": "sandbox", "pods": "pod"}
    resources = {
        ("sandboxclaim", "claim-1"): {
            "metadata": {"name": "claim-1"},
            "status": {"sandbox": {"name": "sandbox-1"}},
        },
        ("sandboxclaim", "claim-2"): {
            "metadata": {"name": "claim-2"},
            "status": {"sandbox": {"name": "sandbox-2"}},
        },
        ("sandbox", "sandbox-1"): {"metadata": {"name": "sandbox-1"}},
        ("pod", "sandbox-1"): {"metadata": {"name": "sandbox-1"}},
        ("sandbox", "sandbox-2"): {"metadata": {"name": "sandbox-2"}},
        ("pod", "sandbox-2"): {"metadata": {"name": "sandbox-2"}},
    }

    def run_kubectl(*args: str) -> str:
        if args[:2] == ("get", "sandboxclaims") and "-l" in args:
            return json.dumps(
                {
                    "items": [
                        value
                        for (kind, _), value in resources.items()
                        if kind == "sandboxclaim"
                    ]
                }
            )
        if args[0] == "get":
            kind, name = normalized.get(args[1], args[1]), args[2]
            return f"{kind}/{name}\n" if (kind, name) in resources else ""
        if args[0] == "delete":
            kind = normalized.get(args[1], args[1])
            for name in args[2:]:
                if name.startswith("--"):
                    break
                resources.pop((kind, name), None)
            return ""
        if args[0] == "wait":
            kind, name = args[2].split("/", 1)
            resources.pop((normalized.get(kind, kind), name), None)
            return ""
        raise AssertionError(f"unexpected kubectl call: {args}")

    released: list[str] = []

    class _Handle:
        claim_name = "claim-1"
        sandbox_name = "sandbox-1"

    cleanup(
        "e2e-thread",
        [_Handle()],
        lambda handle: released.append(handle.claim_name),
        run_kubectl,
        timeout=1.0,
    )
    assert released == ["claim-1"]
    assert resources == {}

    def forbidden(*args: str) -> str:
        raise subprocess.CalledProcessError(1, args, stderr="forbidden")

    try:
        wait_absent(forbidden, "pod", "sbx-1", timeout=0.01)
    except subprocess.CalledProcessError:
        pass
    else:
        raise AssertionError("authorization error was treated as deletion")

    def unverifiable(*args: str) -> str:
        if args[0] == "get" and args[1] == "sandboxclaims":
            raise subprocess.CalledProcessError(1, args, stderr="forbidden")
        if args[0] == "delete":
            return ""
        if args[0] == "get":
            return ""
        raise AssertionError(f"unexpected kubectl call: {args}")

    try:
        cleanup("e2e-thread", [], lambda handle: None, unverifiable, timeout=1.0)
    except AssertionError as exc:
        assert "unverified" in str(exc), exc
    else:
        raise AssertionError("unverified cleanup absence was accepted")

    transient_resources = {
        ("sandboxclaim", "claim-1"): {"metadata": {"name": "claim-1"}},
        ("pod", "sandbox-1"): {"metadata": {"name": "sandbox-1"}},
    }
    list_calls = 0
    normalized_map = {"sandboxclaims": "sandboxclaim", "sandboxes": "sandbox", "pods": "pod"}

    def transient_then_ok(*args: str) -> str:
        nonlocal list_calls
        if args[0] == "get" and args[1] == "sandboxclaims" and "-l" in args:
            list_calls += 1
            if list_calls == 1:
                raise subprocess.CalledProcessError(1, args, stderr="transient")
            return json.dumps({"items": []})
        if args[0] == "get":
            kind, name = normalized_map.get(args[1], args[1]), args[2]
            return f"{kind}/{name}\n" if (kind, name) in transient_resources else ""
        if args[0] == "delete":
            kind = normalized_map.get(args[1], args[1])
            for name in args[2:]:
                if name.startswith("--"):
                    break
                transient_resources.pop((kind, name), None)
            return ""
        if args[0] == "wait":
            kind, name = args[2].split("/", 1)
            transient_resources.pop((normalized_map.get(kind, kind), name), None)
            return ""
        raise AssertionError(f"unexpected kubectl call: {args}")

    class _TransientHandle:
        claim_name = "claim-1"
        sandbox_name = "sandbox-1"

    cleanup(
        "e2e-thread",
        [_TransientHandle()],
        lambda handle: None,
        transient_then_ok,
        timeout=1.0,
    )
    assert transient_resources == {}, transient_resources


def _install_import_stubs() -> None:
    def fixture(*args: object, **kwargs: object) -> object:
        if args and callable(args[0]) and not kwargs:
            return args[0]

        def decorate(function: object) -> object:
            return function

        return decorate

    class _Mark:
        def skipif(self, *args: object, **kwargs: object) -> str:
            return "skip"

    pytest_module = types.ModuleType("pytest")
    pytest_module.fixture = fixture  # type: ignore[attr-defined]
    pytest_module.mark = _Mark()  # type: ignore[attr-defined]
    sys.modules["pytest"] = pytest_module

    redis_module = types.ModuleType("redis")
    redis_module.Redis = object  # type: ignore[attr-defined]
    redis_asyncio = types.ModuleType("redis.asyncio")
    redis_asyncio.Redis = object  # type: ignore[attr-defined]
    redis_retry = types.ModuleType("redis.asyncio.retry")
    redis_retry.Retry = object  # type: ignore[attr-defined]
    redis_backoff = types.ModuleType("redis.backoff")
    redis_backoff.NoBackoff = object  # type: ignore[attr-defined]
    redis_maint = types.ModuleType("redis.maint_notifications")
    redis_maint.MaintNotificationsConfig = object  # type: ignore[attr-defined]
    redis_module.asyncio = redis_asyncio  # type: ignore[attr-defined]
    redis_asyncio.retry = redis_retry  # type: ignore[attr-defined]
    for name, module in (
        ("redis", redis_module),
        ("redis.asyncio", redis_asyncio),
        ("redis.asyncio.retry", redis_retry),
        ("redis.backoff", redis_backoff),
        ("redis.maint_notifications", redis_maint),
    ):
        sys.modules[name] = module

    worker_module = types.ModuleType("curie_worker")
    sandbox_module = types.ModuleType("curie_worker.sandbox")
    sandbox_module.HISTORY_ENV = "CURIE_HISTORY_REF"  # type: ignore[attr-defined]
    for name in (
        "AffinityStore",
        "KubernetesSandboxClient",
        "SandboxHandle",
        "SandboxSubstrate",
        "SubstrateConfig",
    ):
        setattr(sandbox_module, name, object)
    worker_module.sandbox = sandbox_module  # type: ignore[attr-defined]
    sys.modules["curie_worker"] = worker_module
    sys.modules["curie_worker.sandbox"] = sandbox_module


def _load_migrated_module() -> types.ModuleType:
    _install_import_stubs()
    path = ROOT / "apps/worker/tests/sandbox/test_e2e_cluster.py"
    spec = importlib.util.spec_from_file_location("test_e2e_cluster_offline", path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _check_pool_watch_transition(module: types.ModuleType) -> None:
    target = harness.SandboxE2ETarget(
        context="scratch-cluster",
        namespace="test-owned-run",
        pool="test-owned-run-runner-pool",
        kubeconfig="/tmp/isolated-kubeconfig",
        history_base="http://history.test/agents/e2e/state/transcript",
        run_id="run-pool",
    )
    module._kubectl = lambda target, *args, timeout=60.0: json.dumps(
        {"status": {"readyReplicas": 0}}
    )
    payload = (
        json.dumps({"status": {"readyReplicas": 0}}, indent=2)
        + "\n"
        + json.dumps({"status": {"readyReplicas": 2}}, indent=2)
        + "\n"
    ).encode("utf-8")
    assert len(payload) < 4096, "watch fixture must fit in one atomic pipe write"
    read_fd, write_fd = os.pipe()
    written = threading.Event()
    release_writer = threading.Event()

    def write_updates() -> None:
        try:
            os.write(write_fd, payload)
            written.set()
            release_writer.wait(30)
        finally:
            os.close(write_fd)

    writer = threading.Thread(target=write_updates, daemon=True)
    writer.start()
    opened: list[io.TextIOBase] = []
    try:
        assert written.wait(timeout=5), "watch writer did not send the ready update"

        class _Process:
            def __init__(self) -> None:
                self.stdout = os.fdopen(read_fd, "r", encoding="utf-8")
                self.stderr = io.StringIO("")
                opened.append(self.stdout)

            def terminate(self) -> None:
                if not self.stdout.closed:
                    self.stdout.close()

            def wait(self, timeout: float | None = None) -> int:
                del timeout
                return 0

            def kill(self) -> None:
                if not self.stdout.closed:
                    self.stdout.close()

        original_subprocess = module.subprocess
        module.subprocess = types.SimpleNamespace(
            Popen=lambda *args, **kwargs: _Process(),
            PIPE=original_subprocess.PIPE,
            TimeoutExpired=original_subprocess.TimeoutExpired,
        )
        try:
            module._await_pool_ready(target, timeout=5)
        finally:
            module.subprocess = original_subprocess
    finally:
        release_writer.set()
        writer.join(timeout=5)
        if opened:
            for stream in opened:
                if not stream.closed:
                    stream.close()
        else:
            os.close(read_fd)


def _check_private_kubeconfig_refusals() -> None:
    require = getattr(harness, "require_explicit_target", None)
    assert callable(require), "require_explicit_target is missing"
    with tempfile.TemporaryDirectory() as directory:
        tmp = Path(directory)
        os.environ.update(
            {
                "CURIE_SANDBOX_E2E_CONTEXT": "kind-ci-fixture",
                "CURIE_SANDBOX_E2E_NAMESPACE": "test-owned-run",
                "CURIE_SANDBOX_E2E_POOL": "test-owned-run-runner-pool",
                "CURIE_SANDBOX_E2E_HISTORY_BASE": (
                    "http://history.test/agents/e2e/state/transcript"
                ),
            }
        )
        default_config = tmp / ".kube" / "config"
        default_config.parent.mkdir()
        _kubeconfig(default_config, "kind-ci-fixture")
        previous_home = os.environ.get("HOME")
        os.environ["HOME"] = str(tmp)
        os.environ["KUBECONFIG"] = str(default_config)
        try:
            require()
        except AssertionError as exc:
            assert "default kubeconfig" in str(exc), exc
        else:
            raise AssertionError("default kubeconfig path was accepted")
        finally:
            if previous_home is None:
                os.environ.pop("HOME", None)
            else:
                os.environ["HOME"] = previous_home
        for mode in (0o640, 0o604):
            config = _kubeconfig(tmp / f"config-{mode:o}", "kind-ci-fixture")
            config.chmod(mode)
            os.environ["KUBECONFIG"] = str(config)
            try:
                require()
            except AssertionError as exc:
                assert "group/world" in str(exc), exc
            else:
                raise AssertionError(f"kubeconfig mode {mode:o} was accepted")


def _check_migrated_lifecycle_finally() -> None:
    module = _load_migrated_module()
    normalized = {"sandboxclaims": "sandboxclaim", "sandboxes": "sandbox", "pods": "pod"}
    resources: dict[tuple[str, str], dict[str, object]] = {
        ("sandboxclaim", "claim-1"): {
            "metadata": {"name": "claim-1"},
            "status": {"sandbox": {"name": "sandbox-1"}},
        },
        ("sandbox", "sandbox-1"): {"metadata": {"name": "sandbox-1"}},
        ("pod", "sandbox-1"): {"metadata": {"name": "sandbox-1"}},
    }
    wait_calls: list[tuple[str, ...]] = []
    delete_calls: list[tuple[str, ...]] = []

    class _Handle:
        claim_name = "claim-1"
        sandbox_name = "sandbox-1"
        service_fqdn = "sandbox-1.test-owned-run.svc.cluster.local"
        port = 1808
        token = "tok"

    handle = _Handle()

    def fake_kubectl(target: object, *args: str, timeout: float = 60.0) -> str:
        del target, timeout
        if args[0] == "get" and args[1] == "sandboxclaims" and "-l" in args:
            return json.dumps(
                {
                    "items": [
                        value
                        for (kind, _), value in resources.items()
                        if kind == "sandboxclaim"
                    ]
                }
            )
        if args[0] == "get":
            kind, name = normalized.get(args[1], args[1]), args[2]
            return f"{kind}/{name}\n" if (kind, name) in resources else ""
        if args[0] == "delete":
            delete_calls.append(args)
            return ""
        if args[0] == "wait":
            kind, name = args[2].split("/", 1)
            resources.pop((normalized.get(kind, kind), name), None)
            wait_calls.append(args)
            return ""
        raise AssertionError(f"unexpected kubectl call: {args}")

    def fake_pod(target: object, name: str) -> dict[str, object]:
        del target
        if ("pod", name) not in resources:
            raise subprocess.CalledProcessError(1, ["kubectl", "get", "pod", name])
        return {"metadata": {"name": name, "uid": "uid-1"}}

    @contextlib.contextmanager
    def fake_port_forward(target: object, pod: str, remote_port: int):
        del target, pod, remote_port
        yield "http://127.0.0.1:1"

    class _FakeSubstrate:
        def __init__(self) -> None:
            self.released: list[str] = []
            self.suspended = False

        def claim(self, thread: str) -> _Handle:
            del thread
            return handle

        def suspend(self, thread: str, *, history_ref: str | None) -> None:
            del thread, history_ref
            self.suspended = True
            resources.pop(("pod", "sandbox-1"), None)

        def resume(self, thread: str) -> _Handle:
            del thread
            raise RuntimeError("controlled failure after suspend")

        def release_claim(self, thread: str, owned: _Handle) -> bool:
            del thread
            self.released.append(owned.claim_name)
            return True

    module._await_pool_ready = lambda target: None
    module._kubectl = fake_kubectl
    module._pod_of_sandbox = fake_pod
    module._port_forward = fake_port_forward
    module._get_json = lambda base, path: {"ok": True}
    module._post_event = lambda base, text, token: [{"type": "final"}]
    module._runner_bearer = lambda target, owned: "tok"
    target = harness.SandboxE2ETarget(
        context="scratch-cluster",
        namespace="test-owned-run",
        pool="test-owned-run-runner-pool",
        kubeconfig="/tmp/isolated-kubeconfig",
        history_base="http://history.test/agents/e2e/state/transcript",
        run_id="run123",
    )
    substrate = _FakeSubstrate()
    try:
        module.test_full_lifecycle_on_cluster(substrate, target)
    except RuntimeError as exc:
        assert "controlled failure after suspend" in str(exc)
    else:
        raise AssertionError("controlled lifecycle failure was not raised")
    assert substrate.suspended
    assert substrate.released == ["claim-1"], substrate.released
    assert resources == {}, resources
    assert wait_calls, "cleanup did not exercise kubectl wait"
    assert any(call[1] == "sandboxclaims" for call in delete_calls), delete_calls


def main() -> int:
    _check_target()
    _check_cleanup_and_waits()
    module = _load_migrated_module()
    _check_pool_watch_transition(module)
    print("pool watch transition 0->2 passed")
    _check_private_kubeconfig_refusals()
    print("private kubeconfig refusal checks passed")
    _check_migrated_lifecycle_finally()
    print("worker e2e target checks passed")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
