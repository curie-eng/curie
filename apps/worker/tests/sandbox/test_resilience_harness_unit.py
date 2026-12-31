"""Offline unit tests for the pure sandbox-resilience helpers.

These run with no cluster and no dev stack: they exercise the pure functions in
``resilience_harness.py`` (``thread_hash``, ``unique_marker``, ``final_frame``,
``collected_text``, ``detect_cross_talk``, ``pod_identity_gone``,
``runner_token_secret_ref``) plus the pod read, wait and bearer helpers with
``kubectl`` stubbed out. They are deliberately not
gated by ``CURIE_SANDBOX_E2E`` so the harness logic stays covered in default CI
collection.
"""

from __future__ import annotations

import base64
import hashlib
import json
import subprocess
import sys
from pathlib import Path
from typing import Any

import pytest

sys.path.insert(0, str(Path(__file__).parent))

import resilience_harness  # noqa: E402
from resilience_harness import (  # noqa: E402
    PodReadError,
    ResilienceConfig,
    collected_text,
    detect_cross_talk,
    final_frame,
    pod_identity_gone,
    read_pod,
    runner_bearer,
    runner_token_secret_ref,
    thread_hash,
    unique_marker,
    wait_pod_identity_gone,
)

OLD_UID = "11111111-1111-1111-1111-111111111111"
NEW_UID = "22222222-2222-2222-2222-222222222222"


def _pod(uid: str, name: str = "sbx-1") -> dict[str, object]:
    return {"metadata": {"name": name, "uid": uid}}


def _cfg() -> ResilienceConfig:
    return ResilienceConfig(
        namespace="test-ns",
        pool="test-pool",
        valkey_host="localhost",
        valkey_port=26379,
        valkey_password=None,
        concurrency=1,
        batch=1,
        runs=1,
        live_creds=False,
        history_base="http://history.test/t",
    )


def test_thread_hash_matches_sha256_prefix() -> None:
    key = "soak-thread-42"
    expected = hashlib.sha256(key.encode("utf-8")).hexdigest()[:10]
    assert thread_hash(key) == expected
    assert len(thread_hash(key)) == 10


def test_thread_hash_distinct_keys_distinct_hashes() -> None:
    assert thread_hash("soak-thread-1") != thread_hash("soak-thread-2")


def test_unique_marker_is_deterministic_per_seed() -> None:
    assert unique_marker("phase-a", 3) == unique_marker("phase-a", 3)


def test_unique_marker_is_unique_across_seeds() -> None:
    markers = {unique_marker("phase-a", seed) for seed in range(50)}
    assert len(markers) == 50


def test_unique_marker_format() -> None:
    marker = unique_marker("phase-a", 7)
    assert marker.startswith("soakmark-phase-a-7-")
    assert " " not in marker


def test_final_frame_picks_last_final() -> None:
    frames: list[dict[str, object]] = [
        {"type": "text_delta", "text": "thinking"},
        {"type": "final", "text": "first final"},
        {"type": "text_delta", "text": "more"},
        {"type": "final", "text": "second final"},
    ]
    result = final_frame(frames)
    assert result is not None
    assert result["text"] == "second final"


def test_final_frame_none_when_absent() -> None:
    frames: list[dict[str, object]] = [{"type": "text_delta", "text": "no final here"}]
    assert final_frame(frames) is None


def test_collected_text_concatenates_text_fields() -> None:
    frames: list[dict[str, object]] = [
        {"type": "text_delta", "text": "hello"},
        {"type": "tool_note", "text": "searching", "tool": "search"},
        {"type": "final", "text": "world", "status": "done"},
    ]
    assert collected_text(frames) == "hello searching world"


def test_collected_text_ignores_non_text_frames() -> None:
    frames: list[dict[str, object]] = [
        {"type": "final", "text": "only this", "status": "done"},
        {"type": "side_effect_flag"},
        {"type": "text_delta", "text": ""},
    ]
    assert collected_text(frames) == "only this"


def test_detect_cross_talk_true_when_foreign_marker_present() -> None:
    own = "soakmark-a-0-aaaa"
    others = [own, "soakmark-b-1-bbbb"]
    text = f"reply carrying {own} and leaked soakmark-b-1-bbbb"
    assert detect_cross_talk(own, others, text) is True


def test_detect_cross_talk_false_when_only_own_marker_present() -> None:
    own = "soakmark-a-0-aaaa"
    others = [own, "soakmark-b-1-bbbb"]
    text = f"clean reply carrying only {own}"
    assert detect_cross_talk(own, others, text) is False


def test_detect_cross_talk_false_when_no_markers_present() -> None:
    own = "soakmark-a-0-aaaa"
    others = [own, "soakmark-b-1-bbbb"]
    assert detect_cross_talk(own, others, "no markers at all") is False


# -- pod identity: the #2743 regression surface ------------------------------


def test_pod_identity_gone_when_name_resolves_to_nothing() -> None:
    assert pod_identity_gone(None, OLD_UID) is True


def test_pod_identity_gone_on_same_name_replacement() -> None:
    """The controller recreating the pod under the same name is a disappearance."""

    assert pod_identity_gone(_pod(NEW_UID), OLD_UID) is True


def test_pod_identity_not_gone_while_original_uid_present() -> None:
    assert pod_identity_gone(_pod(OLD_UID), OLD_UID) is False


def test_read_pod_returns_none_only_on_an_api_not_found(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """``--ignore-not-found`` prints nothing and exits 0 when the pod is gone."""

    seen: list[tuple[str, ...]] = []

    def fake_kubectl(cfg: object, *args: str) -> str:
        seen.append(args)
        return ""

    monkeypatch.setattr(resilience_harness, "kubectl", fake_kubectl)
    assert read_pod(_cfg(), "sbx-1") is None
    assert "--ignore-not-found" in seen[0]


@pytest.mark.parametrize(
    "stderr",
    [
        'Error from server (Forbidden): pods "sbx-1" is forbidden',
        "Unable to connect to the server: dial tcp 10.0.0.1:6443: i/o timeout",
        "error: You must be logged in to the server (Unauthorized)",
        # #2743 review: an auth failure whose text contains "not found" must not
        # be read as a deletion.
        "getting credentials: exec: executable kubelogin not found",
    ],
)
def test_read_pod_raises_on_authorization_and_transport_errors(
    monkeypatch: pytest.MonkeyPatch, stderr: str
) -> None:
    """A read that did not answer the question must never count as a deletion."""

    def fake_kubectl(cfg: object, *args: str) -> str:
        raise subprocess.CalledProcessError(1, args, stderr=stderr)

    monkeypatch.setattr(resilience_harness, "kubectl", fake_kubectl)
    with pytest.raises(PodReadError):
        read_pod(_cfg(), "sbx-1")


def test_read_pod_raises_on_subprocess_timeout(monkeypatch: pytest.MonkeyPatch) -> None:
    def fake_kubectl(cfg: object, *args: str) -> str:
        raise subprocess.TimeoutExpired(args, 60)

    monkeypatch.setattr(resilience_harness, "kubectl", fake_kubectl)
    with pytest.raises(PodReadError):
        read_pod(_cfg(), "sbx-1")


@pytest.mark.parametrize(
    "body",
    [
        "not json at all",
        "[]",
        '{"items": []}',
        '{"metadata": {"name": "sbx-1"}}',
        # #2743 review: an empty uid is not an identity, and comparing it would
        # read as a replacement.
        '{"metadata": {"name": "sbx-1", "uid": ""}}',
        '{"metadata": {"name": "sbx-1", "uid": null}}',
    ],
)
def test_read_pod_raises_on_malformed_response(
    monkeypatch: pytest.MonkeyPatch, body: str
) -> None:
    monkeypatch.setattr(resilience_harness, "kubectl", lambda cfg, *args: body)
    with pytest.raises(PodReadError):
        read_pod(_cfg(), "sbx-1")


def test_read_pod_parses_a_pod_body(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(
        resilience_harness, "kubectl", lambda cfg, *args: json.dumps(_pod(OLD_UID))
    )
    assert read_pod(_cfg(), "sbx-1") == _pod(OLD_UID)


@pytest.mark.parametrize(
    "body",
    [
        "getting credentials: exec: executable kubelogin not found",
        '{"metadata": {"name": "sbx-1", "uid": ""}}',
    ],
)
def test_wait_refuses_to_certify_deletion_from_a_broken_read(
    monkeypatch: pytest.MonkeyPatch, body: str
) -> None:
    """End to end through the waiter: neither shape may be read as disappearance."""

    def fake_kubectl(cfg: object, *args: str) -> str:
        if body.startswith("{"):
            return body
        raise subprocess.CalledProcessError(1, args, stderr=body)

    monkeypatch.setattr(resilience_harness, "kubectl", fake_kubectl)
    with pytest.raises(PodReadError):
        wait_pod_identity_gone(
            _cfg(),
            "sbx-1",
            OLD_UID,
            timeout=30.0,
            sleep=lambda _s: None,
            clock=lambda: 0.0,
        )


def test_wait_returns_replacement_on_same_name_recreation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The v0.9.0 failure: same name, new UID, and the old wait hung until timeout."""

    reads = [_pod(OLD_UID), _pod(OLD_UID), _pod(NEW_UID)]
    monkeypatch.setattr(
        resilience_harness, "read_pod", lambda cfg, name: reads.pop(0)
    )
    ticks = iter([0.0, 1.0, 2.0, 3.0, 4.0, 5.0])
    result = wait_pod_identity_gone(
        _cfg(),
        "sbx-1",
        OLD_UID,
        timeout=30.0,
        sleep=lambda _s: None,
        clock=lambda: next(ticks),
    )
    assert result is not None
    assert result["metadata"]["uid"] == NEW_UID  # type: ignore[index]
    assert reads == []


def test_wait_returns_none_when_the_name_goes_away(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    reads: list[object] = [_pod(OLD_UID), None]
    monkeypatch.setattr(
        resilience_harness, "read_pod", lambda cfg, name: reads.pop(0)
    )
    ticks = iter([0.0, 1.0, 2.0, 3.0])
    assert (
        wait_pod_identity_gone(
            _cfg(),
            "sbx-1",
            OLD_UID,
            timeout=30.0,
            sleep=lambda _s: None,
            clock=lambda: next(ticks),
        )
        is None
    )


def test_wait_times_out_while_the_original_uid_is_still_present(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An undeleted pod must still fail; the UID awareness does not soften the gate."""

    monkeypatch.setattr(
        resilience_harness, "read_pod", lambda cfg, name: _pod(OLD_UID)
    )
    ticks = iter([0.0, 1.0, 5.0, 40.0])
    with pytest.raises(AssertionError, match="still carries uid"):
        wait_pod_identity_gone(
            _cfg(),
            "sbx-1",
            OLD_UID,
            timeout=30.0,
            sleep=lambda _s: None,
            clock=lambda: next(ticks),
        )


def test_wait_propagates_a_failed_read(monkeypatch: pytest.MonkeyPatch) -> None:
    def boom(cfg: object, name: str) -> object:
        raise PodReadError("forbidden")

    monkeypatch.setattr(resilience_harness, "read_pod", boom)
    with pytest.raises(PodReadError):
        wait_pod_identity_gone(
            _cfg(),
            "sbx-1",
            OLD_UID,
            timeout=30.0,
            sleep=lambda _s: None,
            clock=lambda: 0.0,
        )


# -- readiness: the recovery turn's precondition ------------------------------


def _ready_pod(uid: str, status: str = "True") -> dict[str, object]:
    return {
        "metadata": {"name": "sbx-1", "uid": uid},
        "status": {"conditions": [{"type": "Initialized", "status": "True"},
                                  {"type": "Ready", "status": status}]},
    }


def test_pod_ready_reads_the_ready_condition() -> None:
    assert resilience_harness.pod_ready(_ready_pod(NEW_UID)) is True
    assert resilience_harness.pod_ready(_ready_pod(NEW_UID, status="False")) is False


@pytest.mark.parametrize("pod", [None, {"metadata": {}}, {"status": {}},
                                 {"status": {"conditions": []}}])
def test_pod_ready_false_without_a_ready_condition(pod: object) -> None:
    assert resilience_harness.pod_ready(pod) is False  # type: ignore[arg-type]


def test_wait_pod_ready_returns_the_ready_pod(monkeypatch: pytest.MonkeyPatch) -> None:
    reads: list[object] = [_ready_pod(NEW_UID, "False"), _ready_pod(NEW_UID)]
    monkeypatch.setattr(resilience_harness, "read_pod", lambda cfg, name: reads.pop(0))
    ticks = iter([0.0, 1.0, 2.0, 3.0])
    pod = resilience_harness.wait_pod_ready(
        _cfg(), "sbx-1", timeout=30.0, sleep=lambda _s: None, clock=lambda: next(ticks)
    )
    assert pod["metadata"]["uid"] == NEW_UID  # type: ignore[index]


def test_wait_pod_ready_fails_when_readiness_never_arrives(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A never-ready pod must fail; readiness is asserted, not assumed."""

    monkeypatch.setattr(
        resilience_harness, "read_pod", lambda cfg, name: _ready_pod(NEW_UID, "False")
    )
    ticks = iter([0.0, 1.0, 5.0, 40.0])
    with pytest.raises(AssertionError, match="was not Ready"):
        resilience_harness.wait_pod_ready(
            _cfg(), "sbx-1", timeout=30.0, sleep=lambda _s: None, clock=lambda: next(ticks)
        )


def test_wait_pod_ready_propagates_a_failed_read(monkeypatch: pytest.MonkeyPatch) -> None:
    def boom(cfg: object, name: str) -> object:
        raise PodReadError("forbidden")

    monkeypatch.setattr(resilience_harness, "read_pod", boom)
    with pytest.raises(PodReadError):
        resilience_harness.wait_pod_ready(
            _cfg(), "sbx-1", timeout=30.0, sleep=lambda _s: None, clock=lambda: 0.0
        )


# -- ACI turn authentication --------------------------------------------------


def _captured_post_event(monkeypatch: pytest.MonkeyPatch, token: str) -> dict[str, str]:
    seen: dict[str, str] = {}

    class _Resp:
        def __enter__(self) -> _Resp:
            return self

        def __exit__(self, *_a: object) -> None:
            return None

        def read(self) -> bytes:
            return b'{"type": "final", "text": "ok"}'

    def fake_urlopen(request: object, timeout: float = 0) -> object:
        seen.update(request.headers)  # type: ignore[attr-defined]
        return _Resp()

    monkeypatch.setattr(resilience_harness.urllib.request, "urlopen", fake_urlopen)
    frames = resilience_harness.post_event("http://sbx", "hi", token=token)
    assert frames == [{"type": "final", "text": "ok"}]
    return seen


def test_post_event_sends_the_claim_bearer(monkeypatch: pytest.MonkeyPatch) -> None:
    """A resumed claim mints a runner token; an unauthenticated turn gets a 401."""

    headers = _captured_post_event(monkeypatch, "tok-abc")
    assert headers["Authorization"] == "Bearer tok-abc"


def test_post_event_sends_no_bearer_for_a_tokenless_claim(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    headers = _captured_post_event(monkeypatch, "")
    assert "Authorization" not in headers


# -- warm-pod runner bearer (#3821) -------------------------------------------

_TOKEN_REF = {
    "name": "CURIE_RUNNER_TOKEN",
    "valueFrom": {
        "secretKeyRef": {"name": "acme-curie-runner-token", "key": "runnerToken", "optional": False}
    },
}


def _runner_pod(
    *, runner_env: list[dict[str, object]], others: list[dict[str, object]] | None = None
) -> dict[str, object]:
    containers: list[dict[str, object]] = [{"name": "runner", "env": runner_env}]
    return {
        "metadata": {"name": "sbx-1", "uid": OLD_UID},
        "spec": {"initContainers": [], "containers": [*(others or []), *containers]},
    }


def test_runner_token_secret_ref_reads_the_chart_secret_ref() -> None:
    pod = _runner_pod(runner_env=[{"name": "CURIE_RUNNER_PORT", "value": "8080"}, _TOKEN_REF])

    assert runner_token_secret_ref(pod) == ("acme-curie-runner-token", "runnerToken")


def test_runner_token_secret_ref_is_none_for_a_plain_value() -> None:
    # A bound claim's per-claim injection overrides the ref with a plain value.
    pod = _runner_pod(runner_env=[{"name": "CURIE_RUNNER_TOKEN", "value": "tok-claim"}])

    assert runner_token_secret_ref(pod) is None


def test_runner_token_secret_ref_is_none_when_absent() -> None:
    pod = _runner_pod(runner_env=[{"name": "CURIE_RUNNER_PORT", "value": "8080"}])

    assert runner_token_secret_ref(pod) is None
    assert runner_token_secret_ref({"metadata": {"name": "sbx-1"}}) is None


def test_runner_token_secret_ref_ignores_entries_outside_the_runner_container() -> None:
    # Only the runner's own env is the bearer it enforces.
    pod = _runner_pod(
        runner_env=[{"name": "CURIE_RUNNER_PORT", "value": "8080"}],
        others=[{"name": "sidecar", "env": [_TOKEN_REF]}],
    )
    spec = pod["spec"]
    assert isinstance(spec, dict)
    spec["initContainers"] = [{"name": "runner", "env": [_TOKEN_REF]}]

    assert runner_token_secret_ref(pod) is None


def test_runner_bearer_prefers_the_claim_token(monkeypatch: pytest.MonkeyPatch) -> None:
    def no_kubectl(cfg: object, *args: str) -> str:
        raise AssertionError(f"a claim token needs no Secret read, got kubectl {args}")

    monkeypatch.setattr(resilience_harness, "kubectl", no_kubectl)

    assert runner_bearer(_cfg(), "tok-claim", _runner_pod(runner_env=[_TOKEN_REF])) == "tok-claim"


def test_runner_bearer_reads_the_warm_pod_secret(monkeypatch: pytest.MonkeyPatch) -> None:
    calls: list[tuple[str, ...]] = []

    def fake_kubectl(cfg: object, *args: str) -> str:
        calls.append(args)
        return base64.b64encode(b"warm-token-example").decode()

    monkeypatch.setattr(resilience_harness, "kubectl", fake_kubectl)

    assert runner_bearer(_cfg(), "", _runner_pod(runner_env=[_TOKEN_REF])) == "warm-token-example"
    assert calls == [
        ("get", "secret", "acme-curie-runner-token", "-o", "jsonpath={.data.runnerToken}")
    ]


def test_runner_bearer_refuses_a_runner_with_no_token(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(resilience_harness, "kubectl", lambda cfg, *args: "")

    with pytest.raises(AssertionError, match="#3821"):
        runner_bearer(_cfg(), "", _runner_pod(runner_env=[]))


# -- explicit cluster target for the sandbox e2e ------------------------------


def _require_explicit_target() -> Any:
    function = getattr(resilience_harness, "require_explicit_target", None)
    assert callable(function), "resilience_harness.require_explicit_target is missing"
    return function()


def _single_context_kubeconfig(path: Path, context: str = "scratch-cluster") -> Path:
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


def test_require_explicit_target_requires_context_and_private_kubeconfig(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delenv("CURIE_SANDBOX_E2E_CONTEXT", raising=False)
    monkeypatch.setenv("CURIE_SANDBOX_E2E_NAMESPACE", "test-owned-run")
    monkeypatch.setenv("CURIE_SANDBOX_E2E_POOL", "test-owned-run-runner-pool")
    monkeypatch.setenv("CURIE_SANDBOX_E2E_HISTORY_BASE", "http://history.test/run")
    monkeypatch.setenv("KUBECONFIG", str(_single_context_kubeconfig(tmp_path / "config")))
    with pytest.raises(AssertionError, match="CURIE_SANDBOX_E2E_CONTEXT"):
        _require_explicit_target()


def test_require_explicit_target_refuses_default_kubeconfig_path(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    default_dir = tmp_path / ".kube"
    default_dir.mkdir()
    config = _single_context_kubeconfig(default_dir / "config")
    monkeypatch.setenv("HOME", str(tmp_path))
    monkeypatch.setenv("CURIE_SANDBOX_E2E_CONTEXT", "scratch-cluster")
    monkeypatch.setenv("CURIE_SANDBOX_E2E_NAMESPACE", "test-owned-run")
    monkeypatch.setenv("CURIE_SANDBOX_E2E_POOL", "test-owned-run-runner-pool")
    monkeypatch.setenv("CURIE_SANDBOX_E2E_HISTORY_BASE", "http://history.test/run")
    monkeypatch.setenv("KUBECONFIG", str(config))
    with pytest.raises(AssertionError, match="default kubeconfig"):
        _require_explicit_target()


def test_require_explicit_target_refuses_group_or_world_readable_kubeconfig(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("CURIE_SANDBOX_E2E_CONTEXT", "scratch-cluster")
    monkeypatch.setenv("CURIE_SANDBOX_E2E_NAMESPACE", "test-owned-run")
    monkeypatch.setenv("CURIE_SANDBOX_E2E_POOL", "test-owned-run-runner-pool")
    monkeypatch.setenv("CURIE_SANDBOX_E2E_HISTORY_BASE", "http://history.test/run")
    for mode in (0o640, 0o604):
        config = _single_context_kubeconfig(tmp_path / f"config-{mode:o}")
        config.chmod(mode)
        monkeypatch.setenv("KUBECONFIG", str(config))
        with pytest.raises(AssertionError, match="group/world"):
            _require_explicit_target()


def test_require_explicit_target_refuses_a_context_the_policy_forbids(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    critical = "k" + "8"
    monkeypatch.setenv("CURIE_SANDBOX_E2E_NAMESPACE", "test-owned-run")
    monkeypatch.setenv("CURIE_SANDBOX_E2E_POOL", "test-owned-run-runner-pool")
    monkeypatch.setenv("CURIE_SANDBOX_E2E_HISTORY_BASE", "http://history.test/run")
    for context in (critical, critical + "scratch", f"kind-{critical}-prod-scratch"):
        config = _single_context_kubeconfig(tmp_path / context, context)
        monkeypatch.setenv("CURIE_SANDBOX_E2E_CONTEXT", context)
        monkeypatch.setenv("KUBECONFIG", str(config))
        with pytest.raises(AssertionError, match="must not touch"):
            _require_explicit_target()


def test_require_explicit_target_refuses_shared_namespace_and_pool(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    config = _single_context_kubeconfig(tmp_path / "config")
    monkeypatch.setenv("CURIE_SANDBOX_E2E_HISTORY_BASE", "http://history.test/run")
    for namespace, pool in (("curie", "curie-pool"), ("curie-g1", "curie-g1-runner-pool")):
        monkeypatch.setenv("CURIE_SANDBOX_E2E_CONTEXT", "scratch-cluster")
        monkeypatch.setenv("CURIE_SANDBOX_E2E_NAMESPACE", namespace)
        monkeypatch.setenv("CURIE_SANDBOX_E2E_POOL", pool)
        monkeypatch.setenv("KUBECONFIG", str(config))
        with pytest.raises(AssertionError, match="task-owned"):
            _require_explicit_target()


def test_require_explicit_target_rejects_multiple_contexts_and_mismatch(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    config = _single_context_kubeconfig(tmp_path / "config")
    monkeypatch.setenv("CURIE_SANDBOX_E2E_CONTEXT", "scratch-cluster")
    monkeypatch.setenv("CURIE_SANDBOX_E2E_NAMESPACE", "test-owned-run")
    monkeypatch.setenv("CURIE_SANDBOX_E2E_POOL", "test-owned-run-runner-pool")
    monkeypatch.setenv("CURIE_SANDBOX_E2E_HISTORY_BASE", "http://history.test/run")
    monkeypatch.setenv("KUBECONFIG", str(config))
    payload = json.loads(config.read_text())
    payload["contexts"].append({"name": "test-context", "context": {"cluster": "x", "user": "x"}})
    config.write_text(json.dumps(payload))
    with pytest.raises(AssertionError, match="one context"):
        _require_explicit_target()


def test_require_explicit_target_returns_run_scoped_target(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    config = _single_context_kubeconfig(tmp_path / "config")
    monkeypatch.setenv("CURIE_SANDBOX_E2E_CONTEXT", "scratch-cluster")
    monkeypatch.setenv("CURIE_SANDBOX_E2E_NAMESPACE", "test-owned-run")
    monkeypatch.setenv("CURIE_SANDBOX_E2E_POOL", "test-owned-run-runner-pool")
    monkeypatch.setenv("CURIE_SANDBOX_E2E_HISTORY_BASE", "http://history.test/run")
    monkeypatch.setenv("KUBECONFIG", str(config))
    first = _require_explicit_target()
    second = _require_explicit_target()
    for target in (first, second):
        assert target.context == "scratch-cluster"
        assert target.namespace == "test-owned-run"
        assert target.pool == "test-owned-run-runner-pool"
        assert target.kubeconfig == str(config.resolve())
        assert target.history_base == "http://history.test/run"
        assert target.run_id
    assert first.run_id != second.run_id


def test_explicit_kubectl_argv_carries_context_kubeconfig_and_namespace(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    config = _single_context_kubeconfig(tmp_path / "config")
    monkeypatch.setenv("CURIE_SANDBOX_E2E_CONTEXT", "scratch-cluster")
    monkeypatch.setenv("CURIE_SANDBOX_E2E_NAMESPACE", "test-owned-run")
    monkeypatch.setenv("CURIE_SANDBOX_E2E_POOL", "test-owned-run-runner-pool")
    monkeypatch.setenv("CURIE_SANDBOX_E2E_HISTORY_BASE", "http://history.test/run")
    monkeypatch.setenv("KUBECONFIG", str(config))
    target = _require_explicit_target()
    kubectl_command = getattr(resilience_harness, "kubectl_command", None)
    port_forward_command = getattr(resilience_harness, "port_forward_command", None)
    assert callable(kubectl_command)
    assert callable(port_forward_command)
    assert kubectl_command(target, "get", "pods") == [
        "kubectl",
        "--context",
        "scratch-cluster",
        "--kubeconfig",
        str(config.resolve()),
        "-n",
        "test-owned-run",
        "get",
        "pods",
    ]
    assert port_forward_command(target, "sbx-1", 1808, 8080) == [
        "kubectl",
        "--context",
        "scratch-cluster",
        "--kubeconfig",
        str(config.resolve()),
        "-n",
        "test-owned-run",
        "port-forward",
        "pod/sbx-1",
        "8080:1808",
    ]


def test_explicit_client_configuration_loads_the_selected_context(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    config = _single_context_kubeconfig(tmp_path / "config")
    monkeypatch.setenv("CURIE_SANDBOX_E2E_CONTEXT", "scratch-cluster")
    monkeypatch.setenv("CURIE_SANDBOX_E2E_NAMESPACE", "test-owned-run")
    monkeypatch.setenv("CURIE_SANDBOX_E2E_POOL", "test-owned-run-runner-pool")
    monkeypatch.setenv("CURIE_SANDBOX_E2E_HISTORY_BASE", "http://history.test/run")
    monkeypatch.setenv("KUBECONFIG", str(config))
    target = _require_explicit_target()

    class _Configuration:
        retries = 3

    calls: list[dict[str, object]] = []

    def load_kube_config(**kwargs: object) -> None:
        calls.append(kwargs)

    client_module = type("client", (), {"Configuration": _Configuration})
    config_module = type("config", (), {"load_kube_config": staticmethod(load_kube_config)})
    kubernetes_module = type(
        "kubernetes", (), {"client": client_module, "config": config_module}
    )
    monkeypatch.setitem(sys.modules, "kubernetes", kubernetes_module)
    monkeypatch.setitem(sys.modules, "kubernetes.client", client_module)
    monkeypatch.setitem(sys.modules, "kubernetes.config", config_module)

    build = getattr(resilience_harness, "explicit_client_configuration", None)
    assert callable(build)
    configuration = build(target)
    assert configuration.retries == 0
    assert calls == [
        {
            "config_file": str(config.resolve()),
            "context": "scratch-cluster",
            "client_configuration": configuration,
        }
    ]


def test_require_explicit_target_rejects_malformed_history_prefix(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    config = _single_context_kubeconfig(tmp_path / "config")
    monkeypatch.setenv("CURIE_SANDBOX_E2E_CONTEXT", "scratch-cluster")
    monkeypatch.setenv("CURIE_SANDBOX_E2E_NAMESPACE", "test-owned-run")
    monkeypatch.setenv("CURIE_SANDBOX_E2E_POOL", "test-owned-run-runner-pool")
    monkeypatch.setenv("KUBECONFIG", str(config))
    for malformed in (
        "not-a-url",
        "http://",
        "http://:8080/transcript",
        "http://history.test/run?x=1",
        "http://history.test/run?",
        "http://history.test/run#",
        "http://history.test:bad/run",
        "http://bad host/run",
    ):
        monkeypatch.setenv("CURIE_SANDBOX_E2E_HISTORY_BASE", malformed)
        with pytest.raises(AssertionError, match="HTTP\\(S\\)"):
            _require_explicit_target()


def test_wait_resource_absent_propagates_read_errors() -> None:
    wait_resource_absent = getattr(resilience_harness, "wait_resource_absent", None)
    assert callable(wait_resource_absent)

    def forbidden(*args: str) -> str:
        raise subprocess.CalledProcessError(1, args, stderr="forbidden")

    with pytest.raises(subprocess.CalledProcessError):
        wait_resource_absent(forbidden, "pod", "sbx-1", timeout=0.01)


def test_wait_resource_absent_uses_kubectl_wait_and_verifies() -> None:
    wait_resource_absent = getattr(resilience_harness, "wait_resource_absent", None)
    assert callable(wait_resource_absent)
    present = {"value": True}
    wait_calls: list[tuple[str, ...]] = []

    def run_kubectl(*args: str) -> str:
        if args[0] == "get":
            return "pod/sbx-1\n" if present["value"] else ""
        if args[0] == "wait":
            wait_calls.append(args)
            present["value"] = False
            return ""
        raise AssertionError(f"unexpected kubectl call: {args}")

    wait_resource_absent(run_kubectl, "pod", "sbx-1", timeout=5)
    assert wait_calls == [
        ("wait", "--for=delete", "pod/sbx-1", "--timeout=5s"),
    ]


def test_cleanup_sandbox_resources_deletes_and_verifies_owned_objects() -> None:
    cleanup = getattr(resilience_harness, "cleanup_sandbox_resources", None)
    assert callable(cleanup)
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
    calls: list[tuple[str, ...]] = []

    def run_kubectl(*args: str) -> str:
        calls.append(args)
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
    assert any(call[0] == "delete" and call[1] == "sandboxclaims" for call in calls)
    assert any(call[0] == "delete" and call[1] == "sandboxes" for call in calls)
    assert any(call[0] == "delete" and call[1] == "pods" for call in calls)


def test_cleanup_continues_known_cleanup_after_discovery_error() -> None:
    cleanup = getattr(resilience_harness, "cleanup_sandbox_resources", None)
    assert callable(cleanup)
    resources = {
        ("sandboxclaim", "claim-1"): {"metadata": {"name": "claim-1"}},
        ("pod", "sandbox-1"): {"metadata": {"name": "sandbox-1"}},
    }
    listing = 0
    normalized = {"sandboxclaims": "sandboxclaim", "sandboxes": "sandbox", "pods": "pod"}

    def run_kubectl(*args: str) -> str:
        nonlocal listing
        if args[0] == "get" and args[1] == "sandboxclaims" and "-l" in args:
            listing += 1
            if listing == 1:
                raise subprocess.CalledProcessError(1, args, stderr="transient")
            return json.dumps({"items": []})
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

    class _Handle:
        claim_name = "claim-1"
        sandbox_name = "sandbox-1"

    cleanup("e2e-thread", [_Handle()], lambda handle: None, run_kubectl, timeout=1.0)
    assert resources == {}


def test_cleanup_reconciles_resources_discovered_during_verification() -> None:
    cleanup = getattr(resilience_harness, "cleanup_sandbox_resources", None)
    assert callable(cleanup)
    normalized = {"sandboxclaims": "sandboxclaim", "sandboxes": "sandbox", "pods": "pod"}
    resources = {
        ("sandboxclaim", "claim-2"): {
            "metadata": {"name": "claim-2"},
            "status": {"sandbox": {"name": "sandbox-2"}},
        },
        ("sandbox", "sandbox-2"): {"metadata": {"name": "sandbox-2"}},
        ("pod", "sandbox-2"): {"metadata": {"name": "sandbox-2"}},
    }
    listings = 0

    def run_kubectl(*args: str) -> str:
        nonlocal listings
        if args[0] == "get" and args[1] == "sandboxclaims" and "-l" in args:
            listings += 1
            if listings == 1:
                return json.dumps({"items": []})
            if resources:
                return json.dumps({"items": [resources[("sandboxclaim", "claim-2")]]})
            return json.dumps({"items": []})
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

    cleanup("e2e-thread", [], lambda handle: None, run_kubectl, timeout=1.0)
    assert resources == {}


def test_cleanup_attempts_each_resource_kind_after_delete_error() -> None:
    cleanup = getattr(resilience_harness, "cleanup_sandbox_resources", None)
    assert callable(cleanup)
    normalized = {"sandboxclaims": "sandboxclaim", "sandboxes": "sandbox", "pods": "pod"}
    resources = {
        ("sandboxclaim", "claim-1"): {"metadata": {"name": "claim-1"}},
        ("sandbox", "sandbox-1"): {"metadata": {"name": "sandbox-1"}},
        ("pod", "sandbox-1"): {"metadata": {"name": "sandbox-1"}},
    }
    deletes: list[str] = []

    def run_kubectl(*args: str) -> str:
        if args[0] == "get" and args[1] == "sandboxclaims" and "-l" in args:
            return json.dumps({"items": []})
        if args[0] == "get":
            kind, name = normalized.get(args[1], args[1]), args[2]
            return f"{kind}/{name}\n" if (kind, name) in resources else ""
        if args[0] == "delete":
            deletes.append(args[1])
            if args[1] == "sandboxclaims":
                raise subprocess.CalledProcessError(1, args, stderr="api error")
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

    class _Handle:
        claim_name = "claim-1"
        sandbox_name = "sandbox-1"

    cleanup("e2e-thread", [_Handle()], lambda handle: None, run_kubectl, timeout=1.0)
    assert {"sandboxclaims", "sandboxes", "pods"} <= set(deletes)
    assert resources == {}


def test_cleanup_fails_when_absence_cannot_be_verified() -> None:
    cleanup = getattr(resilience_harness, "cleanup_sandbox_resources", None)
    assert callable(cleanup)

    def run_kubectl(*args: str) -> str:
        if args[0] == "get" and args[1] == "sandboxclaims":
            raise subprocess.CalledProcessError(1, args, stderr="forbidden")
        if args[0] == "delete":
            return ""
        if args[0] == "get":
            return ""
        raise AssertionError(f"unexpected kubectl call: {args}")

    with pytest.raises(AssertionError, match="unverified"):
        cleanup("e2e-thread", [], lambda handle: None, run_kubectl, timeout=1.0)
