"""Checks for ``connector_workload``'s kind DNS preparation.

The kubectl answers below are trimmed from a kind v0.24 cluster (kindnetd
v20240813, CoreDNS 1.11.1): ``get daemonset kindnet -o name`` prints
``daemonset.apps/kindnet``, the CoreDNS Deployment starts at two replicas, and
after the scale its pods list holds one ready pod once the second has gone.
"""

from __future__ import annotations

import json
import subprocess
from typing import Any

import connector_workload as cw
import pytest

CONTEXT = "kind-example"


def _pod(ready: bool) -> dict[str, Any]:
    return {"status": {"containerStatuses": [{"name": "coredns", "ready": ready}]}}


class FakeKubectl:
    """Answers the scenario's kubectl calls from a small kube-system state."""

    def __init__(self, *, kindnet: bool, replicas: int, pod_lists: list[list[bool]]) -> None:
        self.kindnet = kindnet
        self.replicas = replicas
        self.pod_lists = pod_lists
        self.calls: list[tuple[str, ...]] = []

    def __call__(self, args: list[str] | tuple[str, ...], **_: Any) -> Any:
        argv = tuple(args)
        self.calls.append(argv)
        assert argv[:3] == ("kubectl", "--context", CONTEXT), argv
        rest = argv[3:]
        if rest[:2] == ("-n", "kube-system"):
            rest = rest[2:]
        if rest[:3] == ("get", "daemonset", "kindnet"):
            out = b"daemonset.apps/kindnet\n" if self.kindnet else b""
            return subprocess.CompletedProcess(argv, 0, out, b"")
        if rest[:3] == ("get", "deployment", "coredns"):
            spec = {"spec": {"replicas": self.replicas}}
            return subprocess.CompletedProcess(argv, 0, json.dumps(spec).encode(), b"")
        if rest[:3] == ("scale", "deployment", "coredns"):
            assert rest[3] == "--replicas=1"
            self.replicas = 1
            return subprocess.CompletedProcess(argv, 0, b"deployment.apps/coredns scaled\n", b"")
        if rest[:2] == ("get", "pods"):
            ready = self.pod_lists.pop(0) if len(self.pod_lists) > 1 else self.pod_lists[0]
            body = {"items": [_pod(r) for r in ready]}
            return subprocess.CompletedProcess(argv, 0, json.dumps(body).encode(), b"")
        raise AssertionError(f"unexpected kubectl call {argv}")

    def scaled(self) -> bool:
        return any("scale" in call for call in self.calls)


@pytest.fixture
def no_sleep(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("time.sleep", lambda _s: None)


def _install(monkeypatch: pytest.MonkeyPatch, fake: FakeKubectl) -> None:
    monkeypatch.setattr("subprocess.run", fake)


def test_kind_with_two_coredns_replicas_scales_to_one_and_waits(
    monkeypatch: pytest.MonkeyPatch, no_sleep: None, capsys: pytest.CaptureFixture[str]
) -> None:
    # The terminating second pod and a not-yet-ready pod are both waited out.
    fake = FakeKubectl(kindnet=True, replicas=2, pod_lists=[[True, True], [False], [True]])
    _install(monkeypatch, fake)

    cw.Scenario(CONTEXT, curie_bin="curie").pin_kind_coredns()

    assert fake.replicas == 1
    assert fake.pod_lists == [[True]]
    assert "Scaled kind CoreDNS to one replica" in capsys.readouterr().out


def test_kind_that_never_settles_fails_loud(
    monkeypatch: pytest.MonkeyPatch, no_sleep: None
) -> None:
    fake = FakeKubectl(kindnet=True, replicas=2, pod_lists=[[True, True]])
    _install(monkeypatch, fake)

    with pytest.raises(RuntimeError, match="CoreDNS did not settle"):
        cw.Scenario(CONTEXT, curie_bin="curie").pin_kind_coredns(timeout_s=0.0)


def test_kind_already_at_one_replica_is_left_alone(
    monkeypatch: pytest.MonkeyPatch, no_sleep: None
) -> None:
    fake = FakeKubectl(kindnet=True, replicas=1, pod_lists=[[True]])
    _install(monkeypatch, fake)

    cw.Scenario(CONTEXT, curie_bin="curie").pin_kind_coredns()

    assert not fake.scaled()


def test_non_kind_cluster_is_left_alone(monkeypatch: pytest.MonkeyPatch, no_sleep: None) -> None:
    # A cluster whose CNI enforces policy in the kernel keeps its replicas.
    fake = FakeKubectl(kindnet=False, replicas=3, pod_lists=[[True, True, True]])
    _install(monkeypatch, fake)

    cw.Scenario(CONTEXT, curie_bin="curie").pin_kind_coredns()

    assert not fake.scaled()
    assert fake.replicas == 3
