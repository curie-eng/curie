"""Checks for ``connector_workload``'s kind CoreDNS pinning.

The kubectl answers below follow shapes recorded from a kind v0.24 cluster
(kindnetd v20240813, CoreDNS 1.11.1): ``get daemonset kindnet -o name``
prints ``daemonset.apps/kindnet``; each node's ``spec.providerID`` is
``kind://docker/<cluster>/<node>`` and kind adds no node label of its own;
``kubectl config view --minify`` names the cluster ``kind-<cluster>``; the
CoreDNS Deployment starts at two replicas, and its ``status`` omits
``readyReplicas`` and ``availableReplicas`` while they are zero. After a scale
down the terminating pod is still listed for a while after the Deployment
already reports one ready and available replica.
"""

from __future__ import annotations

import json
import subprocess
from contextlib import AbstractContextManager
from typing import Any

import connector_workload as cw
import pytest

CONTEXT = "kind-example"
KIND_PROVIDER_ID = "kind://docker/example/example-control-plane"

# (ready, available, pods) observations after a scale, before it settles.
Observation = tuple[int, int, int]


class FakeKubectl:
    """Answers the scenario's kubectl calls from a small kube-system state."""

    def __init__(
        self,
        *,
        kindnet: bool = True,
        replicas: int = 2,
        provider_ids: tuple[str, ...] = (KIND_PROVIDER_ID,),
        kubeconfig_cluster: str = "kind-example",
        settling: dict[int, list[Observation]] | None = None,
        never_settle: frozenset[int] = frozenset(),
        kindnet_error: bool = False,
    ) -> None:
        self.kindnet = kindnet
        self.replicas = replicas
        self.provider_ids = provider_ids
        self.kubeconfig_cluster = kubeconfig_cluster
        self.settling = settling or {}
        self.never_settle = never_settle
        self.kindnet_error = kindnet_error
        self.pending: list[Observation] = []
        self.last_pods = replicas
        self.seen: list[Observation] = []
        self.scales: list[int] = []
        self.calls: list[tuple[str, ...]] = []

    def observed(self) -> Observation:
        if self.replicas in self.never_settle:
            seen = (0, 0, self.replicas + 1)
        elif self.pending:
            seen = self.pending.pop(0)
        else:
            seen = (self.replicas, self.replicas, self.replicas)
        self.seen.append(seen)
        return seen

    def __call__(self, args: list[str] | tuple[str, ...], **_: Any) -> Any:
        argv = tuple(args)
        self.calls.append(argv)
        if argv[:3] == ("kubectl", "config", "view"):
            assert argv[3:] == ("--minify", "--context", CONTEXT, "-o", "json"), argv
            body: dict[str, Any] = {
                "contexts": [{"name": CONTEXT, "context": {"cluster": self.kubeconfig_cluster}}]
            }
            return self.ok(argv, body)
        assert argv[:3] == ("kubectl", "--context", CONTEXT), argv
        rest = argv[3:]
        if rest[:2] == ("-n", "kube-system"):
            rest = rest[2:]
        if rest[:3] == ("get", "daemonset", "kindnet"):
            if self.kindnet_error:
                return subprocess.CompletedProcess(argv, 1, b"", b"connection refused")
            out = b"daemonset.apps/kindnet\n" if self.kindnet else b""
            return subprocess.CompletedProcess(argv, 0, out, b"")
        if rest[:2] == ("get", "nodes"):
            items = [{"spec": {"providerID": pid} if pid else {}} for pid in self.provider_ids]
            return self.ok(argv, {"items": items})
        if rest[:3] == ("scale", "deployment", "coredns"):
            self.replicas = int(rest[3].removeprefix("--replicas="))
            self.scales.append(self.replicas)
            self.pending = list(self.settling.get(self.replicas, []))
            return subprocess.CompletedProcess(argv, 0, b"deployment.apps/coredns scaled\n", b"")
        if rest[:3] == ("get", "deployment", "coredns"):
            ready, available, pods = self.observed()
            self.last_pods = pods
            status: dict[str, int] = {"replicas": max(pods, self.replicas)}
            if ready:
                status["readyReplicas"] = ready
            if available:
                status["availableReplicas"] = available
            return self.ok(argv, {"spec": {"replicas": self.replicas}, "status": status})
        if rest[:2] == ("get", "pods"):
            return self.ok(argv, {"items": [{"metadata": {}} for _ in range(self.last_pods)]})
        raise AssertionError(f"unexpected kubectl call {argv}")

    @staticmethod
    def ok(argv: tuple[str, ...], body: dict[str, Any]) -> Any:
        return subprocess.CompletedProcess(argv, 0, json.dumps(body).encode(), b"")


@pytest.fixture(autouse=True)
def no_sleep(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("time.sleep", lambda _s: None)


def _scenario(monkeypatch: pytest.MonkeyPatch, fake: FakeKubectl) -> cw.Scenario:
    monkeypatch.setattr("subprocess.run", fake)
    return cw.Scenario(CONTEXT, curie_bin="curie")


def _pinned(scenario: cw.Scenario, **kwargs: Any) -> AbstractContextManager[None]:
    return scenario.kind_coredns_pinned(**kwargs)


def test_kind_runs_the_scenario_at_one_replica_and_restores_two(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    # Not ready yet, then ready but the terminating pod still listed: both waited out.
    fake = FakeKubectl(settling={1: [(0, 0, 2), (1, 1, 2)], 2: [(1, 1, 2)]})
    scenario = _scenario(monkeypatch, fake)

    with _pinned(scenario):
        # The wait polled past both unsettled states and stopped on a settled one.
        assert fake.scales == [1]
        assert fake.seen[-3:] == [(0, 0, 2), (1, 1, 2), (1, 1, 1)]

    assert fake.scales == [1, 2]
    assert scenario.coredns_status() == (2, 2, 2, 2)
    out = capsys.readouterr().out
    assert "Scaled kind CoreDNS from 2 to one replica" in out
    assert "Restored kind CoreDNS to 2 replicas" in out


@pytest.mark.parametrize(
    "exc", [RuntimeError("scenario row failed"), KeyboardInterrupt(), SystemExit("SIGTERM")]
)
def test_failure_or_interrupt_still_restores_the_original_count(
    monkeypatch: pytest.MonkeyPatch, exc: BaseException
) -> None:
    fake = FakeKubectl(replicas=3)
    scenario = _scenario(monkeypatch, fake)

    with pytest.raises(type(exc)):
        with _pinned(scenario):
            raise exc

    assert fake.scales == [1, 3]
    assert scenario.coredns_status() == (3, 3, 3, 3)


def test_scale_down_that_never_settles_fails_loud_and_restores(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    fake = FakeKubectl(never_settle=frozenset({1}))
    scenario = _scenario(monkeypatch, fake)
    ran = False

    with pytest.raises(RuntimeError, match=r"did not settle at 1 replica.*pods=2"):
        with _pinned(scenario, timeout_s=0.0):
            ran = True

    assert not ran
    assert fake.scales == [1, 2]


def test_restore_that_never_settles_fails_loud(monkeypatch: pytest.MonkeyPatch) -> None:
    fake = FakeKubectl(never_settle=frozenset({2}))
    scenario = _scenario(monkeypatch, fake)

    with pytest.raises(RuntimeError, match=r"did not settle at 2 replica"):
        with _pinned(scenario, timeout_s=0.0):
            pass


def test_kindnet_without_kind_provider_ids_is_refused_untouched(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    fake = FakeKubectl(provider_ids=("aws:///us-east-1a/i-0example",))
    scenario = _scenario(monkeypatch, fake)

    with pytest.raises(RuntimeError, match="kind:// provider ID"):
        with _pinned(scenario):
            pytest.fail("the scenario body must not run")

    assert fake.scales == []


def test_kind_nodes_behind_a_differently_named_context_are_refused_untouched(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    fake = FakeKubectl(kubeconfig_cluster="shared-east")
    scenario = _scenario(monkeypatch, fake)

    with pytest.raises(RuntimeError, match="not 'kind-example'"):
        with _pinned(scenario):
            pytest.fail("the scenario body must not run")

    assert fake.scales == []


def test_unreadable_kindnet_probe_is_refused(monkeypatch: pytest.MonkeyPatch) -> None:
    fake = FakeKubectl(kindnet_error=True)
    scenario = _scenario(monkeypatch, fake)

    with pytest.raises(RuntimeError, match="could not read kube-system/daemonset kindnet"):
        with _pinned(scenario):
            pytest.fail("the scenario body must not run")

    assert fake.scales == []


def test_kind_already_at_one_replica_is_left_alone(monkeypatch: pytest.MonkeyPatch) -> None:
    fake = FakeKubectl(replicas=1)
    scenario = _scenario(monkeypatch, fake)

    with _pinned(scenario):
        pass

    assert fake.scales == []


def test_non_kind_cluster_is_left_alone(monkeypatch: pytest.MonkeyPatch) -> None:
    # A cluster whose CNI enforces policy in the kernel keeps its replicas and
    # is not even inspected further.
    fake = FakeKubectl(kindnet=False, replicas=3, provider_ids=("aws:///x/i-0example",))
    scenario = _scenario(monkeypatch, fake)

    with _pinned(scenario):
        pass

    assert fake.scales == []
    assert not any("nodes" in call or "deployment" in call for call in fake.calls)
