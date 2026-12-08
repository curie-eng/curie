"""Mutation tests for ``curie_worker.commissioning_local_network``."""

from __future__ import annotations

import asyncio
import sys
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest
from curie_worker import commissioning_local_network as local_network
from curie_worker.commissioning_local_cilium import (
    CILIUM_AGENT_OBJECTS,
    CILIUM_POLICY_COLLECTIONS,
)
from curie_worker.commissioning_local_network import (
    LocalCiliumNetworkProducer,
)
from curie_worker.managed_cni_cases import (
    Destination,
    KitResult,
    ProbeLayout,
    ResourceRef,
    Subject,
    Target,
    required_entries,
)
from curie_worker.managed_cni_probe_kit import (
    PRODUCER_CONSTANTS,
    PRODUCER_KIND,
    Measurement,
    ObservationEntry,
    ProbeKitRefused,
    producer_constants_digest,
)
from curie_worker.managed_cni_probe_programs import probe_kit_digest

sys.path.insert(0, str(Path(__file__).parent))
from test_commissioning_local_cilium import (  # noqa: E402
    NODES,
    PROFILE,
    PROT,
    FakeReader,
    installation,
)

DIGEST = "cd" * 32
FIXTURE = Destination("192.168.49.9", 18081, "tcp")


def layout(**changes: Any) -> ProbeLayout:
    values: dict[str, Any] = {
        "campaign": "d8",
        "protected_namespace": PROT,
        "probe_namespace": "probe-a",
        "foreign_namespace": "probe-foreign",
        "release_namespace": "release",
        "eligible_nodes": NODES,
        "families": ("ipv4",),
        "targets": (
            Target("broker", {"r": "broker"}, {"r": "bc"}, 16379, ("tcp",), 16380, ("10.0.0.1",)),
            Target("mediator", {"r": "m"}, {"r": "mc"}, 18443, ("tcp",), 18444, ("10.0.0.2",)),
        ),
        "runner_labels": {"r": "runner"},
        "declared_peers": (Destination("10.0.0.3", 18080, "tcp"),),
        "supplied_egress": {
            "kubernetes_api": (Destination("10.96.0.1", 443, "tcp"),),
            "cloud_network": (FIXTURE,),
        },
        "guard_names": ("guard.example",),
        "system_set": frozenset({Subject("User", "system:kube-scheduler")}),
        "excluded": frozenset(),
        "provider_policy_collections": CILIUM_POLICY_COLLECTIONS,
        "policy_agent_objects": CILIUM_AGENT_OBJECTS,
    }
    values.update(changes)
    return ProbeLayout(**values)


def entry(key: tuple[int, str, str, str, str], outcome: str = "pass", reason: str = "") -> Any:
    case, sub_case, family, placement, source = key
    return ObservationEntry(
        case=case,
        sub_case=sub_case,
        family=family,
        placement=placement,
        source_kind=source,
        outcome=outcome,  # type: ignore[arg-type]
        reason=reason or ("denied" if outcome == "pass" else "delivered"),
        evidence_digest=DIGEST,
    )


def kit_entries(probe_layout: ProbeLayout) -> list[ObservationEntry]:
    entries = []
    for key in sorted(required_entries(probe_layout)):
        if key[1] == "instance_metadata":
            entries.append(entry(key, "unavailable", "destination_unknown"))
        else:
            reason = "reachable" if key[1] == "declared_peers" else ""
            entries.append(entry(key, reason=reason))
    return entries


class FakeKit:
    def __init__(
        self,
        entries: list[ObservationEntry],
        refusal: str | None = "destination_unknown",
        leftovers: tuple[str, ...] = (),
        during: Callable[[], None] | None = None,
    ) -> None:
        self.entries, self.refusal, self.leftovers, self.during = (
            entries,
            refusal,
            leftovers,
            during,
        )
        self.last: KitResult | None = None
        self.calls = 0

    async def measure(self) -> Measurement:
        self.calls += 1
        if self.during is not None:
            self.during()
        measurement = Measurement(
            tuple(self.entries),
            self.refusal,
            PRODUCER_KIND,
            producer_constants_digest(),
            probe_kit_digest(),
        )
        self.last = KitResult(measurement, ({"kit": "evidence"},), self.leftovers)
        return measurement


class StaleReportKit(FakeKit):
    """Records a kit result whose measurement is not the one it returned."""

    async def measure(self) -> Measurement:
        measurement = await super().measure()
        self.last = KitResult(
            Measurement(
                (),
                None,
                measurement.producer_kind,
                measurement.producer_constants_digest,
                measurement.probe_kit_digest,
            ),
            (),
            (),
        )
        return measurement


class FakeCluster(FakeReader):
    def __init__(self, state: dict[str, Any]) -> None:
        super().__init__(state)
        self.policies: dict[str, list[dict[str, Any]] | None] = {
            "networkpolicies:" + PROT: [self.policy("default-deny", "1")],
            CILIUM_POLICY_COLLECTIONS[0]: [],
            CILIUM_POLICY_COLLECTIONS[1]: [],
        }

    @staticmethod
    def policy(name: str, version: str, namespace: str = PROT) -> dict[str, Any]:
        meta = {"name": name, "uid": "uid-" + name, "resourceVersion": version}
        return {"metadata": meta | ({"namespace": namespace} if namespace else {})}

    async def list_items(self, collection: str) -> list[dict[str, Any]] | None:
        if collection == "nodes":
            return await super().list_items(collection)
        value = self.policies[collection]
        return None if value is None else [dict(item) for item in value]


def producer(
    cluster: FakeCluster | None = None, kit: FakeKit | None = None, **changes: Any
) -> tuple[LocalCiliumNetworkProducer, FakeCluster, FakeKit]:
    probe_layout = layout(**changes)
    cluster = cluster or FakeCluster(installation())
    kit = kit or FakeKit(kit_entries(probe_layout))
    made = LocalCiliumNetworkProducer(cluster, probe_layout, profile=PROFILE, kit=kit)
    return made, cluster, kit


def measured(**changes: Any) -> tuple[LocalCiliumNetworkProducer, FakeCluster, FakeKit]:
    made, cluster, kit = producer(**changes)
    assert asyncio.run(made.measure()).refusal is None
    return made, cluster, kit


def test_a_superset_of_the_protected_objects_is_accepted() -> None:
    extra = ResourceRef("", "configmaps", "kube-system", "extra")
    made, _, _ = producer(policy_agent_objects=CILIUM_AGENT_OBJECTS + (extra,))
    assert asyncio.run(made.measure()).refusal is None


def test_unserved_families_refuse_before_the_kit_but_keep_the_identity() -> None:
    made, _, kit = producer(families=("ipv6",))
    measurement = asyncio.run(made.measure())
    assert (measurement.entries, measurement.refusal, kit.calls) == (
        (),
        "families_unserved",
        0,
    )
    assert made.last is not None
    assert made.last.identity is not None
    assert made.last.policies is None and made.last.kit is None
    assert made.last.bracket == "cni"


def test_a_recorded_result_that_is_not_the_returned_measurement_brackets() -> None:
    made, _, _ = producer(kit=StaleReportKit(kit_entries(layout())))
    assert asyncio.run(made.measure()).refusal == "producer_binding_unavailable"


def test_the_after_read_check_precedes_an_early_kit_refusal() -> None:
    cluster = FakeCluster(installation())

    def break_nodes() -> None:
        cluster.state["nodes"] = None

    kit = FakeKit(kit_entries(layout()), refusal="enforcement_absent", during=break_nodes)
    made, _, _ = producer(cluster=cluster, kit=kit)
    assert asyncio.run(made.measure()).refusal == "cni_unavailable"


def test_the_fact_deadline_is_the_producer_constant_in_seconds(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    made, _, _ = measured()
    seen: list[float] = []
    real_timeout = asyncio.timeout
    monkeypatch.setattr(
        local_network, "PRODUCER_CONSTANTS", {**PRODUCER_CONSTANTS, "per_call_deadline_ms": 2500}
    )

    class RecordingTimeout:
        def __init__(self, delay: float) -> None:
            seen.append(delay)
            self._inner = real_timeout(delay)

        async def __aenter__(self) -> Any:
            return await self._inner.__aenter__()

        async def __aexit__(self, *exc: Any) -> Any:
            return await self._inner.__aexit__(*exc)

    monkeypatch.setattr(local_network.asyncio, "timeout", RecordingTimeout)
    result = asyncio.run(made.fact("network").observe())
    assert seen == [2.5]
    assert isinstance(result, str) and len(result) == 64


def test_any_other_exception_becomes_a_probe_kit_refusal() -> None:
    made, _, _ = measured()

    async def boom(name: str) -> str:
        raise ValueError("unavailable observation")

    made._reobserve = boom  # type: ignore[method-assign]
    with pytest.raises(ProbeKitRefused):
        asyncio.run(made.fact("network").observe())
