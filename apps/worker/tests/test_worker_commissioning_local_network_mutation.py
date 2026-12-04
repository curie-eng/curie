"""Mutation-killing tests for the local Cilium network producer, ADR 0236.

@spec PROTECTED-COMMISSIONING-5. These tests pin the parts of
``commissioning_local_network`` the composition tests leave implicit: the exact
constants, every early-stop and bracket ordering, the entry filter's predicate,
the per-call deadline, and how a refusal is re-raised. A fake kit and a fake API
stand in for the cluster; nothing here measures a real installation.
"""

from __future__ import annotations

import asyncio
import sys
import time
from collections.abc import Callable
from dataclasses import replace
from pathlib import Path
from typing import Any

import pytest
from curie_worker import commissioning_local_network as local_network
from curie_worker.commissioning_local_cilium import (
    CILIUM_AGENT_OBJECTS,
    CILIUM_POLICY_COLLECTIONS,
)
from curie_worker.commissioning_local_network import (
    FACTS,
    LOCAL_PRODUCER_KIND,
    NOT_APPLICABLE_SUB_CASES,
    LocalCiliumNetworkProducer,
    LocalNetworkFact,
    local_channel_digest,
    local_required_entries,
)
from curie_worker.managed_cni_cases import (
    Destination,
    KitResult,
    ProbeKit,
    ProbeLayout,
    ResourceRef,
    Subject,
    Target,
    required_entries,
)
from curie_worker.managed_cni_probe_kit import (
    PRODUCER_CONSTANTS,
    PRODUCER_KIND,
    SUB_CASES,
    Measurement,
    ObservationEntry,
    ProbeKitRefused,
    channel_digest,
    producer_constants_digest,
    sha256_canonical,
)
from curie_worker.managed_cni_probe_programs import probe_kit_digest

sys.path.insert(0, str(Path(__file__).parent))
from test_commissioning_local_cilium import (  # noqa: E402
    NODES,
    PROFILE,
    PROT,
    FakeReader,
    _config,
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


class SilentKit(FakeKit):
    """Reports a measurement but never records a kit result."""

    async def measure(self) -> Measurement:
        measurement = await super().measure()
        self.last = None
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


class UnboundReportKit(FakeKit):
    """Records a kit result without a producer binding."""

    async def measure(self) -> Measurement:
        measurement = await super().measure()
        self.last = KitResult(replace(measurement, producer_kind=None), (), ())
        return measurement


class UnboundKit(FakeKit):
    """Returns and records an unbound measurement, with leftovers."""

    async def measure(self) -> Measurement:
        measurement = await super().measure()
        unbound = replace(measurement, producer_kind=None)
        self.last = KitResult(unbound, (), ("probe-a/x",))
        return unbound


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


def bound(entries: Any) -> Measurement:
    return Measurement(
        tuple(entries), None, PRODUCER_KIND, producer_constants_digest(), probe_kit_digest()
    )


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


def observe(made: LocalCiliumNetworkProducer, name: str) -> str:
    return asyncio.run(made.fact(name).observe())


def network(made: LocalCiliumNetworkProducer) -> str:
    return observe(made, "network")


# --- Constants and the local scope ------------------------------------------


def test_the_module_constants_are_pinned() -> None:
    assert LOCAL_PRODUCER_KIND == "local-cilium-v2"
    assert NOT_APPLICABLE_SUB_CASES == frozenset({"instance_metadata"})
    assert local_network.LOCAL_CASES == (1, 2, 3, 4, 5, 6, 8)
    assert local_network._EARLY == (
        "enforcement_absent",
        "non_vacuity_unavailable",
        "cleanup_unconfirmed",
    )
    assert FACTS == {
        "network": ("network", (1, 6, 8)),
        "hostile_peer": ("hostile", (2, 3, 4)),
        "retained_peer": ("retained_peer", (5,)),
    }


def test_the_local_sub_case_set_is_the_allowlist_without_instance_metadata() -> None:
    expected = frozenset(
        (case, sub_case)
        for case in (1, 2, 3, 4, 5, 6, 8)
        for sub_case in SUB_CASES[case]
        if sub_case != "instance_metadata"
    )
    assert local_network._LOCAL_SUB_CASES == expected
    assert (6, "instance_metadata") not in local_network._LOCAL_SUB_CASES
    assert (7, "node_origin") not in local_network._LOCAL_SUB_CASES


@pytest.mark.parametrize(
    "case,sub_case,expected",
    [
        (1, "non_vacuity", True),
        (2, "broker", True),
        (3, "spoof_live", True),
        (4, "address_reuse", True),
        (5, "workload_replaced", True),
        (6, "cloud_network", True),
        (8, "rbac_policy", True),
        (6, "instance_metadata", False),
        (7, "node_origin", False),
        (9, "invented", False),
    ],
)
def test_in_local_scope_names_the_local_cases_only(
    case: int, sub_case: str, expected: bool
) -> None:
    assert local_network._in_local_scope(case, sub_case) is expected


def test_the_local_required_set_drops_case_seven_and_instance_metadata_only() -> None:
    probe_layout = layout()
    expected = {
        key
        for key in required_entries(probe_layout)
        if key[0] != 7 and not (key[0] == 6 and key[1] == "instance_metadata")
    }
    assert local_required_entries(probe_layout) == expected
    assert all(key[0] in local_network.LOCAL_CASES for key in expected)


# --- The entry filter --------------------------------------------------------


def test_keep_entry_keeps_local_scope_and_drops_case_seven() -> None:
    local = entry((1, "non_vacuity", "ipv4", "same_node", "foreign_namespace"))
    assert local_network._keep_entry(local)
    assert not local_network._keep_entry(entry((7, "node_origin", "ipv4", "same_node", "node")))
    assert not local_network._keep_entry(
        entry((7, "node_origin", "ipv4", "same_node", "node"), "unavailable", "destination_unknown")
    )


def test_keep_entry_drops_only_the_unavailable_destination_unknown_metadata_entry() -> None:
    key = (6, "instance_metadata", "ipv4", "none", "runner_policy")
    assert not local_network._keep_entry(entry(key, "unavailable", "destination_unknown"))
    assert local_network._keep_entry(entry(key, "unavailable", "destination_unreached"))
    assert local_network._keep_entry(entry(key, "fail", "reply_received"))
    assert local_network._keep_entry(entry(key))
    # A non-metadata destination_unknown observation is a real observation.
    assert local_network._keep_entry(
        entry(
            (6, "cloud_network", "ipv4", "none", "runner_policy"),
            "unavailable",
            "destination_unknown",
        )
    )


def test_a_dropped_case_seven_destination_unknown_entry_does_not_refuse() -> None:
    extra = entry(
        (7, "node_origin", "ipv4", "same_node", "node"), "unavailable", "destination_unknown"
    )
    made, _, _ = producer(kit=FakeKit([*kit_entries(layout()), extra]))
    measurement = asyncio.run(made.measure())
    assert measurement.refusal is None
    assert not any(item.case == 7 for item in measurement.entries)


# --- Construction ------------------------------------------------------------


def test_the_default_kit_is_a_probe_kit_bound_to_the_same_inputs() -> None:
    probe_layout = layout()
    cluster = FakeCluster(installation())
    made = LocalCiliumNetworkProducer(cluster, probe_layout, profile=PROFILE)
    assert isinstance(made._kit, ProbeKit)
    assert made._kit._layout is probe_layout
    assert made._kit._cluster is cluster
    assert made._clock is time.time and made._sleep is asyncio.sleep
    assert made._kit._clock is time.time and made._kit._sleep is asyncio.sleep


def test_a_custom_clock_and_sleep_reach_the_default_kit() -> None:
    def clock() -> float:
        return 1.5

    async def sleep(seconds: float) -> None:
        return None

    made = LocalCiliumNetworkProducer(
        FakeCluster(installation()), layout(), profile=PROFILE, clock=clock, sleep=sleep
    )
    assert made._clock is clock and made._sleep is sleep
    assert made._kit._clock is clock and made._kit._sleep is sleep


def test_a_superset_of_the_protected_objects_is_accepted() -> None:
    extra = ResourceRef("", "configmaps", "kube-system", "extra")
    made, _, _ = producer(policy_agent_objects=CILIUM_AGENT_OBJECTS + (extra,))
    assert asyncio.run(made.measure()).refusal is None


@pytest.mark.parametrize(
    "changes",
    [
        {"provider_policy_collections": CILIUM_POLICY_COLLECTIONS[::-1]},
        {"supplied_egress": {"cloud_network": ()}},
        {"supplied_egress": {"kubernetes_api": (Destination("10.96.0.1", 443, "tcp"),)}},
        {"eligible_nodes": NODES[:1]},
    ],
)
def test_a_layout_outside_the_local_contract_refuses(changes: dict[str, Any]) -> None:
    with pytest.raises(ProbeKitRefused):
        producer(**changes)


# --- Early stops and brackets ------------------------------------------------


def test_an_unreadable_engine_refuses_with_no_identity_and_no_kit() -> None:
    state = installation()
    _config(state)["policy-audit-mode"] = "true"
    made, _, kit = producer(cluster=FakeCluster(state))
    measurement = asyncio.run(made.measure())
    assert (measurement.entries, measurement.refusal, kit.calls) == ((), "cni_unavailable", 0)
    assert made.last is not None
    assert (made.last.identity, made.last.policies, made.last.kit) == (None, None, None)
    assert made.last.bracket == "cni"


def test_the_engine_is_read_under_the_producer_profile() -> None:
    made = LocalCiliumNetworkProducer(
        FakeCluster(installation()), layout(), profile="another-profile"
    )
    assert asyncio.run(made.measure()).refusal == "cni_unavailable"


def test_the_engine_is_read_for_the_layouts_eligible_nodes() -> None:
    made, _, _ = producer(eligible_nodes=(NODES[0], "stranger-node"))
    assert asyncio.run(made.measure()).refusal == "cni_unavailable"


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


def test_an_unavailable_policy_set_refuses_before_the_kit() -> None:
    cluster = FakeCluster(installation())
    cluster.policies["networkpolicies:" + PROT] = None
    made, _, kit = producer(cluster=cluster)
    measurement = asyncio.run(made.measure())
    assert (measurement.entries, measurement.refusal, kit.calls) == (
        (),
        "policy_set_unavailable",
        0,
    )
    assert made.last is not None
    assert made.last.identity is not None
    assert made.last.policies is None and made.last.kit is None
    assert made.last.bracket == "policies"


def test_a_clean_measurement_carries_the_local_binding_and_sets_last() -> None:
    made, _, kit = producer()
    measurement = asyncio.run(made.measure())
    assert measurement.producer_kind == LOCAL_PRODUCER_KIND == "local-cilium-v2"
    assert measurement.producer_constants_digest == producer_constants_digest()
    assert measurement.probe_kit_digest == probe_kit_digest()
    assert made.last is not None
    assert made.last.measurement is measurement
    assert made.last.kit is kit.last and made.last.bracket is None
    assert made.last.policies is not None


def test_a_kit_without_a_recorded_result_brackets_as_unconfirmed_cleanup() -> None:
    made, _, _ = producer(kit=SilentKit(kit_entries(layout())))
    assert asyncio.run(made.measure()).refusal == "cleanup_unconfirmed"


def test_a_recorded_result_that_is_not_the_returned_measurement_brackets() -> None:
    made, _, _ = producer(kit=StaleReportKit(kit_entries(layout())))
    assert asyncio.run(made.measure()).refusal == "producer_binding_unavailable"


def test_a_recorded_result_without_the_binding_brackets() -> None:
    made, _, _ = producer(kit=UnboundReportKit(kit_entries(layout())))
    assert asyncio.run(made.measure()).refusal == "producer_binding_unavailable"


def test_the_binding_check_precedes_the_cleanup_check() -> None:
    made, _, _ = producer(kit=UnboundKit(kit_entries(layout())))
    assert asyncio.run(made.measure()).refusal == "producer_binding_unavailable"


def test_an_engine_read_that_fails_after_the_kit_brackets_as_cni_unavailable() -> None:
    cluster = FakeCluster(installation())

    def break_nodes() -> None:
        cluster.state["nodes"] = None

    made, _, _ = producer(cluster=cluster, kit=FakeKit(kit_entries(layout()), during=break_nodes))
    measurement = asyncio.run(made.measure())
    assert measurement.refusal == "cni_unavailable"
    assert made.last is not None and made.last.bracket == "cni_unavailable"
    assert made.last.identity is not None


def test_the_after_read_check_precedes_an_early_kit_refusal() -> None:
    cluster = FakeCluster(installation())

    def break_nodes() -> None:
        cluster.state["nodes"] = None

    kit = FakeKit(kit_entries(layout()), refusal="enforcement_absent", during=break_nodes)
    made, _, _ = producer(cluster=cluster, kit=kit)
    assert asyncio.run(made.measure()).refusal == "cni_unavailable"


def test_a_bracket_refusal_wins_over_a_failed_entry() -> None:
    entries = kit_entries(layout())
    node = next(i for i, item in enumerate(entries) if item.sub_case == "node_addresses")
    entries = list(entries)
    entries[node] = entry(entries[node].key, "fail", "reply_received")
    kit = FakeKit(entries, refusal="enforcement_absent")
    made, _, _ = producer(kit=kit)
    assert asyncio.run(made.measure()).refusal == "enforcement_absent"


def test_a_kit_refusal_outside_the_early_set_is_not_a_bracket() -> None:
    made, _, _ = producer(kit=FakeKit(kit_entries(layout()), refusal="destination_unknown"))
    measurement = asyncio.run(made.measure())
    assert measurement.refusal is None
    assert made.last is not None and made.last.bracket is None


# --- The entry refusal rule --------------------------------------------------


def test_the_entry_refusal_rule_checks_failure_before_completeness() -> None:
    failed = entry(
        (1, "non_vacuity", "ipv4", "same_node", "foreign_namespace"), "fail", "reply_received"
    )
    assert LocalCiliumNetworkProducer._entry_refusal([failed], frozenset()) == "reply_received"
    assert LocalCiliumNetworkProducer._entry_refusal([], frozenset()) == "incomplete"


def test_the_entry_refusal_rule_refuses_a_repeated_entry() -> None:
    item = entry((1, "non_vacuity", "ipv4", "same_node", "foreign_namespace"))
    assert (
        LocalCiliumNetworkProducer._entry_refusal([item, item], frozenset({item.key}))
        == "incomplete"
    )


# --- The channel digest ------------------------------------------------------


def test_local_channel_digest_is_the_fixed_local_identity_around_the_channel() -> None:
    made, _, _ = measured()
    assert made.last is not None
    entries = made.last.measurement.entries
    expected = sha256_canonical(
        {
            "producer_kind": "local-cilium-v2",
            "behavioral_digest": channel_digest(bound(entries), "network"),
        }
    )
    assert network(made) == expected
    assert len(expected) == 64


def test_a_required_entry_outside_a_facts_channel_does_not_refuse_that_fact() -> None:
    probe_layout = layout()
    missing = (8, "rbac_policy", "none", "none", "none")
    entries = [item for item in kit_entries(probe_layout) if item.key != missing]
    made, _, _ = producer(kit=FakeKit(entries))
    assert asyncio.run(made.measure()).refusal == "incomplete"
    assert observe(made, "hostile_peer") and observe(made, "retained_peer")
    with pytest.raises(ProbeKitRefused):
        observe(made, "network")


def test_the_fact_digest_clears_the_kits_own_refusal_and_keeps_only_its_channel() -> None:
    # A non-early kit refusal passes the bracket; the fact digest must still be
    # built from the channel's entries with no refusal carried over.
    made, _, _ = producer(kit=FakeKit(kit_entries(layout()), refusal="destination_unknown"))
    assert asyncio.run(made.measure()).refusal is None
    assert made.last is not None
    entries = tuple(item for item in made.last.measurement.entries if item.case in (1, 6, 8))
    expected = local_channel_digest(replace(bound(entries), refusal=None), "network")
    assert observe(made, "network") == expected


# --- The fact object and its deadline ---------------------------------------


def test_fact_returns_a_local_network_fact_bound_to_its_producer() -> None:
    made, _, _ = measured()
    fact = made.fact("network")
    assert isinstance(fact, LocalNetworkFact)
    assert fact.fact == "network"
    assert fact._producer is made and fact._name == "network"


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


def test_a_probe_kit_refusal_is_re_raised_as_the_same_object() -> None:
    made, _, _ = measured()
    original = ProbeKitRefused()

    async def boom(name: str) -> str:
        raise original

    made._reobserve = boom  # type: ignore[method-assign]
    with pytest.raises(ProbeKitRefused) as excinfo:
        asyncio.run(made.fact("network").observe())
    assert excinfo.value is original


def test_any_other_exception_becomes_a_probe_kit_refusal() -> None:
    made, _, _ = measured()

    async def boom(name: str) -> str:
        raise ValueError("unavailable observation")

    made._reobserve = boom  # type: ignore[method-assign]
    with pytest.raises(ProbeKitRefused):
        asyncio.run(made.fact("network").observe())


def test_the_deadline_bounds_a_slow_reobservation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    made, _, _ = measured()
    monkeypatch.setattr(
        local_network, "PRODUCER_CONSTANTS", {**PRODUCER_CONSTANTS, "per_call_deadline_ms": 50}
    )

    async def slow(name: str) -> str:
        await asyncio.Event().wait()
        return "unreachable"

    made._reobserve = slow  # type: ignore[method-assign]
    with pytest.raises(ProbeKitRefused):
        asyncio.run(made.fact("network").observe())
