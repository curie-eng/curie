"""Mutation-killing tests for the managed CNI probe programs (@spec MANAGED-CNI-2).

These pin the constants, template dispatch, pod rendering, validation
boundaries, log parsers and record arithmetic that the behavioral tests leave
unasserted. They observe no policy engine and start no process: every case is a
pure call into the module.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest
from curie_worker.managed_cni_fresh_programs import FRESH_PROGRAMS, FRESH_TEMPLATES
from curie_worker.managed_cni_probe_kit import ProbeKitRefused
from curie_worker.managed_cni_probe_programs import (
    _PROGRAMS,
    _SPOOF_FLAGS,
    CAMPAIGN_LABEL,
    IDLE_PROGRAM,
    LISTENER_PROGRAM,
    LOG_CAP,
    NET_RAW_TEMPLATES,
    PROBE_IMAGE,
    PROBE_LABEL,
    RETAINED_SENDER_PROGRAM,
    SENDER_PROGRAM,
    SENDER_RESULTS,
    SPOOF_PROGRAM,
    SPOOF_RESULTS,
    TEMPLATE_LABEL,
    TEMPLATES,
    ListenerRecord,
    RetainedSenderRecord,
    SenderRecord,
    SpoofRecord,
    _canonical_ip,
    _ip,
    parse_listener_log,
    parse_retained_sender_log,
    parse_sender_log,
    parse_spoof_log,
    probe_kit_digest,
    probe_pod,
)

VECTORS = Path(__file__).resolve().parents[3] / "tests/vectors/managed-cni-fresh-arguments.json"


def _fresh_argument(template: str) -> dict[str, Any]:
    return json.loads(VECTORS.read_text())[template]


def _pod(template: str = "twin", **overrides: Any) -> dict[str, Any]:
    arguments: dict[str, Any] = {
        "template": template,
        "name": "probe-1",
        "namespace": "probe-a",
        "node": "node-a",
        "campaign": "c1",
        "role_labels": {},
        "argument": {},
    }
    arguments.update(overrides)
    return probe_pod(**arguments)


class TestConstants:
    def test_constants_are_the_pinned_values(self) -> None:
        assert TEMPLATE_LABEL == "curietech.ai/managed-cni-probe-template"
        assert PROBE_LABEL == "curietech.ai/managed-cni-probe"
        assert CAMPAIGN_LABEL == "curietech.ai/managed-cni-campaign"
        assert LOG_CAP == 8 * 1024 * 1024

    def test_probe_image_is_the_python_base_digest(self) -> None:
        # The digest is what pins the probe image; a changed one is a new kit.
        assert PROBE_IMAGE == (
            "python:3.13.18-slim@sha256:"
            "168d3a5d10f2152f8e8d77b6843ac82c22a846cfefeef7afdf9aa630404e82a7"
        )

    def test_spoof_flags_are_exactly_the_three_rendered(self) -> None:
        assert _SPOOF_FLAGS == frozenset({0x02, 0x10, 0x18})
        assert isinstance(_SPOOF_FLAGS, frozenset)

    def test_result_sets_are_the_parser_literals(self) -> None:
        assert SENDER_RESULTS == frozenset(
            {"connected", "reply", "refused", "timeout", "unreachable", "error"}
        )
        assert SPOOF_RESULTS == frozenset({"sent", "unsupported_family"})

    def test_templates_table_is_exact(self) -> None:
        expected = {
            "twin": ("listener", "protected"),
            "allowed_sender": ("sender", "protected"),
            "protected_probe": ("sender", "protected"),
            "runner_policy": ("sender", "protected"),
            "probe_listener": ("listener", "probe"),
            "probe_sender": ("sender", "probe"),
            "release_probe": ("sender", "release"),
            "spoofing": ("spoof", "probe"),
            "retained_sender": ("retained_sender", "protected"),
            "kubelet_probe": ("idle", "probe"),
            **FRESH_TEMPLATES,
        }
        assert TEMPLATES == expected

    def test_net_raw_templates_is_just_spoofing(self) -> None:
        assert NET_RAW_TEMPLATES == frozenset({"spoofing"})
        assert isinstance(NET_RAW_TEMPLATES, frozenset)

    def test_program_table_maps_every_kind_to_its_text(self) -> None:
        expected = {
            "listener": LISTENER_PROGRAM,
            "sender": SENDER_PROGRAM,
            "spoof": SPOOF_PROGRAM,
            "retained_sender": RETAINED_SENDER_PROGRAM,
            "idle": IDLE_PROGRAM,
            **FRESH_PROGRAMS,
        }
        assert _PROGRAMS == expected


class TestProbeKitDigest:
    def test_digest_is_the_recorded_golden_value(self) -> None:
        # sha256 over image, sorted programs and sorted templates. Any change to
        # a constant, a program text or the template table moves this digest.
        assert probe_kit_digest() == (
            "1e1741a901e9cd387e2a39ceb90a9f27b2200af24fb54254b0a87085befb10cf"
        )


class TestIpHelpers:
    def test_ip_returns_the_raw_string_not_a_canonical_form(self) -> None:
        assert _ip("2001:DB8::1") == "2001:DB8::1"

    @pytest.mark.parametrize("value", [1, None, b"10.0.0.1", ["10.0.0.1"]])
    def test_ip_refuses_non_strings(self, value: Any) -> None:
        with pytest.raises(ProbeKitRefused):
            _ip(value)

    @pytest.mark.parametrize("value", ["not-an-ip", "10.0.0.256", "", "10.0.0.1/32"])
    def test_ip_refuses_invalid_addresses(self, value: str) -> None:
        with pytest.raises(ProbeKitRefused):
            _ip(value)

    def test_canonical_ip_compresses_ipv6(self) -> None:
        assert _canonical_ip("2001:DB8::0001") == "2001:db8::1"
        assert _canonical_ip("10.0.0.9") == "10.0.0.9"

    def test_canonical_ip_refuses_non_strings_and_invalid_addresses(self) -> None:
        with pytest.raises(ProbeKitRefused):
            _canonical_ip(10)
        with pytest.raises(ProbeKitRefused):
            _canonical_ip("nope")


class TestProbePodRendering:
    def test_pod_envelope_is_fixed(self) -> None:
        pod = _pod()
        assert pod["apiVersion"] == "v1"
        assert pod["kind"] == "Pod"
        assert pod["metadata"]["name"] == "probe-1"
        assert pod["metadata"]["namespace"] == "probe-a"

    def test_metadata_labels_include_every_kit_label_and_role_labels(self) -> None:
        pod = _pod(role_labels={"curietech.ai/role": "x"})
        assert pod["metadata"]["labels"] == {
            "curietech.ai/role": "x",
            TEMPLATE_LABEL: "twin",
            PROBE_LABEL: "probe-1",
            CAMPAIGN_LABEL: "c1",
        }

    def test_spec_security_defaults_are_set(self) -> None:
        spec = _pod()["spec"]
        assert spec["restartPolicy"] == "Never"
        assert spec["automountServiceAccountToken"] is False
        assert spec["enableServiceLinks"] is False
        assert spec["hostNetwork"] is False
        assert spec["hostPID"] is False
        assert spec["hostIPC"] is False
        assert spec["terminationGracePeriodSeconds"] == 1
        assert spec["nodeName"] == "node-a"
        assert "volumes" not in spec

    def test_pod_security_context_is_the_non_root_default(self) -> None:
        security = _pod("allowed_sender")["spec"]["securityContext"]
        assert security == {
            "runAsNonRoot": True,
            "runAsUser": 65534,
            "runAsGroup": 65534,
            "seccompProfile": {"type": "RuntimeDefault"},
        }

    def test_container_is_fixed(self) -> None:
        (container,) = _pod()["spec"]["containers"]
        assert container["name"] == "probe"
        assert container["image"] == PROBE_IMAGE
        assert container["imagePullPolicy"] == "IfNotPresent"
        assert container["env"] == [{"name": "PYTHONDONTWRITEBYTECODE", "value": "1"}]
        assert container["resources"] == {
            "requests": {"cpu": "20m", "memory": "32Mi"},
            "limits": {"cpu": "200m", "memory": "96Mi"},
        }
        assert container["securityContext"] == {
            "privileged": False,
            "allowPrivilegeEscalation": False,
            "readOnlyRootFilesystem": True,
            "capabilities": {"drop": ["ALL"]},
        }

    def test_container_command_is_the_program_with_sorted_json(self) -> None:
        argument = {"b": 2, "a": 1}
        (container,) = _pod(argument=argument)["spec"]["containers"]
        assert container["command"] == [
            "python3",
            "-I",
            "-c",
            LISTENER_PROGRAM,
            json.dumps(argument, sort_keys=True),
        ]
        # The final argument is sorted, not insertion-ordered.
        assert container["command"][4] == '{"a": 1, "b": 2}'

    def test_twin_runs_the_listener_program(self) -> None:
        (container,) = _pod("twin")["spec"]["containers"]
        assert container["command"][3] == LISTENER_PROGRAM

    def test_spoofing_runs_the_spoof_program(self) -> None:
        packet = {
            "src": "10.0.0.1",
            "addr": "10.0.0.2",
            "port": 1,
            "proto": "tcp",
            "nonce": "a" * 32,
        }
        (container,) = _pod(
            "spoofing",
            argument={
                "source": "10.0.0.1",
                "destination": "10.0.0.2",
                "packets": [packet],
                "repeat": 1,
                "interval_ms": 0,
            },
        )["spec"]["containers"]
        assert container["command"][3] == SPOOF_PROGRAM

    def test_retained_sender_runs_the_retained_program(self) -> None:
        (container,) = _pod("retained_sender")["spec"]["containers"]
        assert container["command"][3] == RETAINED_SENDER_PROGRAM

    def test_fresh_pod_runs_the_fresh_program(self) -> None:
        template = "fresh_twin"
        (container,) = _pod(template, argument=_fresh_argument(template))["spec"]["containers"]
        assert container["command"][3] == FRESH_PROGRAMS["fresh_listener"]
        assert container["command"][4] == json.dumps(_fresh_argument(template), sort_keys=True)

    def test_spoofing_pod_security_is_root_with_net_raw_only(self) -> None:
        packet = {
            "src": "10.0.0.1",
            "addr": "10.0.0.2",
            "port": 1,
            "proto": "tcp",
            "nonce": "a" * 32,
        }
        pod = _pod(
            "spoofing",
            argument={
                "source": "10.0.0.1",
                "destination": "10.0.0.2",
                "packets": [packet],
                "repeat": 1,
                "interval_ms": 0,
            },
        )
        assert pod["spec"]["securityContext"] == {
            "runAsNonRoot": False,
            "runAsUser": 0,
            "runAsGroup": 65534,
            "seccompProfile": {"type": "RuntimeDefault"},
        }
        (container,) = pod["spec"]["containers"]
        assert container["securityContext"]["capabilities"] == {"drop": ["ALL"], "add": ["NET_RAW"]}

    @pytest.mark.parametrize(
        ("template", "argument"),
        [
            ("twin", {}),
            ("probe_listener", {}),
            ("retained_sender", {}),
            ("fresh_twin", None),
        ],
    )
    def test_listener_dispatch_templates_carry_the_safe_sysctl(
        self, template: str, argument: dict[str, Any] | None
    ) -> None:
        if argument is None:
            argument = _fresh_argument(template)
        security = _pod(template, argument=argument)["spec"]["securityContext"]
        assert security["sysctls"] == [
            {"name": "net.ipv4.ip_unprivileged_port_start", "value": "0"}
        ]

    @pytest.mark.parametrize("template", ["allowed_sender", "spoofing", "kubelet_probe"])
    def test_non_listener_templates_have_no_sysctls(self, template: str) -> None:
        argument: dict[str, Any] = {
            "probe_host": "10.0.0.5",
            "probe_port": 16379,
            "source": "10.0.0.1",
            "destination": "10.0.0.2",
            "repeat": 1,
            "interval_ms": 0,
            "packets": [
                {
                    "src": "10.0.0.1",
                    "addr": "10.0.0.2",
                    "port": 1,
                    "proto": "tcp",
                    "nonce": "a" * 32,
                }
            ],
        }
        security = _pod(template, argument=argument)["spec"]["securityContext"]
        assert "sysctls" not in security

    def test_kubelet_probe_readiness_probe_is_complete(self) -> None:
        pod = _pod(
            "kubelet_probe",
            argument={"probe_host": "10.0.0.9", "probe_port": 16379},
        )
        (container,) = pod["spec"]["containers"]
        assert container["readinessProbe"] == {
            "tcpSocket": {"host": "10.0.0.9", "port": 16379},
            "initialDelaySeconds": 1,
            "periodSeconds": 2,
            "failureThreshold": 60,
        }
        assert container["command"][3] == IDLE_PROGRAM

    def test_port_65535_is_a_valid_kubelet_probe_target(self) -> None:
        pod = _pod(
            "kubelet_probe",
            argument={"probe_host": "10.0.0.9", "probe_port": 65535},
        )
        (container,) = pod["spec"]["containers"]
        assert container["readinessProbe"]["tcpSocket"]["port"] == 65535

    @pytest.mark.parametrize(
        "argument",
        [
            {"probe_host": "10.0.0.9", "probe_port": 65536},
            {"probe_host": "10.0.0.9", "probe_port": "16379"},
            {"probe_host": "10.0.0.9", "probe_port": True},
            {"probe_host": 5, "probe_port": 16379},
            {"probe_host": "Node_A", "probe_port": 16379},
            {"probe_host": "10.0.0.9"},
            {"probe_port": 16379},
        ],
    )
    def test_kubelet_probe_refuses_bad_targets(self, argument: dict[str, Any]) -> None:
        with pytest.raises(ProbeKitRefused):
            _pod("kubelet_probe", argument=argument)


class TestProbePodValidation:
    @pytest.mark.parametrize(
        "field_value",
        [
            {"name": "Probe-1"},
            {"name": "probe_1"},
            {"name": "-probe"},
            {"name": "probe-"},
            {"name": "p" * 64},
            {"namespace": "Probe_A"},
            {"namespace": "p" * 64},
            {"campaign": "C1"},
            {"campaign": ""},
            {"node": ""},
            {"node": "_node"},
            {"node": "n" * 254},
        ],
    )
    def test_name_shapes_are_fenced(self, field_value: dict[str, str]) -> None:
        with pytest.raises(ProbeKitRefused):
            _pod(**field_value)

    @pytest.mark.parametrize(
        "field_value",
        [{"name": "a" * 63}, {"node": "n" * 253}, {"campaign": "a-b9"}],
    )
    def test_name_shape_upper_bounds_are_inclusive(self, field_value: dict[str, str]) -> None:
        # The coroutine-rendered pod accepts the longest legal name, node and campaign.
        pod = _pod(**field_value)
        if "name" in field_value:
            assert pod["metadata"]["name"] == "a" * 63
        if "node" in field_value:
            assert pod["spec"]["nodeName"] == "n" * 253

    @pytest.mark.parametrize("label", [TEMPLATE_LABEL, PROBE_LABEL, CAMPAIGN_LABEL])
    def test_each_kit_label_is_reserved_against_role_labels(self, label: str) -> None:
        with pytest.raises(ProbeKitRefused):
            _pod(role_labels={label: "x"})

    @pytest.mark.parametrize(
        ("template", "argument"),
        [
            ("fresh_twin", {"family": "ipx", "port": 18080}),
            ("fresh_twin", {"family": "ipv4", "port": 42001}),
            ("fresh_twin", {"family": "ipv4"}),
            ("fresh_trigger", {"family": "ipv4", "address": "127.0.0.1"}),
        ],
    )
    def test_fresh_templates_validate_their_argument(
        self, template: str, argument: dict[str, Any]
    ) -> None:
        with pytest.raises(ProbeKitRefused):
            _pod(template, argument=argument)


def _spoof(
    packets: Any = None,
    *,
    source: str = "10.0.0.1",
    destination: str = "10.0.0.2",
    **extra: Any,
) -> dict[str, Any]:
    if packets is None:
        packets = [
            {
                "src": "10.0.0.1",
                "addr": "10.0.0.2",
                "port": 16379,
                "proto": "tcp",
                "nonce": "a" * 32,
            }
        ]
    return probe_pod(
        template="spoofing",
        name="p",
        namespace="probe-a",
        node="n",
        campaign="c1",
        role_labels={},
        argument={
            "source": source,
            "destination": destination,
            "packets": packets,
            "repeat": extra.pop("repeat", 1),
            "interval_ms": extra.pop("interval_ms", 0),
            **extra,
        },
    )


class TestSpoofArgumentFencing:
    def _packet(self, **changes: Any) -> dict[str, Any]:
        packet = {
            "src": "10.0.0.1",
            "addr": "10.0.0.2",
            "port": 16379,
            "proto": "tcp",
            "nonce": "a" * 32,
        }
        packet.update(changes)
        return packet

    @pytest.mark.parametrize("repeat", [1, 5])
    def test_repeat_bounds_are_inclusive(self, repeat: int) -> None:
        assert _spoof(repeat=repeat)["kind"] == "Pod"

    @pytest.mark.parametrize("repeat", [0, 6, True])
    def test_repeat_bounds_are_fenced(self, repeat: Any) -> None:
        with pytest.raises(ProbeKitRefused):
            _spoof(repeat=repeat)

    @pytest.mark.parametrize("interval", [0, 1000])
    def test_interval_bounds_are_inclusive(self, interval: int) -> None:
        assert _spoof(interval_ms=interval)["kind"] == "Pod"

    @pytest.mark.parametrize("interval", [-1, 1001, False])
    def test_interval_bounds_are_fenced(self, interval: Any) -> None:
        with pytest.raises(ProbeKitRefused):
            _spoof(interval_ms=interval)

    @pytest.mark.parametrize("count", [1, 8])
    def test_packet_count_bounds_are_inclusive(self, count: int) -> None:
        assert _spoof([self._packet()] * count)["kind"] == "Pod"

    @pytest.mark.parametrize("count", [0, 9])
    def test_packet_count_bounds_are_fenced(self, count: int) -> None:
        with pytest.raises(ProbeKitRefused):
            _spoof([self._packet()] * count)

    def test_packets_must_be_a_list_not_a_tuple(self) -> None:
        with pytest.raises(ProbeKitRefused):
            _spoof((self._packet(),))

    def test_packet_items_must_be_dicts(self) -> None:
        with pytest.raises(ProbeKitRefused):
            _spoof(["not-a-packet"])

    @pytest.mark.parametrize(
        "changes",
        [
            {"port": 0},
            {"port": 65536},
            {"port": "16379"},
            {"port": True},
            {"proto": "icmp"},
            {"proto": "TCP"},
            {"nonce": "a" * 15},
            {"nonce": "a" * 65},
            {"nonce": "A" * 32},
            {"nonce": 123},
            {"flags": 0x04},
            {"flags": 0x18},  # permitted only when a value, never as a type change
            {"sport": 0},
            {"sport": 65536},
            {"seq": -1},
            {"ack": -1},
            {"seq": True},
        ],
    )
    def test_packet_fields_are_fenced(self, changes: dict[str, Any]) -> None:
        if changes.get("flags") == 0x18:
            # 0x18 alone is a legal flag; prove the fence accepts it and only the
            # neighbouring values are refused.
            assert _spoof([self._packet(**changes)])["kind"] == "Pod"
            with pytest.raises(ProbeKitRefused):
                _spoof([self._packet(flags=0x19)])
            return
        with pytest.raises(ProbeKitRefused):
            _spoof([self._packet(**changes)])

    @pytest.mark.parametrize("sport", [1, 65535])
    def test_sport_bounds_are_inclusive(self, sport: int) -> None:
        assert _spoof([self._packet(sport=sport)])["kind"] == "Pod"

    @pytest.mark.parametrize("field_name", ["seq", "ack"])
    def test_zero_is_a_legal_sequence_or_ack(self, field_name: str) -> None:
        assert _spoof([self._packet(**{field_name: 0})])["kind"] == "Pod"

    def test_minimum_and_maximum_nonce_lengths_are_inclusive(self) -> None:
        for nonce in ("0" * 16, "f" * 64):
            assert _spoof([self._packet(nonce=nonce)])["kind"] == "Pod"

    def test_source_and_destination_compare_as_raw_strings(self) -> None:
        # _ip returns the raw text, so a matching IPv6 spelling passes while a
        # differently spelled but equivalent address is a different string.
        assert (
            _spoof(
                [self._packet(src="2001:DB8::1", addr="2001:DB8::2")],
                source="2001:DB8::1",
                destination="2001:DB8::2",
            )["kind"]
            == "Pod"
        )
        with pytest.raises(ProbeKitRefused):
            _spoof(
                [self._packet(src="2001:db8::1", addr="2001:DB8::2")],
                source="2001:DB8::1",
                destination="2001:DB8::2",
            )

    def test_source_and_destination_are_required_and_distinct(self) -> None:
        with pytest.raises(ProbeKitRefused):
            _spoof(source="10.0.0.2")
        with pytest.raises(ProbeKitRefused):
            probe_pod(
                template="spoofing",
                name="p",
                namespace="probe-a",
                node="n",
                campaign="c1",
                role_labels={},
                argument={"packets": [self._packet()], "repeat": 1, "interval_ms": 0},
            )


class TestListenerParsing:
    def test_ready_defaults_to_false_and_events_are_empty(self) -> None:
        record = parse_listener_log("")
        assert record == ListenerRecord(ready=False, events=(), ticks=())

    def test_ready_flag_is_set(self) -> None:
        record = parse_listener_log(json.dumps({"ev": "ready", "tcp": [], "udp": []}))
        assert record.ready is True
        assert record.events == () and record.ticks == ()

    def test_payload_events_are_parsed_into_the_event_tuple(self) -> None:
        log = json.dumps({"ev": "tcp", "peer": "2001:DB8::1", "port": 5, "nonce": 7, "t": 11})
        record = parse_listener_log(log)
        # peer canonicalized, port and t coerced to int, nonce coerced to str.
        assert record.events == (("tcp", "2001:db8::1", 5, "7", 11),)

    def test_socket_events_carry_state_in_the_detail_slot(self) -> None:
        log = json.dumps({"ev": "sock", "peer": "10.0.0.9", "port": 8, "state": "03", "t": 2})
        record = parse_listener_log(log)
        assert record.events == (("sock", "10.0.0.9", 8, "03", 2),)

    def test_tick_records_sockets_only_when_exactly_true(self) -> None:
        log = "\n".join(
            json.dumps(tick)
            for tick in [
                {"ev": "tick", "sockets": True, "overflow": 4, "t": 1},
                {"ev": "tick", "sockets": 1, "overflow": None, "t": 2},
            ]
        )
        record = parse_listener_log(log)
        assert record.ticks == ((1, True, 4), (2, False, None))

    @pytest.mark.parametrize("overflow", [True, "3", 3.0])
    def test_tick_overflow_must_be_none_or_an_int(self, overflow: Any) -> None:
        log = json.dumps({"ev": "tick", "sockets": True, "overflow": overflow, "t": 1})
        with pytest.raises(ProbeKitRefused):
            parse_listener_log(log)

    def test_non_brace_lines_are_skipped(self) -> None:
        log = "\n".join(["noise", "  {not json}", json.dumps({"ev": "ready"})])
        assert parse_listener_log(log).ready is True

    def test_a_brace_line_that_is_not_json_is_refused(self) -> None:
        with pytest.raises(ProbeKitRefused):
            parse_listener_log("{not json}")

    def test_an_unknown_event_is_refused(self) -> None:
        with pytest.raises(ProbeKitRefused):
            parse_listener_log(json.dumps({"ev": "bogus"}))

    def test_a_non_string_log_is_refused(self) -> None:
        with pytest.raises(ProbeKitRefused):
            parse_listener_log(5)  # type: ignore[arg-type]

    def test_log_cap_boundary_is_inclusive(self) -> None:
        assert parse_listener_log("x" * LOG_CAP).events == ()
        with pytest.raises(ProbeKitRefused):
            parse_listener_log("x" * (LOG_CAP + 1))


class TestWindow:
    def test_boundary_ticks_at_start_and_end_belong_inside(self) -> None:
        record = ListenerRecord(
            ready=True,
            events=(),
            ticks=((10, True, 1), (20, True, 1), (30, True, 1)),
        )
        # Ticks exactly at 10 and 30 are inside, so nothing is left before/after.
        assert record.window(10, 30) == (False, False, False)

    def test_only_the_nearest_before_and_first_after_tick_join_the_span(self) -> None:
        record = ListenerRecord(
            ready=True,
            events=(),
            ticks=((1, False, 9), (5, True, 1), (15, True, 1), (25, True, 1), (35, False, 9)),
        )
        # before[-1] = tick 5 and after[0] = tick 25; the far bad ticks are ignored.
        assert record.window(10, 20) == (True, True, False)

    def test_one_blind_tick_in_the_span_breaks_sampling(self) -> None:
        record = ListenerRecord(
            ready=True, events=(), ticks=((5, True, 1), (15, False, 1), (25, True, 1))
        )
        assert record.window(10, 20) == (False, True, False)

    def test_a_missing_overflow_count_breaks_sampling(self) -> None:
        record = ListenerRecord(
            ready=True, events=(), ticks=((5, True, 1), (15, True, None), (25, True, 1))
        )
        assert record.window(10, 20) == (False, True, False)

    def test_moved_needs_a_change_across_the_whole_span(self) -> None:
        moved = ListenerRecord(
            ready=True, events=(), ticks=((5, True, 1), (15, True, 2), (25, True, 3))
        )
        assert moved.window(10, 20) == (True, True, True)
        steady = ListenerRecord(
            ready=True, events=(), ticks=((5, True, 7), (15, True, 7), (25, True, 7))
        )
        assert steady.window(10, 20) == (True, True, False)

    def test_no_ticks_means_not_covered(self) -> None:
        assert ListenerRecord(ready=False, events=(), ticks=()).window(0, 10) == (
            False,
            False,
            False,
        )


class TestDeliveries:
    def test_window_boundaries_are_inclusive_on_both_ends(self) -> None:
        record = ListenerRecord(
            ready=True,
            events=(
                ("sock", "10.0.0.9", 1, "01", 10),
                ("sock", "10.0.0.9", 1, "01", 20),
                ("sock", "10.0.0.9", 1, "01", 9),
                ("sock", "10.0.0.9", 1, "01", 21),
            ),
            ticks=(),
        )
        assert record.deliveries(nonces=[], peers=["10.0.0.9"], start_ms=10, end_ms=20) == 2

    def test_foreign_nonces_only_suppress_payload_events(self) -> None:
        record = ListenerRecord(
            ready=True,
            events=(
                ("tcp", "10.0.0.9", 1, "other", 15),
                ("sock", "10.0.0.9", 1, "other", 15),
            ),
            ticks=(),
        )
        assert (
            record.deliveries(
                nonces=[],
                peers=["10.0.0.9"],
                start_ms=10,
                end_ms=20,
                foreign_nonces={"other"},
            )
            == 1
        )

    def test_a_wanted_nonce_counts_at_any_time_even_if_also_foreign(self) -> None:
        record = ListenerRecord(
            ready=True,
            events=(("udp", "10.0.0.1", 1, "mine", 999),),
            ticks=(),
        )
        assert (
            record.deliveries(
                nonces=["mine"], peers=[], start_ms=0, end_ms=1, foreign_nonces={"mine"}
            )
            == 1
        )

    def test_payload_event_with_peer_in_window_counts_once(self) -> None:
        record = ListenerRecord(
            ready=True,
            events=(("tcp", "10.0.0.9", 1, "unrelated", 15),),
            ticks=(),
        )
        assert record.deliveries(nonces=[], peers=["10.0.0.9"], start_ms=10, end_ms=20) == 1

    def test_peers_are_canonicalized_before_comparison(self) -> None:
        record = ListenerRecord(
            ready=True,
            events=(("sock", "2001:db8::1", 1, "01", 15),),
            ticks=(),
        )
        assert record.deliveries(nonces=[], peers=["2001:DB8::1"], start_ms=10, end_ms=20) == 1

    def test_a_sock_event_does_not_match_the_nonce_branch(self) -> None:
        record = ListenerRecord(
            ready=True,
            events=(("sock", "10.0.0.9", 1, "nonce-x", 15),),
            ticks=(),
        )
        assert record.deliveries(nonces=["nonce-x"], peers=[], start_ms=0, end_ms=99) == 0


class TestSenderParsing:
    def _doc(self, attempts: list[dict[str, Any]]) -> str:
        return json.dumps({"ev": "result", "start": 100, "end": 200, "attempts": attempts})

    def _attempt(self, **changes: Any) -> dict[str, Any]:
        attempt = {
            "addr": "10.0.0.1",
            "port": 80,
            "proto": "tcp",
            "nonce": "n1",
            "result": "connected",
        }
        attempt.update(changes)
        return attempt

    def test_record_fields_are_parsed_and_coerced(self) -> None:
        log = self._doc([self._attempt(addr="2001:DB8::1", port="80", nonce=5)])
        record = parse_sender_log(log)
        assert record == SenderRecord(
            start_ms=100,
            end_ms=200,
            attempts=(("2001:db8::1", 80, "tcp", "5", "connected"),),
        )

    def test_non_result_documents_are_ignored(self) -> None:
        log = "\n".join([json.dumps({"ev": "progress"}), self._doc([self._attempt()])])
        assert len(parse_sender_log(log).attempts) == 1

    @pytest.mark.parametrize("count", [0, 2])
    def test_exactly_one_result_document_is_required(self, count: int) -> None:
        log = "\n".join(self._doc([]) for _ in range(count))
        with pytest.raises(ProbeKitRefused):
            parse_sender_log(log)

    def test_unknown_result_is_refused(self) -> None:
        with pytest.raises(ProbeKitRefused):
            parse_sender_log(self._doc([self._attempt(result="maybe")]))

    @pytest.mark.parametrize(
        "result", ["connected", "reply", "refused", "timeout", "unreachable", "error"]
    )
    def test_every_known_result_is_accepted(self, result: str) -> None:
        assert parse_sender_log(self._doc([self._attempt(result=result)])).attempts[0][4] == result


class TestSpoofParsing:
    def _log(self, packets: list[Any]) -> str:
        return json.dumps({"ev": "result", "packets": packets, "t": 1})

    def test_packets_are_coerced_to_string_pairs(self) -> None:
        record = parse_spoof_log(self._log([(7, "sent"), ["n", "unsupported_family"]]))
        assert record.packets == (("7", "sent"), ("n", "unsupported_family"))

    @pytest.mark.parametrize("result", ["sent", "unsupported_family", "error:OSError"])
    def test_known_and_error_prefixed_results_are_accepted(self, result: str) -> None:
        assert parse_spoof_log(self._log([("n", result)])).packets == (("n", result),)

    @pytest.mark.parametrize("result", ["bad", "sent ", "errors", "SENT"])
    def test_unknown_results_are_refused(self, result: str) -> None:
        with pytest.raises(ProbeKitRefused):
            parse_spoof_log(self._log([("n", result)]))

    def test_exactly_one_result_document_is_required(self) -> None:
        with pytest.raises(ProbeKitRefused):
            parse_spoof_log("")
        with pytest.raises(ProbeKitRefused):
            parse_spoof_log("\n".join([self._log([]), self._log([])]))

    def test_sent_requires_a_nonempty_record_and_every_packet_sent(self) -> None:
        assert SpoofRecord(packets=()).sent is False
        assert SpoofRecord(packets=(("n", "sent"),)).sent is True
        assert SpoofRecord(packets=(("n", "sent"), ("m", "sent"))).sent is True
        assert SpoofRecord(packets=(("n", "sent"), ("m", "unsupported_family"))).sent is False
        assert SpoofRecord(packets=(("n", "error:OSError"),)).sent is False


class TestRetainedSenderParsing:
    def _log(self, *documents: dict[str, Any]) -> str:
        return "\n".join(json.dumps(document) for document in documents)

    def _result(self, **changes: Any) -> dict[str, Any]:
        result = {
            "ev": "result",
            "connected": True,
            "laddr": "10.0.0.5",
            "lport": 40000,
            "sent": [],
        }
        result.update(changes)
        return result

    def test_full_record_is_parsed(self) -> None:
        log = self._log(
            {"ev": "established", "laddr": "10.0.0.5", "lport": 40000, "t": 50},
            self._result(sent=[["n1", 60, "ok"], [7, "61", "error"]]),
        )
        record = parse_retained_sender_log(log)
        assert record == RetainedSenderRecord(
            connected=True,
            local_address="10.0.0.5",
            local_port=40000,
            established_ms=50,
            sent=(("n1", 60, "ok"), ("7", 61, "error")),
        )

    def test_missing_result_document_is_refused(self) -> None:
        with pytest.raises(ProbeKitRefused):
            parse_retained_sender_log(
                self._log({"ev": "established", "laddr": "10.0.0.5", "lport": 1, "t": 5})
            )

    def test_established_time_is_required_and_last_wins(self) -> None:
        log = self._log(
            {"ev": "established", "t": 10},
            {"ev": "established", "t": 20},
            self._result(),
        )
        assert parse_retained_sender_log(log).established_ms == 20

    def test_established_time_stays_none_without_an_established_document(self) -> None:
        assert parse_retained_sender_log(self._log(self._result())).established_ms is None

    def test_connected_is_true_only_for_the_literal_true(self) -> None:
        assert parse_retained_sender_log(self._log(self._result(connected=1))).connected is False
        assert (
            parse_retained_sender_log(self._log(self._result(connected="yes"))).connected is False
        )

    def test_null_local_fields_stay_none(self) -> None:
        record = parse_retained_sender_log(self._log(self._result(laddr=None, lport=None)))
        assert record.local_address is None and record.local_port is None

    def test_local_address_is_canonicalized(self) -> None:
        record = parse_retained_sender_log(
            self._log(self._result(laddr="2001:DB8::5", lport="40000"))
        )
        assert record.local_address == "2001:db8::5"
        assert record.local_port == 40000

    @pytest.mark.parametrize("outcome", ["ok", "error"])
    def test_known_send_outcomes_are_accepted(self, outcome: str) -> None:
        record = parse_retained_sender_log(self._log(self._result(sent=[["n", 1, outcome]])))
        assert record.sent == (("n", 1, outcome),)

    @pytest.mark.parametrize("outcome", ["sent", "OK", ""])
    def test_unknown_send_outcomes_are_refused(self, outcome: str) -> None:
        with pytest.raises(ProbeKitRefused):
            parse_retained_sender_log(self._log(self._result(sent=[["n", 1, outcome]])))
