"""Mutation tests for ``curie_worker.managed_cni_probe_programs``."""

from __future__ import annotations

import json
from typing import Any

import pytest
from curie_worker.managed_cni_probe_kit import ProbeKitRefused
from curie_worker.managed_cni_probe_programs import (
    _SPOOF_FLAGS,
    CAMPAIGN_LABEL,
    IDLE_PROGRAM,
    LISTENER_PROGRAM,
    LOG_CAP,
    PROBE_LABEL,
    TEMPLATE_LABEL,
    ListenerRecord,
    RetainedSenderRecord,
    SpoofRecord,
    _canonical_ip,
    parse_listener_log,
    parse_retained_sender_log,
    parse_sender_log,
    parse_spoof_log,
    probe_pod,
)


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

    def test_spoof_flags_are_exactly_the_three_rendered(self) -> None:
        assert _SPOOF_FLAGS == frozenset({0x02, 0x10, 0x18})
        assert isinstance(_SPOOF_FLAGS, frozenset)


class TestIpHelpers:
    def test_canonical_ip_refuses_non_strings_and_invalid_addresses(self) -> None:
        with pytest.raises(ProbeKitRefused):
            _canonical_ip(10)
        with pytest.raises(ProbeKitRefused):
            _canonical_ip("nope")


class TestProbePodRendering:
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

    @pytest.mark.parametrize("template", ["spoofing"])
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
            {"probe_host": "10.0.0.9"},
        ],
    )
    def test_kubelet_probe_refuses_bad_targets(self, argument: dict[str, Any]) -> None:
        with pytest.raises(ProbeKitRefused):
            _pod("kubelet_probe", argument=argument)


class TestProbePodValidation:
    @pytest.mark.parametrize(
        "field_value",
        [{"name": "Probe-1"}],
    )
    def test_name_shapes_are_fenced(self, field_value: dict[str, str]) -> None:
        with pytest.raises(ProbeKitRefused):
            _pod(**field_value)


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

    @pytest.mark.parametrize("repeat", [0])
    def test_repeat_bounds_are_fenced(self, repeat: Any) -> None:
        with pytest.raises(ProbeKitRefused):
            _spoof(repeat=repeat)

    @pytest.mark.parametrize("interval", [1000])
    def test_interval_bounds_are_inclusive(self, interval: int) -> None:
        assert _spoof(interval_ms=interval)["kind"] == "Pod"

    @pytest.mark.parametrize("interval", [-1, 1001])
    def test_interval_bounds_are_fenced(self, interval: Any) -> None:
        with pytest.raises(ProbeKitRefused):
            _spoof(interval_ms=interval)

    @pytest.mark.parametrize("count", [8])
    def test_packet_count_bounds_are_inclusive(self, count: int) -> None:
        assert _spoof([self._packet()] * count)["kind"] == "Pod"

    @pytest.mark.parametrize(
        "changes",
        [{"port": 65536}, {"flags": 0x18}, {"sport": 0}, {"sport": 65536}, {"seq": -1}],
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

    @pytest.mark.parametrize("field_name", ["ack"])
    def test_zero_is_a_legal_sequence_or_ack(self, field_name: str) -> None:
        assert _spoof([self._packet(**{field_name: 0})])["kind"] == "Pod"


class TestListenerParsing:
    def test_ready_defaults_to_false_and_events_are_empty(self) -> None:
        record = parse_listener_log("")
        assert record == ListenerRecord(ready=False, events=(), ticks=())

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

    def test_non_brace_lines_are_skipped(self) -> None:
        log = "\n".join(["noise", "  {not json}", json.dumps({"ev": "ready"})])
        assert parse_listener_log(log).ready is True

    def test_a_brace_line_that_is_not_json_is_refused(self) -> None:
        with pytest.raises(ProbeKitRefused):
            parse_listener_log("{not json}")

    def test_an_unknown_event_is_refused(self) -> None:
        with pytest.raises(ProbeKitRefused):
            parse_listener_log(json.dumps({"ev": "bogus"}))

    def test_log_cap_boundary_is_inclusive(self) -> None:
        assert parse_listener_log("x" * LOG_CAP).events == ()
        with pytest.raises(ProbeKitRefused):
            parse_listener_log("x" * (LOG_CAP + 1))


class TestWindow:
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

    def test_non_result_documents_are_ignored(self) -> None:
        log = "\n".join([json.dumps({"ev": "progress"}), self._doc([self._attempt()])])
        assert len(parse_sender_log(log).attempts) == 1

    @pytest.mark.parametrize("count", [2])
    def test_exactly_one_result_document_is_required(self, count: int) -> None:
        log = "\n".join(self._doc([]) for _ in range(count))
        with pytest.raises(ProbeKitRefused):
            parse_sender_log(log)


class TestSpoofParsing:
    def _log(self, packets: list[Any]) -> str:
        return json.dumps({"ev": "result", "packets": packets, "t": 1})

    @pytest.mark.parametrize("result", ["error:OSError"])
    def test_known_and_error_prefixed_results_are_accepted(self, result: str) -> None:
        assert parse_spoof_log(self._log([("n", result)])).packets == (("n", result),)

    @pytest.mark.parametrize("result", ["errors", "SENT"])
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

    def test_connected_is_true_only_for_the_literal_true(self) -> None:
        assert parse_retained_sender_log(self._log(self._result(connected=1))).connected is False
        assert (
            parse_retained_sender_log(self._log(self._result(connected="yes"))).connected is False
        )
