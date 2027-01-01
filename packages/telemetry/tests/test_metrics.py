"""Manifest backed metrics reject drift and stay bounded under real turn load."""

from __future__ import annotations

import io
import json
import re
import subprocess
import tarfile
import time
import urllib.request
from collections.abc import Iterator
from pathlib import Path
from typing import Any
from uuid import uuid4

import anyio
import pytest
from aci_protocol import Event
from curie_runner import RunTracer, SideEffectClassifier
from curie_runner.fake import FakeModelSession
from curie_runner.session import SessionRunner
from curie_telemetry import build_resource, configure_meter_provider, record_metric
from curie_telemetry.metrics import declared_metric_manifest, reset_bounded_labels
from opentelemetry import context as otel_context
from opentelemetry import trace
from opentelemetry.exporter.otlp.proto.http.metric_exporter import OTLPMetricExporter
from opentelemetry.sdk.metrics import MeterProvider
from opentelemetry.sdk.metrics.export import (
    Gauge,
    InMemoryMetricReader,
    PeriodicExportingMetricReader,
    Sum,
)
from opentelemetry.trace import (
    NonRecordingSpan,
    SpanContext,
    TraceFlags,
    TraceState,
)

_PACKAGE_ROOT = Path(__file__).parent.parent
_MANIFEST = _PACKAGE_ROOT / "schema" / "metrics.json"
_COLLECTOR_IMAGE = "otel/opentelemetry-collector-contrib:0.119.0"
_PROMETHEUS_HISTORY_METRIC = "curie_history_persistence_failure_total"
_RECONCILER_STEPS = [
    "release_lost_ci_turns",
    "settle_publications",
    "expire_waiting",
    "release_provider_gates",
    "request_deadline_cancellations",
    "request_owner_lost_cancellations",
    "publish_terminate_wakes",
    "settle_overdue_cancellations",
    "redrive_question_rounds",
    "readmit_pending",
    "redrive_steering",
    "drain_answer_retries",
    "deliver_decision_comments",
    "reconcile_missed_labels",
    "poll_trackers",
    "sync_status_comments",
    "redispatch_lapsed_acquisitions",
    "reconcile_base_transitions",
    "publish_execute_wakes",
]
_RECONCILER_FAILURE_METRIC = "curie.work_item.reconciler.step.failure"
_RECONCILER_CONSECUTIVE_METRIC = "curie.work_item.reconciler.step.consecutive_failures"


def _read(path: Path) -> dict[str, Any]:
    return json.loads(path.read_text())


def _docker(
    *args: str,
    timeout: float = 30,
    check: bool = True,
    input_data: bytes | None = None,
) -> subprocess.CompletedProcess[str]:
    try:
        result = subprocess.run(
            ["docker", *args],
            capture_output=True,
            input=input_data,
            timeout=timeout,
            check=False,
        )
    except FileNotFoundError as exc:
        raise AssertionError("docker is required for the Collector translation proof") from exc
    except subprocess.TimeoutExpired as exc:
        raise AssertionError(f"docker {' '.join(args)} exceeded {timeout} seconds") from exc
    completed = subprocess.CompletedProcess(
        result.args,
        result.returncode,
        result.stdout.decode(errors="replace"),
        result.stderr.decode(errors="replace"),
    )
    if check:
        assert completed.returncode == 0, completed.stderr or completed.stdout
    return completed


def _published_port(container_id: str, container_port: int) -> int:
    mappings = _docker("port", container_id, f"{container_port}/tcp").stdout.splitlines()
    assert len(mappings) == 1, mappings
    host, separator, port = mappings[0].rpartition(":")
    assert separator and host == "127.0.0.1", mappings[0]
    return int(port)


def _history_prometheus_values(payload: str) -> tuple[set[str], dict[str, float]]:
    history_names = set(re.findall(r"\bcurie_history_[a-zA-Z0-9_:]+", payload))
    assert history_names <= {_PROMETHEUS_HISTORY_METRIC}, history_names

    values: dict[str, float] = {}
    prefix = f"{_PROMETHEUS_HISTORY_METRIC}{{"
    for line in payload.splitlines():
        if not line.startswith(prefix):
            continue
        sample, raw_value, *_ = line.split()
        raw_labels = sample[len(prefix) : -1]
        labels = {
            key: json.loads(f'"{value}"')
            for key, value in re.findall(
                r'([a-zA-Z_][a-zA-Z0-9_]*)="((?:\\.|[^"\\])*)"', raw_labels
            )
        }
        assert labels.get("service_name") == "curie-api", labels
        assert labels.get("source") == "state-api", labels
        assert labels.get("outcome") == "capacity", labels
        limit = labels.get("limit")
        assert limit is not None and limit in {"value", "namespace"}, labels
        assert limit not in values, labels
        values[limit] = float(raw_value)
    return history_names, values


def _wait_for_history_prometheus_values(
    url: str,
    container_id: str,
    expected: dict[str, float],
    *,
    timeout: float = 20,
) -> str:
    deadline = time.monotonic() + timeout
    last_error = "not attempted"
    last_payload = ""
    while time.monotonic() < deadline:
        try:
            with urllib.request.urlopen(url, timeout=2) as response:  # noqa: S310
                last_payload = response.read().decode()
            _, values = _history_prometheus_values(last_payload)
            if values == expected:
                return last_payload
            last_error = f"last values were {values!r}"
        except OSError as exc:
            last_error = str(exc)
        time.sleep(0.2)
    logs = _docker("logs", container_id, timeout=10, check=False)
    raise AssertionError(
        f"Collector did not expose {expected!r}: {last_error}\n"
        f"{logs.stdout}{logs.stderr}\n{last_payload}"
    )


@pytest.fixture(scope="module")
def metrics() -> Iterator[tuple[MeterProvider, InMemoryMetricReader]]:
    reader = InMemoryMetricReader()
    provider = MeterProvider(
        metric_readers=[reader],
        resource=build_resource(
            "curie-runner",
            service_version="0.7.0",
            service_instance_id="acme-runner-cardinality",
            deployment_environment="test",
        ),
    )
    configure_meter_provider(provider)
    configure_meter_provider(provider)
    yield provider, reader
    provider.shutdown()


def test_committed_manifest_matches_code_declarations() -> None:
    assert _read(_MANIFEST) == declared_metric_manifest()


def test_every_metric_declares_a_finite_cardinality_contract() -> None:
    manifest = _read(_MANIFEST)
    assert manifest["metrics"], "the manifest must declare at least one instrument"

    for name, definition in manifest["metrics"].items():
        assert definition["type"] in {"counter", "up_down_counter", "histogram", "gauge"}
        assert isinstance(definition["unit"], str) and definition["unit"]
        assert isinstance(definition["description"], str) and definition["description"]
        assert isinstance(definition["monotonic"], bool)
        attributes = definition["attributes"]
        calculated_bound = 1
        for key, domain in attributes.items():
            assert isinstance(key, str) and key
            if isinstance(domain, dict):
                assert domain["kind"] == "bounded"
                assert isinstance(domain["ceiling"], int) and domain["ceiling"] >= 1
                reserved = domain["reserved"]
                assert isinstance(reserved, list) and reserved
                assert len(reserved) == len(set(reserved))
                assert domain["overflow"] in reserved
                assert isinstance(domain.get("pattern"), str) and domain["pattern"]
                calculated_bound *= domain["ceiling"] + len(reserved)
            else:
                assert isinstance(domain, list) and domain
                assert len(domain) == len(set(domain))
                calculated_bound *= len(domain)
        assert definition["cardinality_bound"] == calculated_bound, name


def test_schedule_fire_counter_has_closed_run_outcome_and_trigger_domains() -> None:
    definition = _read(_MANIFEST)["metrics"]["curie.schedule.fire"]
    assert definition["type"] == "counter"
    assert definition["monotonic"] is True
    domains = definition["attributes"]
    assert domains["service.name"] == ["curie-worker"]
    assert set(domains["outcome"]) == {
        "ran",
        "deferred",
        "skipped",
        "blocked",
        "reclaimed",
        "failed",
    }
    assert set(domains["trigger"]) == {"cron", "bind", "webhook", "test"}
    assert set(domains) == {"service.name", "outcome", "trigger"}
    assert definition["cardinality_bound"] == len(domains["outcome"]) * 4


@pytest.mark.parametrize(
    "extra",
    [
        {"agent.id": "agent-example"},
        {"name": "nightly"},
        {"slot_utc": "2026-09-22T03:00:00Z"},
        {"outcome": "admitted"},
        {"trigger": "other"},
    ],
)
def test_schedule_fire_rejects_identity_and_uncommitted_labels(
    metrics: tuple[MeterProvider, InMemoryMetricReader],
    extra: dict[str, str],
) -> None:
    del metrics
    attributes = {
        "service.name": "curie-worker",
        "outcome": "ran",
        "trigger": "cron",
        **extra,
    }
    with pytest.raises(ValueError, match="undeclared attribute|outside its declared domain"):
        record_metric("curie.schedule.fire", attributes=attributes)


def test_sandbox_inventory_uses_one_aggregate_series_per_instrument() -> None:
    manifest = _read(_MANIFEST)["metrics"]
    expected_attributes = {
        "service.name": ["curie-worker"],
        "operation": ["observe"],
        "outcome": ["observed"],
    }
    for name in ("curie.sandbox.active", "curie.sandbox.suspended"):
        assert manifest[name]["attributes"] == expected_attributes
        assert manifest[name]["cardinality_bound"] == 1


def test_approval_pending_inventory_has_bounded_agent_series() -> None:
    manifest = _read(_MANIFEST)["metrics"]
    expected_attributes = {
        "service.name": ["curie-api"],
        "operation": ["observe"],
        "outcome": ["pending"],
    }
    agent_domain = manifest["curie.agent.turn.completed"]["attributes"]["agent"]
    for name in ("curie.approval.pending", "curie.approval.pending.age"):
        assert manifest[name]["attributes"] == {**expected_attributes, "agent": agent_domain}
        assert manifest[name]["cardinality_bound"] == 34


def test_completion_outbox_inventory_is_bounded_and_has_no_identity_labels() -> None:
    manifest = _read(_MANIFEST)["metrics"]
    count_attributes = {
        "service.name": ["curie-worker"],
        "operation": ["observe"],
        "outcome": ["inflight", "retry", "terminal"],
    }
    age_attributes = {
        "service.name": ["curie-worker"],
        "operation": ["observe"],
        "outcome": ["retry"],
    }
    assert manifest["curie.completion.outbox"]["attributes"] == count_attributes
    assert manifest["curie.completion.outbox"]["cardinality_bound"] == 3
    assert manifest["curie.completion.outbox.age"]["attributes"] == age_attributes
    assert manifest["curie.completion.outbox.age"]["cardinality_bound"] == 1
    for name in ("curie.completion.outbox", "curie.completion.outbox.age"):
        for key in manifest[name]["attributes"]:
            assert key not in {"event_id", "session", "run", "thread", "conversation_id"}


def test_slack_socket_identities_has_one_series_per_state_and_no_identity_label() -> None:
    """Two series per dispatcher, so ``connected < configured`` is one comparison.

    Which identity is down stays in the dispatcher's own log; this gauge
    carries no identity. The delivery counters below are where a bounded
    identity dimension lives (#4960).
    """
    definition = _read(_MANIFEST)["metrics"]["curie.slack.socket.identities"]
    assert definition["type"] == "gauge"
    assert definition["attributes"] == {
        "service.name": ["curie-dispatcher"],
        "state": ["configured", "connected"],
    }
    assert definition["cardinality_bound"] == 2


_SLACK_IDENTITY_DIMENSION = {
    "kind": "bounded",
    "ceiling": 16,
    "reserved": ["other"],
    "overflow": "other",
    "pattern": r"^[a-z0-9]+(-[a-z0-9]+)*$",
}


def test_slack_socket_envelopes_counts_frames_by_bounded_identity_and_type() -> None:
    """Every frame Slack hands an identity's client, by Socket Mode type (#4960).

    The identity is bounded like ``connector``: 16 slugs, then ``other``. Red on
    an unbounded identity, a type value renamed or dropped, or a non-monotonic
    instrument; an alert compares one identity's ``events_api`` rate with its
    canary count.
    """
    definition = _read(_MANIFEST)["metrics"]["curie.slack.socket.envelopes"]
    assert definition == {
        "type": "counter",
        "unit": "{envelope}",
        "description": "Socket Mode frames Slack delivered, by Slack identity and frame type.",
        "monotonic": True,
        "attributes": {
            "service.name": ["curie-dispatcher"],
            "slack_identity": _SLACK_IDENTITY_DIMENSION,
            "type": ["hello", "disconnect", "events_api", "interactive", "slash_commands", "other"],
        },
        "cardinality_bound": 17 * 6,
    }


def test_slack_delivery_canary_counts_handled_canary_mentions_by_identity() -> None:
    definition = _read(_MANIFEST)["metrics"]["curie.slack.delivery_canary"]
    assert definition == {
        "type": "counter",
        "unit": "{mention}",
        "description": "Delivery-canary mentions the dispatcher handled, by Slack identity.",
        "monotonic": True,
        "attributes": {
            "service.name": ["curie-dispatcher"],
            "slack_identity": _SLACK_IDENTITY_DIMENSION,
        },
        "cardinality_bound": 17,
    }


def test_slack_identity_past_the_ceiling_or_not_a_slug_shares_other(
    metrics: tuple[MeterProvider, InMemoryMetricReader],
) -> None:
    provider, reader = metrics
    reset_bounded_labels()
    names = [f"bot-{index}" for index in range(17)] + ["Not A Slug"]
    for name in names:
        record_metric(
            "curie.slack.delivery_canary",
            attributes={"service.name": "curie-dispatcher", "slack_identity": name},
        )
    assert provider.force_flush(timeout_millis=5000)
    seen: dict[str, float] = {}
    data = reader.get_metrics_data()
    assert data is not None
    for resource_metrics in data.resource_metrics:
        for scope_metrics in resource_metrics.scope_metrics:
            for metric in scope_metrics.metrics:
                if metric.name == "curie.slack.delivery_canary":
                    for point in metric.data.data_points:
                        name = str(dict(point.attributes or {})["slack_identity"])
                        seen[name] = float(point.value)
    reset_bounded_labels()
    assert seen == {**{f"bot-{index}": 1.0 for index in range(16)}, "other": 2.0}


def test_last_success_age_has_one_series_across_failure_and_recovery(
    metrics: tuple[MeterProvider, InMemoryMetricReader],
) -> None:
    provider, reader = metrics
    attributes = {
        "service.name": "curie-api",
        "operation": "commit-poller",
        "role": "background",
    }
    for age in (0.0, 7.0, 0.0):
        record_metric("curie.background.last_success.age", age, attributes=attributes)
    assert provider.force_flush(timeout_millis=5000)

    data = reader.get_metrics_data()
    assert data is not None
    matching = []
    for resource_metrics in data.resource_metrics:
        for scope_metrics in resource_metrics.scope_metrics:
            for metric in scope_metrics.metrics:
                if metric.name == "curie.background.last_success.age":
                    matching.extend(
                        point
                        for point in metric.data.data_points
                        if dict(point.attributes) == attributes
                    )
    assert len(matching) == 1
    assert matching[0].value == 0.0
    assert "outcome" not in matching[0].attributes


def test_retry_metrics_separate_bounded_retry_causes(
    metrics: tuple[MeterProvider, InMemoryMetricReader],
) -> None:
    del metrics
    manifest = _read(_MANIFEST)["metrics"]
    queue = manifest["curie.queue.retry"]
    assert queue["attributes"] == {
        "service.name": ["curie-worker"],
        "source": ["worker", "eval"],
        "retry_class": [
            "redelivery",
            "rate-limit",
            "runner-error",
            "runner-timeout",
            "workspace-error",
            "sandbox-terminated",
            "sandbox-capacity",
            "model-unreachable",
        ],
    }
    assert queue["cardinality_bound"] == 16
    record_metric(
        "curie.queue.retry",
        attributes={
            "service.name": "curie-worker",
            "source": "worker",
            "retry_class": "sandbox-terminated",
        },
    )
    reply = manifest["curie.reply.retry"]
    assert reply["attributes"] == {
        "service.name": ["curie-worker"],
        "operation": ["update", "post"],
        "role": ["client"],
        "retry_class": ["block-fallback", "rate-limit", "transport-fallback"],
    }
    assert reply["cardinality_bound"] == 6


def test_side_effect_halt_is_a_distinct_terminal_turn_class() -> None:
    manifest = _read(_MANIFEST)["metrics"]
    for name in ("curie.turn.completed", "curie.turn.duration"):
        assert "side_effect_halted" in manifest[name]["attributes"]["outcome"]


def test_history_resume_cache_read_is_declared_and_rejects_unbounded_attributes(
    metrics: tuple[MeterProvider, InMemoryMetricReader],
) -> None:
    del metrics
    attributes = {
        "service.name": "curie-runner",
        "source": "runner",
        "cache_hit": "true",
    }
    record_metric("curie.history.resume.cache_read", 321, attributes=attributes)

    with pytest.raises(ValueError, match="undeclared attribute"):
        record_metric(
            "curie.history.resume.cache_read",
            321,
            attributes={**attributes, "session.id": "session-example"},
        )


def test_history_persistence_failure_is_exactly_two_closed_series(
    metrics: tuple[MeterProvider, InMemoryMetricReader],
) -> None:
    provider, reader = metrics
    manifest = _read(_MANIFEST)["metrics"]["curie.history.persistence.failure"]
    assert manifest == {
        "type": "counter",
        "unit": "{failure}",
        "description": "Transcript persistence failures caused by state capacity limits.",
        "monotonic": True,
        "attributes": {
            "service.name": ["curie-api"],
            "source": ["state-api"],
            "outcome": ["capacity"],
            "limit": ["value", "namespace"],
        },
        "cardinality_bound": 2,
    }

    for limit in ("value", "namespace"):
        record_metric(
            "curie.history.persistence.failure",
            attributes={
                "service.name": "curie-api",
                "source": "state-api",
                "outcome": "capacity",
                "limit": limit,
            },
        )
    assert provider.force_flush(timeout_millis=5000)
    series = _exported_series(reader)["curie.history.persistence.failure"]
    assert series == {
        tuple(
            sorted(
                {
                    "service.name": "curie-api",
                    "source": "state-api",
                    "outcome": "capacity",
                    "limit": limit,
                }.items()
            )
        )
        for limit in ("value", "namespace")
    }


def test_history_persistence_failure_exports_exact_prometheus_series(
    metrics: tuple[MeterProvider, InMemoryMetricReader],
    tmp_path: Path,
) -> None:
    module_provider, _ = metrics
    config = tmp_path / "collector.yaml"
    config.write_text(
        """receivers:
  otlp:
    protocols:
      http:
        endpoint: 0.0.0.0:4318
exporters:
  prometheus:
    endpoint: 0.0.0.0:8889
    resource_to_telemetry_conversion:
      enabled: true
service:
  telemetry:
    logs:
      level: error
    metrics:
      level: none
  pipelines:
    metrics:
      receivers: [otlp]
      exporters: [prometheus]
""",
        encoding="utf-8",
    )

    container_id: str | None = None
    provider: MeterProvider | None = None
    collector_name = f"curie-test-history-collector-{uuid4().hex}"
    collector_image = f"{collector_name}:fixture"

    try:
        with io.BytesIO() as context:
            with tarfile.open(fileobj=context, mode="w") as archive:
                dockerfile = (
                    f"FROM {_COLLECTOR_IMAGE}\n"
                    "COPY collector.yaml /etc/otel/collector-config.yaml\n"
                ).encode()
                entry = tarfile.TarInfo("Dockerfile")
                entry.size = len(dockerfile)
                entry.mode = 0o644
                archive.addfile(entry, io.BytesIO(dockerfile))
                config_bytes = config.read_bytes()
                entry = tarfile.TarInfo("collector.yaml")
                entry.size = len(config_bytes)
                entry.mode = 0o644
                archive.addfile(entry, io.BytesIO(config_bytes))
            _docker(
                "build", "--tag", collector_image, "-", input_data=context.getvalue(), timeout=120
            )
        created = _docker(
            "create",
            "--pull=never",
            "--name",
            collector_name,
            "--label",
            f"curie.test.owner={collector_name}",
            "--publish",
            "127.0.0.1::4318",
            "--publish",
            "127.0.0.1::8889",
            collector_image,
            "--config=/etc/otel/collector-config.yaml",
        )
        container_id = created.stdout.strip()
        assert re.fullmatch(r"[0-9a-f]{64}", container_id), created.stdout
        _docker("start", container_id)
        otlp_port = _published_port(container_id, 4318)
        prometheus_port = _published_port(container_id, 8889)
        prometheus_url = f"http://127.0.0.1:{prometheus_port}/metrics"
        _wait_for_history_prometheus_values(prometheus_url, container_id, {})

        reader = PeriodicExportingMetricReader(
            OTLPMetricExporter(
                endpoint=f"http://127.0.0.1:{otlp_port}/v1/metrics",
                timeout=5,
            ),
            export_interval_millis=60_000,
            export_timeout_millis=5_000,
        )
        provider = MeterProvider(
            metric_readers=[reader],
            resource=build_resource(
                "curie-api",
                service_version="0.7.0",
                service_instance_id="acme-api-prometheus-name",
                deployment_environment="test",
            ),
            shutdown_on_exit=False,
        )
        configure_meter_provider(provider)
        attributes = {
            "service.name": "curie-api",
            "source": "state-api",
            "outcome": "capacity",
        }
        for limit in ("value", "namespace"):
            record_metric(
                "curie.history.persistence.failure",
                0,
                attributes={**attributes, "limit": limit},
            )
        assert provider.force_flush(timeout_millis=10_000)
        initial = _wait_for_history_prometheus_values(
            prometheus_url,
            container_id,
            {"value": 0.0, "namespace": 0.0},
        )
        names, values = _history_prometheus_values(initial)
        assert names == {_PROMETHEUS_HISTORY_METRIC}
        assert values == {"value": 0.0, "namespace": 0.0}

        for limit, increment in (("value", 4), ("namespace", 2)):
            record_metric(
                "curie.history.persistence.failure",
                increment,
                attributes={**attributes, "limit": limit},
            )
        assert provider.force_flush(timeout_millis=10_000)
        incremented = _wait_for_history_prometheus_values(
            prometheus_url,
            container_id,
            {"value": 4.0, "namespace": 2.0},
        )
        names, values = _history_prometheus_values(incremented)
        assert names == {_PROMETHEUS_HISTORY_METRIC}
        assert values == {"value": 4.0, "namespace": 2.0}
    finally:
        try:
            if provider is not None:
                provider.shutdown(timeout_millis=5_000)
        finally:
            try:
                configure_meter_provider(module_provider)
            finally:
                try:
                    inspected = _docker("container", "inspect", collector_name, check=False)
                    if inspected.returncode == 0:
                        identity = json.loads(inspected.stdout)[0]
                        assert identity["Config"]["Labels"]["curie.test.owner"] == collector_name
                        removed = _docker("rm", "--force", identity["Id"], check=False)
                        assert removed.returncode == 0, removed.stderr or removed.stdout
                finally:
                    if _docker("image", "inspect", collector_image, check=False).returncode == 0:
                        _docker("image", "rm", collector_image)


@pytest.mark.parametrize(
    ("attributes", "match"),
    [
        ({"agent.id": "agent-example"}, "undeclared attribute"),
        ({"exception": "ValueError"}, "undeclared attribute"),
        ({"url": "https://example.com/private"}, "undeclared attribute"),
        ({"status_text": "payload too large"}, "undeclared attribute"),
        ({"outcome": "failure"}, "outside its declared domain"),
        ({"limit": "thread"}, "outside its declared domain"),
    ],
)
def test_history_persistence_failure_rejects_unbounded_labels(
    metrics: tuple[MeterProvider, InMemoryMetricReader],
    attributes: dict[str, str],
    match: str,
) -> None:
    del metrics
    expected = {
        "service.name": "curie-api",
        "source": "state-api",
        "outcome": "capacity",
        "limit": "value",
    }
    expected.update(attributes)
    with pytest.raises(ValueError, match=match):
        record_metric("curie.history.persistence.failure", attributes=expected)


def test_deadline_halted_is_a_declared_terminal_turn_outcome(
    metrics: tuple[MeterProvider, InMemoryMetricReader],
) -> None:
    """#2278: the worker lifecycle emits deadline_halted; the shared validator
    must accept it on both turn-completion instruments.

    Mocking telemetry is not enough: this calls the real ``record_metric``
    allowlist. Red on omitting the value from ``_TURN_OUTCOMES``.
    """
    del metrics
    attributes = {
        "service.name": "curie-worker",
        "source": "worker",
        "outcome": "deadline_halted",
    }
    record_metric("curie.turn.completed", attributes=attributes)
    record_metric("curie.turn.duration", 1.5, attributes={**attributes, "agent": "unbound"})
    manifest = _read(_MANIFEST)["metrics"]
    for name in ("curie.turn.completed", "curie.turn.duration"):
        outcomes = manifest[name]["attributes"]["outcome"]
        assert "deadline_halted" in outcomes
        for sibling in ("budget_halted", "interrupted", "side_effect_halted"):
            assert sibling in outcomes
        assert "capacity_wait_expired" in outcomes
        assert "fenced_out" not in outcomes
        expected_bound = 240 * (34 if name == "curie.turn.duration" else 1)
        assert manifest[name]["cardinality_bound"] == expected_bound


def test_deploy_notice_suppressed_is_two_closed_series() -> None:
    """Withheld git-flow notices are counted by reason, never by repository."""

    definition = _read(_MANIFEST)["metrics"]["curie.deploy_notice.suppressed"]
    assert definition["type"] == "counter"
    assert definition["unit"] == "{outcome}"
    assert definition["monotonic"] is True
    assert definition["attributes"] == {
        "service.name": ["curie-api"],
        "reason": ["no_nonprod_recipient", "rate_limited"],
    }
    assert definition["cardinality_bound"] == 2


def test_deploy_notice_suppressed_rejects_a_repository_label_by_execution(
    metrics: tuple[MeterProvider, InMemoryMetricReader],
) -> None:
    del metrics
    record_metric(
        "curie.deploy_notice.suppressed",
        attributes={"service.name": "curie-api", "reason": "rate_limited"},
    )
    with pytest.raises(ValueError, match="undeclared attribute"):
        record_metric(
            "curie.deploy_notice.suppressed",
            attributes={
                "service.name": "curie-api",
                "reason": "rate_limited",
                "repository": "acme-corp/acme-bot",
            },
        )


def test_supervised_restart_metric_declares_closed_operation_domain() -> None:
    manifest = _read(_MANIFEST)["metrics"]
    definition = manifest["curie.worker.supervised.restart"]
    assert definition["type"] == "counter"
    assert definition["unit"] == "{restart}"
    assert definition["description"] == "In-process supervised worker task restarts."
    assert definition["monotonic"] is True
    assert definition["attributes"] == {
        "service.name": ["curie-worker"],
        "operation": [
            "runs",
            "killswitch",
            "evals",
            "heartbeat",
            "connectors",
            "publications",
            "e2e-reaper",
            "other",
        ],
        "outcome": ["restart", "give_up"],
    }
    assert definition["cardinality_bound"] == 16


def test_reconciler_step_metrics_declare_only_the_api_and_known_steps() -> None:
    manifest = _read(_MANIFEST)["metrics"]
    for name, instrument_type, monotonic in (
        (_RECONCILER_FAILURE_METRIC, "counter", True),
        (_RECONCILER_CONSECUTIVE_METRIC, "gauge", False),
    ):
        definition = manifest[name]
        assert definition["type"] == instrument_type
        assert definition["monotonic"] is monotonic
        assert definition["attributes"] == {
            "service.name": ["curie-api"],
            "step": _RECONCILER_STEPS,
        }
        assert definition["cardinality_bound"] == len(_RECONCILER_STEPS)


def test_reconciler_step_metrics_export_failures_and_a_resettable_gauge(
    metrics: tuple[MeterProvider, InMemoryMetricReader],
) -> None:
    _provider, reader = metrics

    # Observed with OpenTelemetry SDK 1.44.0 in the real driver run:
    # InMemoryMetricReader returned Sum for a counter and Gauge for a synchronous
    # gauge. A second collection omitted the gauge without a fresh set, so each
    # observation uses one snapshot. The corrected run passed all 78 tests.
    def exported_values() -> dict[str, dict[str, float]]:
        data = reader.get_metrics_data()
        assert data is not None
        values: dict[str, dict[str, float]] = {}
        for resource_metrics in data.resource_metrics:
            for scope_metrics in resource_metrics.scope_metrics:
                for metric in scope_metrics.metrics:
                    if metric.name not in (
                        _RECONCILER_FAILURE_METRIC,
                        _RECONCILER_CONSECUTIVE_METRIC,
                    ):
                        continue
                    if metric.name == _RECONCILER_FAILURE_METRIC:
                        assert isinstance(metric.data, Sum)
                        assert metric.data.is_monotonic is True
                    else:
                        assert isinstance(metric.data, Gauge)
                    points = values.setdefault(metric.name, {})
                    for point in metric.data.data_points:
                        attributes = dict(point.attributes)
                        assert set(attributes) == {"service.name", "step"}
                        assert attributes["service.name"] == "curie-api"
                        assert attributes["step"] not in points
                        points[attributes["step"]] = point.value
        return values

    for count in (1, 2):
        for step in _RECONCILER_STEPS:
            attributes = {"service.name": "curie-api", "step": step}
            record_metric(_RECONCILER_FAILURE_METRIC, attributes=attributes)
            record_metric(_RECONCILER_CONSECUTIVE_METRIC, count, attributes=attributes)
        expected = {step: count for step in _RECONCILER_STEPS}
        assert exported_values() == {
            _RECONCILER_FAILURE_METRIC: expected,
            _RECONCILER_CONSECUTIVE_METRIC: expected,
        }

    for step in _RECONCILER_STEPS:
        record_metric(
            _RECONCILER_CONSECUTIVE_METRIC,
            0,
            attributes={"service.name": "curie-api", "step": step},
        )
    assert exported_values() == {
        _RECONCILER_FAILURE_METRIC: dict.fromkeys(_RECONCILER_STEPS, 2),
        _RECONCILER_CONSECUTIVE_METRIC: dict.fromkeys(_RECONCILER_STEPS, 0),
    }


@pytest.mark.parametrize(
    "metric_name", (_RECONCILER_FAILURE_METRIC, _RECONCILER_CONSECUTIVE_METRIC)
)
@pytest.mark.parametrize(
    ("overrides", "match"),
    [
        ({"service.name": "curie-worker"}, "outside its declared domain"),
        ({"step": "_sync_status_comments"}, "outside its declared domain"),
        ({"step": "acme-request-1"}, "outside its declared domain"),
        ({"request_id": "acme-request-1"}, "undeclared attribute"),
    ],
)
def test_reconciler_step_metrics_reject_unbounded_or_undeclared_labels(
    metrics: tuple[MeterProvider, InMemoryMetricReader],
    metric_name: str,
    overrides: dict[str, str],
    match: str,
) -> None:
    del metrics
    attributes = {"service.name": "curie-api", "step": "sync_status_comments"}
    attributes.update(overrides)
    with pytest.raises(ValueError, match=match):
        record_metric(metric_name, attributes=attributes)


def test_tool_result_counts_calls_by_origin_and_outcome_only() -> None:
    """The runner's tool result counter carries no identifier of the tool.

    ``cancelled`` is a result that arrived after an operator stopped the turn,
    kept apart from ``error`` so a stopped turn never reads as a failing
    connector. Red until the outcome domain declares it and
    ``schema/metrics.json`` is regenerated. Red again on any drift: a connector
    or tool name added as an attribute (the cardinality bound would no longer
    be eighteen), an origin or outcome value dropped or renamed, or the counter
    made non-monotonic. The alert CurieConnectorToolErrors selects on exactly
    these values.
    """

    manifest = _read(_MANIFEST)["metrics"]
    assert manifest.get("curie.tool.result") == {
        "type": "counter",
        "unit": "{call}",
        "description": "Tool call results by origin and outcome.",
        "monotonic": True,
        "attributes": {
            "service.name": ["curie-runner"],
            "source": ["runner"],
            "origin": ["connector", "platform", "builtin"],
            "outcome": [
                "success",
                "error",
                "awaiting_approval",
                "cancelled",
                "refused",
                "unavailable",
            ],
        },
        "cardinality_bound": 18,
    }


def test_supervised_restart_metric_rejects_undeclared_operation_by_execution(
    metrics: tuple[MeterProvider, InMemoryMetricReader],
) -> None:
    del metrics
    # Bounded catalog: operation is a closed supervised-task domain, not an
    # identity label for the crashing exception or claim method.
    record_metric(
        "curie.worker.supervised.restart",
        attributes={
            "service.name": "curie-worker",
            "operation": "publications",
            "outcome": "restart",
        },
    )
    with pytest.raises(ValueError, match="outside its declared domain"):
        record_metric(
            "curie.worker.supervised.restart",
            attributes={
                "service.name": "curie-worker",
                "operation": "claim_next",
                "outcome": "restart",
            },
        )
    with pytest.raises(ValueError, match="outside its declared domain"):
        record_metric(
            "curie.worker.supervised.restart",
            attributes={
                "service.name": "curie-worker",
                "operation": "publications",
                "outcome": "crash",
            },
        )


def test_agent_turn_metric_keeps_a_named_agent_and_folds_past_the_ceiling(
    metrics: tuple[MeterProvider, InMemoryMetricReader],
) -> None:
    """#2952: one agent label, capped. The 33rd distinct slug shares ``other``.

    Calls the real recorder. A non-slug never becomes its own series.
    """

    provider, reader = metrics
    reset_bounded_labels()
    base = {
        "service.name": "curie-worker",
        "source": "worker",
        "outcome": "done",
    }
    # Non-slugs and the reserved labels must not consume a ceiling slot.
    record_metric(
        "curie.agent.turn.completed",
        attributes={**base, "agent": "not a slug"},
    )
    record_metric(
        "curie.agent.turn.completed",
        attributes={**base, "agent": "unbound"},
    )
    for index in range(32):
        record_metric(
            "curie.agent.turn.completed",
            attributes={**base, "agent": f"acme-{index}"},
        )
    record_metric(
        "curie.agent.turn.completed",
        attributes={**base, "agent": "acme-overflow"},
    )
    assert provider.force_flush(timeout_millis=5000)
    labels = {
        dict(point)["agent"] for point in _exported_series(reader)["curie.agent.turn.completed"]
    }
    assert "acme-0" in labels
    assert "acme-31" in labels
    assert "acme-overflow" not in labels
    assert "other" in labels
    assert "unbound" in labels
    assert "not a slug" not in labels
    manifest = declared_metric_manifest()["metrics"]["curie.agent.turn.completed"]
    assert manifest["attributes"]["agent"]["ceiling"] == 32
    assert manifest["cardinality_bound"] == 10 * (32 + 2)



@pytest.mark.parametrize("first_metric", [
    "curie.agent.turn.completed",
    "curie.turn.duration",
    "curie.approval.lifecycle",
    "curie.approval.pending",
    "curie.approval.pending.age",
])
def test_agent_labels_share_admission_across_turn_and_approval_metrics(
    metrics: tuple[MeterProvider, InMemoryMetricReader], first_metric: str,
) -> None:
    previous_provider, _ = metrics
    reader = InMemoryMetricReader()
    provider = MeterProvider(metric_readers=[reader], shutdown_on_exit=False)
    configure_meter_provider(provider)
    reset_bounded_labels()
    attributes = {
        "curie.agent.turn.completed": {
            "service.name": "curie-worker", "source": "worker", "outcome": "done",
        },
        "curie.turn.duration": {
            "service.name": "curie-worker", "source": "worker", "outcome": "done",
        },
        "curie.approval.lifecycle": {
            "service.name": "curie-api", "operation": "resolve", "outcome": "resolved",
        },
        "curie.approval.pending": {
            "service.name": "curie-api", "operation": "observe", "outcome": "pending",
        },
        "curie.approval.pending.age": {
            "service.name": "curie-api", "operation": "observe", "outcome": "pending",
        },
    }
    names = list(attributes)
    names.remove(first_metric)
    names.insert(0, first_metric)
    try:
        for index in range(32):
            name = names[index % len(names)]
            record_metric(name, attributes={**attributes[name], "agent": f"acme-{index}"})
        for name in names:
            for agent in ("acme-overflow", "not a slug", "x" * 64, "acme-0", "unbound"):
                record_metric(name, attributes={**attributes[name], "agent": agent})
        assert provider.force_flush(timeout_millis=5000)
        for name, series in _exported_series(reader).items():
            assert name in attributes
            labels = {dict(point)["agent"] for point in series}
            assert {"other", "acme-0", "unbound"} <= labels
            assert not labels.intersection({"acme-overflow", "not a slug", "x" * 64})
            assert all(set(dict(point)) == {*attributes[name], "agent"} for point in series)
    finally:
        reset_bounded_labels()
        configure_meter_provider(previous_provider)
        provider.shutdown()


def test_record_metric_still_rejects_unknown_turn_outcome(
    metrics: tuple[MeterProvider, InMemoryMetricReader],
) -> None:
    """#2278 negative control: extending the domain for deadline_halted must
    not disable the bounded validator. An undeclared outcome still raises.
    """
    del metrics
    with pytest.raises(ValueError, match="outside its declared domain"):
        record_metric(
            "curie.turn.completed",
            attributes={
                "service.name": "curie-worker",
                "source": "worker",
                "outcome": "deadline_halted_unknown",
            },
        )


def test_record_metric_rejects_undeclared_instrument_by_execution(
    metrics: tuple[MeterProvider, InMemoryMetricReader],
) -> None:
    with pytest.raises(ValueError, match="undeclared metric"):
        record_metric("curie.turn.session_identifier", 1)


def test_record_metric_rejects_undeclared_attribute_by_execution(
    metrics: tuple[MeterProvider, InMemoryMetricReader],
) -> None:
    with pytest.raises(ValueError, match="attribute"):
        record_metric(
            "curie.turn.accepted",
            1,
            attributes={
                "service.name": "curie-runner",
                "source": "runner",
                "outcome": "accepted",
                "session.id": "session-example",
            },
        )


def test_record_metric_rejects_value_outside_declared_domain(
    metrics: tuple[MeterProvider, InMemoryMetricReader],
) -> None:
    with pytest.raises(ValueError, match="outcome"):
        record_metric(
            "curie.turn.completed",
            1,
            attributes={
                "service.name": "curie-runner",
                "source": "runner",
                "outcome": "session-example",
            },
        )


def test_http_metric_accepts_bounded_other_method_domain(
    metrics: tuple[MeterProvider, InMemoryMetricReader],
) -> None:
    del metrics
    record_metric(
        "curie.http.server.request",
        attributes={
            "service.name": "curie-api",
            "operation": "/health",
            "role": "server",
            "source": "OTHER",
            "outcome": "4xx",
        },
    )


def test_record_metric_normalizes_integer_trace_flags_from_ambient_parent(
    metrics: tuple[MeterProvider, InMemoryMetricReader],
) -> None:
    del metrics
    parent = SpanContext(
        trace_id=0x1234567890ABCDEF1234567890ABCDEF,
        span_id=0x1234567890ABCDEF,
        is_remote=True,
        trace_flags=TraceFlags.SAMPLED,
        trace_state=TraceState(),
    )
    token = otel_context.attach(trace.set_span_in_context(NonRecordingSpan(parent)))
    try:
        record_metric(
            "curie.turn.accepted",
            attributes={
                "service.name": "curie-runner",
                "source": "runner",
                "outcome": "accepted",
            },
        )
    finally:
        otel_context.detach(token)


def _exported_series(
    reader: InMemoryMetricReader,
) -> dict[str, set[tuple[tuple[str, str], ...]]]:
    data = reader.get_metrics_data()
    assert data is not None
    series: dict[str, set[tuple[tuple[str, str], ...]]] = {}
    for resource_metrics in data.resource_metrics:
        for scope_metrics in resource_metrics.scope_metrics:
            for metric in scope_metrics.metrics:
                points = getattr(metric.data, "data_points", ())
                series.setdefault(metric.name, set()).update(
                    tuple(sorted((str(key), str(value)) for key, value in point.attributes.items()))
                    for point in points
                )
    return series


def test_one_thousand_forbidden_ids_do_not_create_metric_series(
    metrics: tuple[MeterProvider, InMemoryMetricReader],
) -> None:
    provider, reader = metrics
    forbidden_values: set[str] = set()

    async def go() -> None:
        for index in range(1000):
            session_id = f"session-example-{index}"
            user_id = f"U0EXAMPLE{index}"
            event_id = f"event-example-{index}"
            sandbox_id = f"sandbox-example-{index}"
            forbidden_values.update((session_id, user_id, event_id, sandbox_id))
            runner = SessionRunner(
                max_usd_per_day=None,
                held_secrets=frozenset(),
                session_factory=FakeModelSession,
                ceiling=0,
                tracer=RunTracer(None),
                classifier=SideEffectClassifier(),
                trace_name=sandbox_id,
                session_id=session_id,
                model="fake-model",
            )
            await runner.start()
            async for _ in runner.run_turn(
                Event(type="message", text="go", user=user_id, ts=event_id)
            ):
                pass
            await runner.close()

    anyio.run(go)
    provider.force_flush(timeout_millis=5000)

    manifest = _read(_MANIFEST)["metrics"]
    metrics_data = reader.get_metrics_data()
    assert metrics_data is not None
    assert len(metrics_data.resource_metrics) == 1
    resource_attributes = dict(metrics_data.resource_metrics[0].resource.attributes)
    assert resource_attributes["service.instance.id"] == "acme-runner-cardinality"
    assert forbidden_values.isdisjoint(str(value) for value in resource_attributes.values())
    series = _exported_series(reader)
    for metric_name in ("curie.turn.accepted", "curie.turn.completed"):
        assert metric_name in series
        assert 1 <= len(series[metric_name]) <= manifest[metric_name]["cardinality_bound"]
        for attributes in series[metric_name]:
            point = dict(attributes)
            assert set(point) == {"service.name", "source", "outcome"}
            assert point["service.name"] in manifest[metric_name]["attributes"]["service.name"]
            assert point["source"] in manifest[metric_name]["attributes"]["source"]
            assert point["outcome"] in manifest[metric_name]["attributes"]["outcome"]
            assert forbidden_values.isdisjoint(point.values())


def test_e2e_reaper_health_gauges_are_declared_with_one_worker_series_each() -> None:
    """#3245: the reaper's liveness timestamp and its namespace counts (ADR 0176)."""

    manifest = _read(_MANIFEST)["metrics"]
    worker_only = {"service.name": ["curie-worker"]}

    last_success = manifest["curie.e2e.reaper.last_success"]
    assert last_success["type"] == "gauge"
    assert last_success["unit"] == "s"
    assert last_success["monotonic"] is False
    assert last_success["attributes"] == worker_only
    assert last_success["cardinality_bound"] == 1

    expired = manifest["curie.e2e.namespaces.expired"]
    assert expired["type"] == "gauge"
    assert expired["unit"] == "{namespace}"
    assert expired["monotonic"] is False
    assert expired["attributes"] == worker_only
    assert expired["cardinality_bound"] == 1

    # Namespaces at least ten minutes past their TTL, or with none: what the
    # page keys on, since a healthy reaper always sees a few just expired.
    overdue = manifest["curie.e2e.namespaces.overdue"]
    assert overdue["type"] == "gauge"
    assert overdue["unit"] == "{namespace}"
    assert overdue["monotonic"] is False
    assert overdue["attributes"] == worker_only
    assert overdue["cardinality_bound"] == 1

    restart = manifest["curie.worker.supervised.restart"]["attributes"]["operation"]
    assert "e2e-reaper" in restart


def test_thread_attachment_ledger_append_is_a_closed_worker_counter() -> None:
    """ADR 0205 (#4141): a failed append after install loses that message's
    files from later boots without failing the turn, so it is counted.

    Closed on purpose: no thread, agent or event label, only the outcome.
    """

    definition = _read(_MANIFEST)["metrics"]["curie.attachments.ledger.append"]
    assert definition["type"] == "counter"
    assert definition["monotonic"] is True
    assert set(definition["attributes"]) == {"service.name", "outcome"}
    assert definition["attributes"]["service.name"] == ["curie-worker"]
    assert "failure" in definition["attributes"]["outcome"]
    assert definition["cardinality_bound"] <= 2


def test_thread_attachment_ledger_append_rejects_a_thread_label_by_execution(
    metrics: tuple[MeterProvider, InMemoryMetricReader],
) -> None:
    del metrics
    record_metric(
        "curie.attachments.ledger.append",
        attributes={"service.name": "curie-worker", "outcome": "failure"},
    )
    with pytest.raises(ValueError, match="undeclared attribute"):
        record_metric(
            "curie.attachments.ledger.append",
            attributes={
                "service.name": "curie-worker",
                "outcome": "failure",
                "thread_key": "slack:C1:1700000000.000100",
            },
        )


def test_precompiled_metric_validation_preserves_domains_and_errors(
    metrics: tuple[MeterProvider, InMemoryMetricReader],
) -> None:
    del metrics
    manifest = declared_metric_manifest()["metrics"]
    http_operations = manifest["curie.http.server.request"]["attributes"]["operation"]
    assert len(http_operations) > 200
    for op in (http_operations[0], http_operations[-1]):
        record_metric(
            "curie.http.server.request",
            attributes={
                "service.name": "curie-api",
                "operation": op,
                "role": "server",
                "source": "GET",
                "outcome": "2xx",
            },
        )

    with pytest.raises(ValueError, match="missing declared attribute"):
        record_metric(
            "curie.http.server.request",
            attributes={"service.name": "curie-api", "role": "server"},
        )

    with pytest.raises(ValueError, match="outside its declared domain"):
        record_metric(
            "curie.http.server.request",
            attributes={
                "service.name": "curie-api",
                "operation": ["unhashable"],  # type: ignore[dict-item]
                "role": "server",
                "source": "GET",
                "outcome": "2xx",
            },
        )

    with pytest.raises(ValueError, match="value must be a string"):
        record_metric(
            "curie.agent.turn.completed",
            attributes={
                "service.name": "curie-worker",
                "source": "worker",
                "outcome": "done",
                "agent": 123,  # type: ignore[dict-item]
            },
        )

    with pytest.raises(ValueError, match="metric value must be finite"):
        record_metric(
            "curie.attachments.ledger.append",
            float("nan"),
            attributes={"service.name": "curie-worker", "outcome": "success"},
        )
