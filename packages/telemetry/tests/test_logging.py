"""Service logs remain JSON stderr while exporting correlated redacted records."""

from __future__ import annotations

import asyncio
import io
import json
import logging

import pytest
from curie_telemetry import build_resource, configure_service_logging
from opentelemetry.sdk._logs import LoggerProvider
from opentelemetry.sdk._logs.export import (
    InMemoryLogRecordExporter,
    SimpleLogRecordProcessor,
)
from opentelemetry.sdk.trace import TracerProvider

_FAKE_DISCORD_BOT_TOKEN = (
    "FAKEFAKEFAKEFAKEFAKE0000." + "FAKE00." + "FAKEFAKEFAKEFAKEFAKEFAKE000"
)
_FAKE_DISCORD_BOT_AUTHORIZATION = (
    "Authorization: Bot " + _FAKE_DISCORD_BOT_TOKEN
)
_FAKE_DISCORD_BOT_TOKEN_ASSIGNMENT = (
    "DISCORD_BOT_TOKEN=" + _FAKE_DISCORD_BOT_TOKEN
)
_FAKE_SHAPED_DISCORD_BOT_TOKEN = (
    "M" + "FAKEFAKEFAKEFAKEFAKE000." + "FAKE00." + "FAKEFAKEFAKEFAKEFAKEFAKE000"
)
_FAKE_DISCORD_WEBHOOK_PREFIX = (
    "https://discord.com/api/webhooks/" + "100000000000000000/"
)
_FAKE_DISCORD_WEBHOOK_TOKEN = (
    "FAKE" + "FAKEFAKEFAKEFAKEFAKEFAKEFAKEFAKE-" + "FAKEFAKEFAKEFAKEFAKEFAKE_FAKE000"
)
_FAKE_DISCORD_WEBHOOK_URL = _FAKE_DISCORD_WEBHOOK_PREFIX + _FAKE_DISCORD_WEBHOOK_TOKEN
# vector -> (rule name, diagnostic carrier that must survive, secret that must not)
_DISCORD_VECTOR_EXPECTATIONS = {
    _FAKE_DISCORD_BOT_AUTHORIZATION: (
        "discord_bot_authorization",
        "Authorization: Bot ",
        _FAKE_DISCORD_BOT_TOKEN,
    ),
    _FAKE_DISCORD_BOT_TOKEN_ASSIGNMENT: (
        "discord_bot_token_assignment",
        "DISCORD_BOT_TOKEN=",
        _FAKE_DISCORD_BOT_TOKEN,
    ),
    _FAKE_SHAPED_DISCORD_BOT_TOKEN: (
        "discord_bot_token",
        "runner request failed value=",
        _FAKE_SHAPED_DISCORD_BOT_TOKEN,
    ),
    _FAKE_DISCORD_WEBHOOK_URL: (
        "discord_webhook_url",
        _FAKE_DISCORD_WEBHOOK_PREFIX,
        _FAKE_DISCORD_WEBHOOK_TOKEN,
    ),
}

_SECRET_VECTORS = (
    "sk-" + "FAKEFAKEFAKEFAKEFAKEFAKEFAKEFAKE0000",
    "AKIA" + "EXAMPLEFAKEKEY0000",
    "ghp_" + "0000FAKEFAKEFAKEFAKEFAKEFAKEFAKEFAKE",
    "glpat-" + "0000FAKEFAKEFAKEFAKE",
    "xoxb-" + "0000000000-0000000000-FAKEFAKEFAKEFAKEFAKEFAKE",
    "xapp-" + "0-0000000000-0000000000-FAKEFAKEFAKEFAKEFAKEFAKE",
    "AIza" + "SyFAKEFAKEFAKEFAKEFAKEFAKEFAKEFAKE0",
    (
        "-----BEGIN " + "RSA PRIVATE KEY-----\n"
        "MIIFAKEFAKEFAKEFAKEFAKEFAKEFAKEFAKEFAKE0000\n"
        "-----END " + "RSA PRIVATE KEY-----"
    ),
    "Bearer " + "abc0000FAKEFAKEFAKEFAKEFAKEFAKE",
    "Authorization: Basic " + "ZmFrZS11c2VyOmZha2UtcGFzc3dvcmQ=",
    "postgresql://fake-user:" + "fake-password@db.example.com:5432/acme",
    "eyJ" + "hbGciOiJIUzI1NiJ9.eyJzdWIiOiJmYWtlIn0.FAKEFAKEFAKEFAKE00",
    "https://example.invalid/hook?token=" + "0000FAKEFAKEFAKEFAKE",
    "secret=" + "0000FAKEFAKEFAKEVALUE",
    "/home/example-user/.config/curie/settings.json",
    "chn." + "ZXhhbXBsZWNoYW5uZWxwYXlsb2Fk." + "FAKEFAKEFAKESIG0000",
    "am_" + "FAKEFAKEFAKEFAKEFAKE0000",
    "CURIE_CHANNEL_TOKEN=" + "FAKEFAKEFAKEHEADERVALUE0000",
    "CURIE_EGRESS_SECRET=" + "FAKEFAKEFAKEEGRESS0000",
    "X-API-Key: " + "FAKEFAKEFAKEHEADERVALUE0000",
    _FAKE_DISCORD_BOT_AUTHORIZATION,
    _FAKE_DISCORD_BOT_TOKEN_ASSIGNMENT,
    _FAKE_SHAPED_DISCORD_BOT_TOKEN,
    _FAKE_DISCORD_WEBHOOK_URL,
)


def _body(exported: object) -> str:
    log_record = getattr(exported, "log_record", exported)
    return str(log_record.body)


def _trace_ids(exported: object) -> tuple[int, int]:
    log_record = getattr(exported, "log_record", exported)
    return int(log_record.trace_id), int(log_record.span_id)


def _attributes(exported: object) -> dict[str, object]:
    log_record = getattr(exported, "log_record", exported)
    return dict(log_record.attributes or {})


class _RecordCapture(logging.Handler):
    def __init__(self) -> None:
        super().__init__()
        self.records: list[logging.LogRecord] = []

    def emit(self, record: logging.LogRecord) -> None:
        self.records.append(record)


def test_idempotent_reconfiguration_rebinds_stderr_instead_of_using_a_closed_stream() -> None:
    logger = logging.getLogger("curie.telemetry.stderr-rebind")
    original_handlers = list(logger.handlers)
    original_level = logger.level
    original_propagate = logger.propagate
    first = io.StringIO()
    second = io.StringIO()
    try:
        configure_service_logging(logger, service_name="curie-dispatcher", stream=first)
        first.close()
        configure_service_logging(logger, service_name="curie-dispatcher", stream=second)

        logger.error("safe diagnostic")

        assert "safe diagnostic" in second.getvalue()
        assert len(
            [
                handler
                for handler in logger.handlers
                if getattr(handler, "_curie_json_service", None) == "curie-dispatcher"
            ]
        ) == 1
    finally:
        logger.handlers[:] = original_handlers
        logger.setLevel(original_level)
        logger.propagate = original_propagate


def test_existing_propagated_capture_survives_json_and_otlp_configuration() -> None:
    redaction_probe = "sk-" + "FAKEFAKEFAKEFAKEFAKEFAKEFAKEFAKE1111"
    resource = build_resource(
        "curie-worker",
        service_version="0.7.0",
        service_instance_id="acme-worker-capture",
        deployment_environment="test",
    )
    exporter = InMemoryLogRecordExporter()
    logger_provider = LoggerProvider(resource=resource)
    logger_provider.add_log_record_processor(SimpleLogRecordProcessor(exporter))
    stderr = io.StringIO()
    capture = _RecordCapture()
    root = logging.getLogger()
    logger = logging.getLogger("curie.telemetry.capture-preservation")
    original_handlers = list(logger.handlers)
    original_level = logger.level
    original_propagate = logger.propagate
    had_preserve_marker = hasattr(logger, "_curie_preserve_propagated_handlers")
    original_preserve_marker = getattr(logger, "_curie_preserve_propagated_handlers", None)

    root.addHandler(capture)
    logger.handlers.clear()
    logger.propagate = True
    try:
        configure_service_logging(
            logger,
            service_name="curie-worker",
            stream=stderr,
            logger_provider=logger_provider,
        )
        # This deliberately drives a fake credential through the public logging
        # seam and asserts both stderr and OTLP receive only its redacted form.
        logger.error(
            "dead-letter alert credential=%s",
            redaction_probe,
        )

        assert logger.propagate is False
        assert sum(
            bool(getattr(handler, "_curie_dynamic_propagation", False))
            for handler in logger.handlers
        ) == 1
        assert len(capture.records) == 1
        assert capture.records[0].name == logger.name
        assert redaction_probe not in capture.records[0].getMessage()
        assert "[REDACTED:" in capture.records[0].getMessage()

        stderr_record = json.loads(stderr.getvalue())
        assert stderr_record["logger"] == logger.name
        assert redaction_probe not in stderr_record["message"]

        (exported,) = exporter.get_finished_logs()
        assert redaction_probe not in _body(exported)
        assert "[REDACTED:" in _body(exported)
    finally:
        root.removeHandler(capture)
        logger.handlers[:] = original_handlers
        logger.setLevel(original_level)
        logger.propagate = original_propagate
        if had_preserve_marker:
            logger._curie_preserve_propagated_handlers = original_preserve_marker  # type: ignore[attr-defined]
        else:
            del logger._curie_preserve_propagated_handlers  # type: ignore[attr-defined]
        logger_provider.shutdown()


def test_root_capture_replacement_does_not_retain_or_duplicate_old_handler() -> None:
    first = _RecordCapture()
    second = _RecordCapture()
    root = logging.getLogger()
    logger = logging.getLogger("curie.telemetry.capture-lifecycle")
    original_handlers = list(logger.handlers)
    original_level = logger.level
    original_propagate = logger.propagate
    had_preserve_marker = hasattr(logger, "_curie_preserve_propagated_handlers")
    original_preserve_marker = getattr(logger, "_curie_preserve_propagated_handlers", None)
    logger.handlers.clear()
    logger.propagate = True
    root.addHandler(first)
    try:
        configure_service_logging(logger, service_name="curie-worker", stream=io.StringIO())
        logger.warning("first lifecycle")
        root.removeHandler(first)
        root.addHandler(second)
        logger.addHandler(second)

        logger.warning("second lifecycle")

        assert [record.getMessage() for record in first.records] == ["first lifecycle"]
        assert [record.getMessage() for record in second.records] == ["second lifecycle"]
    finally:
        if first in root.handlers:
            root.removeHandler(first)
        if second in root.handlers:
            root.removeHandler(second)
        if second in logger.handlers:
            logger.removeHandler(second)
        logger.handlers[:] = original_handlers
        logger.setLevel(original_level)
        logger.propagate = original_propagate
        if had_preserve_marker:
            logger._curie_preserve_propagated_handlers = original_preserve_marker  # type: ignore[attr-defined]
        else:
            del logger._curie_preserve_propagated_handlers  # type: ignore[attr-defined]


def test_exception_only_secret_is_redacted_for_preserved_root_handler() -> None:
    redaction_probe = "sk-" + "FAKEFAKEFAKEFAKEFAKEFAKEFAKEFAKE2222"
    stderr = io.StringIO()
    inherited_stream = io.StringIO()
    inherited = logging.StreamHandler(inherited_stream)
    inherited.setFormatter(logging.Formatter("%(message)s %(context)s"))
    root = logging.getLogger()
    logger = logging.getLogger("curie.telemetry.propagated-exception-redaction")
    original_handlers = list(logger.handlers)
    original_level = logger.level
    original_propagate = logger.propagate
    had_preserve_marker = hasattr(logger, "_curie_preserve_propagated_handlers")
    original_preserve_marker = getattr(logger, "_curie_preserve_propagated_handlers", None)
    root.addHandler(inherited)
    logger.handlers.clear()
    logger.propagate = True
    try:
        configure_service_logging(logger, service_name="curie-api", stream=stderr)
        try:
            raise RuntimeError(f"exception-only credential {redaction_probe}")
        except RuntimeError:
            # The call is the redaction seam under test, not a cleartext sink.
            logger.exception(
                "request failed",
                # Intentional redaction regression; no cleartext reaches a sink.
                extra={
                    "context": {"authorization": redaction_probe}
                },
            )

        for output in (stderr.getvalue(), inherited_stream.getvalue()):
            assert "RuntimeError" in output
            assert redaction_probe not in output
            assert "[REDACTED:" in output
    finally:
        root.removeHandler(inherited)
        logger.handlers[:] = original_handlers
        logger.setLevel(original_level)
        logger.propagate = original_propagate
        if had_preserve_marker:
            logger._curie_preserve_propagated_handlers = original_preserve_marker  # type: ignore[attr-defined]
        else:
            del logger._curie_preserve_propagated_handlers  # type: ignore[attr-defined]


@pytest.mark.parametrize("redaction_probe", _SECRET_VECTORS)
def test_args_style_service_log_is_correlated_redacted_and_preserved_on_stderr(
    redaction_probe: str,
) -> None:
    resource = build_resource(
        "curie-worker",
        service_version="0.7.0",
        service_instance_id="acme-worker-instance",
        deployment_environment="test",
    )
    exporter = InMemoryLogRecordExporter()
    logger_provider = LoggerProvider(resource=resource)
    logger_provider.add_log_record_processor(SimpleLogRecordProcessor(exporter))
    stderr = io.StringIO()
    logger = logging.getLogger(
        f"curie.telemetry.test.{len(redaction_probe)}.{redaction_probe[:4]}"
    )
    original_handlers = list(logger.handlers)
    original_level = logger.level
    original_propagate = logger.propagate

    try:
        configured = configure_service_logging(
            logger,
            service_name="curie-worker",
            stream=stderr,
            logger_provider=logger_provider,
        )
        assert configured is logger
        assert (
            configure_service_logging(
                logger,
                service_name="curie-worker",
                stream=stderr,
                logger_provider=logger_provider,
            )
            is logger
        )
        tracer = TracerProvider().get_tracer("curie-telemetry-tests")
        with tracer.start_as_current_span("worker.process") as span:
            expected_trace_id = span.get_span_context().trace_id
            expected_span_id = span.get_span_context().span_id
            # Intentional redaction regression; no cleartext reaches a sink.
            logger.error(
                "runner request failed value=%s",
                redaction_probe,
            )

        line = stderr.getvalue().strip()
        assert line, "the OTLP handler must not replace the existing stderr path"
        assert len(line.splitlines()) == 1
        stderr_record = json.loads(line)
        assert stderr_record["service.name"] == "curie-worker"
        assert stderr_record["severity"] == "ERROR"
        assert stderr_record["trace_id"] == f"{expected_trace_id:032x}"
        assert stderr_record["span_id"] == f"{expected_span_id:016x}"
        assert "runner request failed value=" in stderr_record["message"]
        assert redaction_probe not in stderr_record["message"]
        assert "[REDACTED:" in stderr_record["message"]
        discord_expectation = _DISCORD_VECTOR_EXPECTATIONS.get(redaction_probe)
        if discord_expectation is not None:
            rule_name, carrier, secret = discord_expectation
            assert secret not in stderr_record["message"]
            assert f"[REDACTED:{rule_name}]" in stderr_record["message"]
            assert carrier in stderr_record["message"]

        (exported,) = exporter.get_finished_logs()
        exported_body = _body(exported)
        assert "runner request failed value=" in exported_body
        assert redaction_probe not in exported_body
        assert "[REDACTED:" in exported_body
        if discord_expectation is not None:
            rule_name, carrier, secret = discord_expectation
            assert secret not in exported_body
            assert f"[REDACTED:{rule_name}]" in exported_body
            assert carrier in exported_body
        assert _trace_ids(exported) == (expected_trace_id, expected_span_id)
    finally:
        logger.handlers[:] = original_handlers
        logger.setLevel(original_level)
        logger.propagate = original_propagate
        logger_provider.shutdown()


def test_exception_keeps_redacted_stderr_traceback_but_closes_otlp_fields() -> None:
    redaction_probe = "sk-" + "FAKEFAKEFAKEFAKEFAKEFAKEFAKEFAKE3333"
    resource = build_resource(
        "curie-api",
        service_version="0.7.0",
        service_instance_id="acme-api-exception",
        deployment_environment="test",
    )
    exporter = InMemoryLogRecordExporter()
    logger_provider = LoggerProvider(resource=resource)
    logger_provider.add_log_record_processor(SimpleLogRecordProcessor(exporter))
    stderr = io.StringIO()
    logger = logging.getLogger("curie.telemetry.exception-redaction")
    original_handlers = list(logger.handlers)
    original_level = logger.level
    original_propagate = logger.propagate

    try:
        configure_service_logging(
            logger,
            service_name="curie-api",
            stream=stderr,
            logger_provider=logger_provider,
        )
        try:
            raise RuntimeError(f"request failed credential={redaction_probe}")
        except RuntimeError:
            # Intentional redaction regression; no cleartext reaches a sink.
            logger.exception(
                "request handler escaped credential=%s",
                redaction_probe,
            )

        stderr_record = json.loads(stderr.getvalue())
        assert stderr_record["severity"] == "ERROR"
        assert "Traceback (most recent call last)" in stderr_record["exception"]
        assert "RuntimeError" in stderr_record["exception"]
        assert redaction_probe not in stderr_record["message"]
        assert redaction_probe not in stderr_record["exception"]
        assert "[REDACTED:" in stderr_record["exception"]

        (exported,) = exporter.get_finished_logs()
        assert redaction_probe not in _body(exported)
        attributes = _attributes(exported)
        assert attributes["exception.type"] == "RuntimeError"
        assert "exception.message" not in attributes
        assert "exception.stacktrace" not in attributes
        assert redaction_probe not in repr(attributes)
    finally:
        logger.handlers[:] = original_handlers
        logger.setLevel(original_level)
        logger.propagate = original_propagate
        logger_provider.shutdown()


def test_stderr_json_records_exception_type() -> None:
    redaction_probe = "sk-" + "FAKEFAKEFAKEFAKEFAKEFAKEFAKEFAKE5555"
    sql_probe = "SELECT id FROM agents"
    stderr = io.StringIO()
    logger = logging.getLogger("curie.telemetry.stderr-exception-type")
    original_handlers = list(logger.handlers)
    original_level = logger.level
    original_propagate = logger.propagate
    had_preserve_marker = hasattr(logger, "_curie_preserve_propagated_handlers")
    original_preserve_marker = getattr(
        logger, "_curie_preserve_propagated_handlers", None
    )

    try:
        configure_service_logging(logger, service_name="curie-api", stream=stderr)
        logger.error("plain diagnostic without exc_info")
        try:
            raise RuntimeError(
                f"agent listing failed sql={sql_probe} credential={redaction_probe}"
            )
        except RuntimeError:
            logger.exception("agent listing request failed")
        try:
            raise asyncio.CancelledError
        except asyncio.CancelledError:
            logger.exception("request cancelled")

        plain, runtime_error, cancelled = [
            json.loads(line) for line in stderr.getvalue().splitlines()
        ]

        assert "exception.type" not in plain
        assert "exception" not in plain

        assert runtime_error["exception.type"] == "RuntimeError"
        assert sql_probe not in runtime_error["exception.type"]
        assert redaction_probe not in runtime_error["exception.type"]
        assert "Traceback" not in runtime_error["exception.type"]
        assert "Traceback (most recent call last)" in runtime_error["exception"]
        assert "RuntimeError" in runtime_error["exception"]
        assert redaction_probe not in runtime_error["message"]
        assert redaction_probe not in runtime_error["exception"]
        assert "[REDACTED:" in runtime_error["exception"]

        assert cancelled["exception.type"] == "CancelledError"
        assert cancelled["exception.type"] == asyncio.CancelledError.__name__
        assert "asyncio" not in cancelled["exception.type"]
    finally:
        logger.handlers[:] = original_handlers
        logger.setLevel(original_level)
        logger.propagate = original_propagate
        if had_preserve_marker:
            logger._curie_preserve_propagated_handlers = original_preserve_marker  # type: ignore[attr-defined]
        else:
            del logger._curie_preserve_propagated_handlers  # type: ignore[attr-defined]

    # The recovery parser reads the stderr line uvicorn's own logger emits, so
    # the field must survive on a logger named ``uvicorn.error`` too.
    uvicorn_error = logging.getLogger("uvicorn.error")
    uvicorn_stderr = io.StringIO()
    original_uvicorn_handlers = list(uvicorn_error.handlers)
    original_uvicorn_level = uvicorn_error.level
    original_uvicorn_propagate = uvicorn_error.propagate
    had_uvicorn_marker = hasattr(uvicorn_error, "_curie_preserve_propagated_handlers")
    original_uvicorn_marker = getattr(
        uvicorn_error, "_curie_preserve_propagated_handlers", None
    )
    try:
        configure_service_logging(
            uvicorn_error, service_name="curie-api", stream=uvicorn_stderr
        )
        try:
            raise RuntimeError("agent listing failed after database restart")
        except RuntimeError:
            uvicorn_error.exception("agent listing request failed")

        (uvicorn_record,) = [
            json.loads(line) for line in uvicorn_stderr.getvalue().splitlines()
        ]
        assert uvicorn_record["logger"] == "uvicorn.error"
        assert uvicorn_record["exception.type"] == "RuntimeError"
        assert "Traceback (most recent call last)" in uvicorn_record["exception"]
    finally:
        uvicorn_error.handlers[:] = original_uvicorn_handlers
        uvicorn_error.setLevel(original_uvicorn_level)
        uvicorn_error.propagate = original_uvicorn_propagate
        if had_uvicorn_marker:
            uvicorn_error._curie_preserve_propagated_handlers = original_uvicorn_marker  # type: ignore[attr-defined]
        else:
            del uvicorn_error._curie_preserve_propagated_handlers  # type: ignore[attr-defined]


def test_curie_credential_in_exception_is_redacted_on_the_service_logger() -> None:
    redaction_probe = "chn." + "ZXhhbXBsZWNoYW5uZWxwYXlsb2Fk." + "FAKEFAKEFAKESIG0000"
    resource = build_resource(
        "curie-mail-adapter",
        service_version="0.8.8",
        service_instance_id="acme-mail-exception",
        deployment_environment="test",
    )
    exporter = InMemoryLogRecordExporter()
    logger_provider = LoggerProvider(resource=resource)
    logger_provider.add_log_record_processor(SimpleLogRecordProcessor(exporter))
    stderr = io.StringIO()
    logger = logging.getLogger("curie.telemetry.curie-credential-exception")
    original_handlers = list(logger.handlers)
    original_level = logger.level
    original_propagate = logger.propagate

    try:
        configure_service_logging(
            logger,
            service_name="curie-mail-adapter",
            stream=stderr,
            logger_provider=logger_provider,
        )
        try:
            raise RuntimeError(f"CURIE_CHANNEL_TOKEN={redaction_probe}")
        except RuntimeError:
            logger.exception("request handler escaped credential=%s", redaction_probe)

        stderr_record = json.loads(stderr.getvalue())
        assert "Traceback (most recent call last)" in stderr_record["exception"]
        assert "RuntimeError" in stderr_record["exception"]
        assert redaction_probe not in stderr_record["message"]
        assert redaction_probe not in stderr_record["exception"]
        assert "[REDACTED:" in stderr_record["exception"]

        (exported,) = exporter.get_finished_logs()
        assert redaction_probe not in _body(exported)
        assert redaction_probe not in repr(_attributes(exported))
    finally:
        logger.handlers[:] = original_handlers
        logger.setLevel(original_level)
        logger.propagate = original_propagate
        logger_provider.shutdown()


def test_otlp_copy_drops_dynamic_identifiers_and_unbounded_extra_fields() -> None:
    resource = build_resource(
        "curie-runner",
        service_version="0.7.0",
        service_instance_id="acme-runner-log-bounds",
    )
    exporter = InMemoryLogRecordExporter()
    logger_provider = LoggerProvider(resource=resource)
    logger_provider.add_log_record_processor(SimpleLogRecordProcessor(exporter))
    stderr = io.StringIO()
    logger = logging.getLogger("curie.telemetry.dynamic-identifier-bound")
    original_handlers = list(logger.handlers)
    original_level = logger.level
    original_propagate = logger.propagate
    dynamic_id = "session-example-dynamic-identifier"
    oversized = "X" * 100_000
    try:
        configure_service_logging(
            logger,
            service_name="curie-runner",
            stream=stderr,
            logger_provider=logger_provider,
        )
        logger.info("session %s active", dynamic_id, extra={"unsafe.extra": oversized})
        logger.info(oversized)

        stderr_text = stderr.getvalue()
        assert dynamic_id in stderr_text
        assert oversized in stderr_text

        first, second = exporter.get_finished_logs()
        assert _body(first) == "session %s active"
        assert dynamic_id not in _body(first)
        assert "unsafe.extra" not in _attributes(first)
        assert len(_body(second)) <= 4096 + len("[TRUNCATED]")
        assert oversized not in _body(second)
    finally:
        logger.handlers[:] = original_handlers
        logger.setLevel(original_level)
        logger.propagate = original_propagate
        logger_provider.shutdown()


def test_json_redaction_does_not_expand_the_otlp_body_after_reconfiguration() -> None:
    """A stderr-only identifier stays out of OTLP even when a secret redacts."""

    resource = build_resource(
        "curie-worker",
        service_version="0.7.0",
        service_instance_id="acme-worker-log-privacy",
    )
    exporter = InMemoryLogRecordExporter()
    logger_provider = LoggerProvider(resource=resource)
    logger_provider.add_log_record_processor(SimpleLogRecordProcessor(exporter))
    stderr = io.StringIO()
    logger = logging.getLogger("curie.telemetry.handler-order-privacy")
    original_handlers = list(logger.handlers)
    original_level = logger.level
    original_propagate = logger.propagate
    dynamic_id = "session-nonsecret-dynamic-identifier"
    credential = "sk-" + "FAKEFAKEFAKEFAKEFAKEFAKEFAKEFAKE4444"
    try:
        configure_service_logging(
            logger,
            service_name="curie-worker",
            stream=stderr,
            logger_provider=logger_provider,
        )
        # The second call must keep the same handler topology and privacy
        # boundary. Before this regression, stderr's mutable filter formatted
        # both args first, so the OTLP sibling received ``dynamic_id``.
        configure_service_logging(
            logger,
            service_name="curie-worker",
            stream=stderr,
            logger_provider=logger_provider,
        )

        # Intentional redaction regression; no cleartext reaches a sink.
        logger.error("session %s failed credential=%s", dynamic_id, credential)

        stderr_record = json.loads(stderr.getvalue())
        assert dynamic_id in stderr_record["message"]
        assert credential not in stderr_record["message"]
        assert "[REDACTED:" in stderr_record["message"]

        (exported,) = exporter.get_finished_logs()
        assert dynamic_id not in _body(exported)
        assert credential not in _body(exported)
        assert _body(exported) == "session %s failed credential=[REDACTED:api_key]"
    finally:
        logger.handlers[:] = original_handlers
        logger.setLevel(original_level)
        logger.propagate = original_propagate
        logger_provider.shutdown()


def test_otlp_copy_redacts_source_path_while_stderr_remains_available() -> None:
    resource = build_resource(
        "curie-api",
        service_version="0.7.0",
        service_instance_id="acme-api-path-redaction",
    )
    exporter = InMemoryLogRecordExporter()
    logger_provider = LoggerProvider(resource=resource)
    logger_provider.add_log_record_processor(SimpleLogRecordProcessor(exporter))
    stderr = io.StringIO()
    logger = logging.getLogger("curie.telemetry.source-path-redaction")
    original_handlers = list(logger.handlers)
    original_level = logger.level
    original_propagate = logger.propagate
    private_path = "/home/real-user/private/app.py"
    try:
        configure_service_logging(
            logger,
            service_name="curie-api",
            stream=stderr,
            logger_provider=logger_provider,
        )
        record = logger.makeRecord(
            logger.name,
            logging.ERROR,
            private_path,
            7,
            "request failed",
            (),
            None,
        )
        logger.handle(record)

        assert "request failed" in stderr.getvalue()
        (exported,) = exporter.get_finished_logs()
        attributes = _attributes(exported)
        assert private_path not in repr(attributes)
        assert attributes["code.file.path"] == "[REDACTED:home_path]/private/app.py"
    finally:
        logger.handlers[:] = original_handlers
        logger.setLevel(original_level)
        logger.propagate = original_propagate
        logger_provider.shutdown()


def test_root_proxy_skips_record_cloning_and_redaction_without_external_delegates(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from curie_telemetry import logging as telemetry_logging

    root = logging.getLogger()
    original_root_handlers = list(root.handlers)
    logger = logging.getLogger("curie.telemetry.root-proxy-short-circuit")
    original_handlers = list(logger.handlers)
    original_level = logger.level
    original_propagate = logger.propagate
    had_preserve = hasattr(logger, "_curie_preserve_propagated_handlers")
    original_preserve = getattr(logger, "_curie_preserve_propagated_handlers", None)

    clones = 0
    real_clone = telemetry_logging._redacted_diagnostic_record

    def counting_clone(record: logging.LogRecord) -> logging.LogRecord:
        nonlocal clones
        clones += 1
        return real_clone(record)

    monkeypatch.setattr(telemetry_logging, "_redacted_diagnostic_record", counting_clone)
    stderr = io.StringIO()
    capture = _RecordCapture()
    try:
        root.handlers[:] = []
        logger.handlers.clear()
        logger.propagate = True
        configure_service_logging(logger, service_name="curie-api", stream=stderr)

        logger.info("no external root handlers")
        assert clones == 0

        root.addHandler(capture)
        probe = "sk-" + "FAKEFAKEFAKEFAKEFAKEFAKEFAKEFAKE7777"
        logger.warning("with capture credential=%s", probe)
        assert clones == 1
        assert len(capture.records) == 1
        assert probe not in capture.records[0].getMessage()
        assert "[REDACTED:secret_assignment]" in capture.records[0].getMessage()
    finally:
        root.handlers[:] = original_root_handlers
        logger.handlers[:] = original_handlers
        logger.setLevel(original_level)
        logger.propagate = original_propagate
        if had_preserve:
            logger._curie_preserve_propagated_handlers = original_preserve  # type: ignore[attr-defined]
        else:
            del logger._curie_preserve_propagated_handlers  # type: ignore[attr-defined]


def test_json_formatter_avoids_double_redaction_with_filter_and_redacts_direct_calls(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from curie_telemetry import logging as telemetry_logging
    from curie_telemetry import redact as telemetry_redact

    root = logging.getLogger()
    original_root_handlers = list(root.handlers)
    logger = logging.getLogger("curie.telemetry.single-pass-json-redaction")
    original_handlers = list(logger.handlers)
    original_level = logger.level
    original_propagate = logger.propagate
    had_preserve = hasattr(logger, "_curie_preserve_propagated_handlers")
    original_preserve = getattr(logger, "_curie_preserve_propagated_handlers", None)
    original_held_values = telemetry_redact._held_values
    original_held_literals = telemetry_redact._held_literals

    calls: list[str] = []
    real_redact = telemetry_redact.redact_text

    def counting_redact(text: str) -> str:
        calls.append(text)
        return real_redact(text)

    monkeypatch.setattr(telemetry_redact, "redact_text", counting_redact)
    monkeypatch.setattr(telemetry_logging, "redact_text", counting_redact)
    stderr = io.StringIO()
    probe = "sk-" + "FAKEFAKEFAKEFAKEFAKEFAKEFAKEFAKE8888"
    try:
        root.handlers[:] = []
        logger.handlers.clear()
        logger.propagate = True
        configure_service_logging(logger, service_name="curie-api", stream=stderr)

        logger.info("plain request %s", "ok")
        assert len(calls) == 1

        calls.clear()
        try:
            raise RuntimeError(f"boom credential={probe}")
        except RuntimeError:
            logger.exception("failed credential=%s", probe)
        assert len(calls) == 2
        lines = [json.loads(line) for line in stderr.getvalue().splitlines()]
        assert probe not in lines[1]["message"]
        assert probe not in lines[1]["exception"]
        assert "[REDACTED:secret_assignment]" in lines[1]["message"]
        assert "[REDACTED:secret_assignment]" in lines[1]["exception"]

        # Direct formatter invocation without RedactingLogFilter still redacts.
        formatter = telemetry_logging._JsonFormatter("curie-api")
        direct_record = logger.makeRecord(
            logger.name, logging.ERROR, "/srv/app.py", 12, "direct %s", (probe,), None
        )
        direct_payload = json.loads(formatter.format(direct_record))
        assert probe not in direct_payload["message"]
        assert "[REDACTED:api_key]" in direct_payload["message"]

        # A held secret registered after RedactingLogFilter ran invalidates reuse.
        held_probe = "FAKE" + "00000000" + "HELD"
        late_record = logger.makeRecord(
            logger.name, logging.INFO, "/srv/app.py", 13, "carrier %s", (held_probe,), None
        )
        assert telemetry_redact.RedactingLogFilter().filter(late_record) is True
        telemetry_redact.register_held_secrets((held_probe,))
        late_payload = json.loads(formatter.format(late_record))
        assert held_probe not in late_payload["message"]
        assert "[REDACTED:held_secret]" in late_payload["message"]
    finally:
        telemetry_redact._held_values = original_held_values
        telemetry_redact._held_literals = original_held_literals
        root.handlers[:] = original_root_handlers
        logger.handlers[:] = original_handlers
        logger.setLevel(original_level)
        logger.propagate = original_propagate
        if had_preserve:
            logger._curie_preserve_propagated_handlers = original_preserve  # type: ignore[attr-defined]
        else:
            del logger._curie_preserve_propagated_handlers  # type: ignore[attr-defined]


def test_otlp_pathname_cache_reuses_entries_and_invalidates_for_new_held_secrets(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from curie_telemetry import logging as telemetry_logging
    from curie_telemetry import redact as telemetry_redact

    original_held_values = telemetry_redact._held_values
    original_held_literals = telemetry_redact._held_literals
    telemetry_logging._redacted_otlp_pathname.cache_clear()

    path_calls: list[str] = []
    real_redact = telemetry_logging.redact_text

    def counting_redact(text: str) -> str:
        if text.startswith("/srv/curie/"):
            path_calls.append(text)
        return real_redact(text)

    monkeypatch.setattr(telemetry_logging, "redact_text", counting_redact)
    logger = logging.getLogger("curie.telemetry.pathname-cache")
    probe_segment = "FAKE" + "00000000" + "PATH"
    pathname = f"/srv/curie/{probe_segment}/module.py"
    try:
        first = logger.makeRecord(logger.name, logging.INFO, pathname, 1, "msg", (), None)
        second = logger.makeRecord(logger.name, logging.INFO, pathname, 2, "msg", (), None)
        safe_first = telemetry_logging._otlp_safe_record(first)
        safe_second = telemetry_logging._otlp_safe_record(second)
        assert safe_first.pathname == pathname
        assert safe_second.pathname == pathname
        assert path_calls == [pathname]

        telemetry_redact.register_held_secrets((probe_segment,))
        third = logger.makeRecord(logger.name, logging.INFO, pathname, 3, "msg", (), None)
        safe_third = telemetry_logging._otlp_safe_record(third)
        assert probe_segment not in safe_third.pathname
        assert safe_third.pathname == "/srv/curie/[REDACTED:held_secret]/module.py"
        assert path_calls == [pathname, pathname]
    finally:
        telemetry_redact._held_values = original_held_values
        telemetry_redact._held_literals = original_held_literals
        telemetry_logging._redacted_otlp_pathname.cache_clear()
