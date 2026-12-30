"""Mutation tests for the pre-upgrade drain gate (issue #2010)."""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import logging
from typing import Any

import curie_worker.upgrade_drain as _drain_mod
import pytest
from curie_worker.config import WorkerConfig
from curie_worker.upgrade_drain import (
    DrainOutcome,
    UpgradeDrainGate,
    _attest_recorded_drain,
    _hook_revision,
    _observed_arg,
    _read_claim_status,
    _record_drain_success,
    _success_record_matches,
    main,
    run_gate,
)
from redis.exceptions import ResponseError

# --- fixtures and fakes -------------------------------------------------------


def _config(**overrides: object) -> WorkerConfig:
    base: dict[str, object] = {
        "stream": "s-runs",
        "consumer_group": "g-runs",
        "eval_stream": "s-evals",
        "eval_consumer_group": "g-evals",
        "key_prefix": "curie:test",
        "installation_id": "",
        "upgrade_drain_timeout_s": 5.0,
        "upgrade_drain_poll_interval_s": 0.5,
        "upgrade_quiesce_ttl_s": 30.0,
    }
    base.update(overrides)
    return WorkerConfig(**base)


class Pipeline:
    __slots__ = ("_computed", "_keys")

    def __init__(self, computed: dict[str, bool]) -> None:
        self._computed = computed
        self._keys: list[str] = []

    async def __aenter__(self) -> Pipeline:
        return self

    async def __aexit__(self, *exc: object) -> bool:
        return False

    def exists(self, key: str) -> None:
        self._keys.append(key)

    async def execute(self) -> list[bool]:
        return [key in self._computed for key in self._keys]


class FakeRedis:
    def __init__(self) -> None:
        self.eval_calls: list[tuple[Any, ...]] = []
        self.set_calls: list[tuple[Any, ...]] = []
        self.delete_calls: list[tuple[str, ...]] = []
        self.exists_calls: list[str] = []
        self.piped_keys: list[str] = []
        self.aclose_calls = 0
        self.eval_result: Any = 1
        self.set_result: Any = "OK"
        self.set_error: BaseException | None = None
        self.delete_result: Any = 0
        self.exists_result: Any = False
        self.get_result: Any = None
        self.get_error: BaseException | None = None
        self.pttl_result: Any = 10_000
        self.pttl_error: BaseException | None = None
        self.xpending_results: list[Any] = []
        self.xpending_calls: list[tuple[str, str, str, str, int]] = []
        self.live: set[str] = set()
        self.retry_calls: list[Any] = []

    async def eval(self, script: str, numkeys: int, *args: Any) -> Any:
        self.eval_calls.append((script, numkeys, *args))
        return self.eval_result

    async def set(self, *args: Any, **kwargs: Any) -> Any:
        self.set_calls.append((*args, kwargs))
        if self.set_error is not None:
            raise self.set_error
        return self.set_result

    async def delete(self, *keys: str) -> Any:
        self.delete_calls.append(tuple(keys))
        return self.delete_result

    async def exists(self, *keys: str) -> Any:
        self.exists_calls.extend(keys)
        return self.exists_result

    async def get(self, key: str) -> Any:
        if self.get_error is not None:
            raise self.get_error
        return self.get_result

    async def pttl(self, key: str) -> Any:
        if self.pttl_error is not None:
            raise self.pttl_error
        return self.pttl_result

    async def xpending_range(self, stream: str, group: str, min: str, max: str, count: int) -> Any:
        self.xpending_calls.append((stream, group, min, max, count))
        index = len(self.xpending_calls) - 1
        result = self.xpending_results[index] if index < len(self.xpending_results) else []
        if isinstance(result, BaseException):
            raise result
        return result

    def pipeline(self, *, transaction: bool = True) -> Pipeline:
        assert transaction is False
        return Pipeline(self.live)

    def set_retry(self, retry: Any) -> None:
        self.retry_calls.append(retry)

    async def aclose(self) -> None:
        self.aclose_calls += 1


class FakeTime:
    def __init__(self, *values: float) -> None:
        self._values = list(values)
        self.calls = 0

    def monotonic(self) -> float:
        self.calls += 1
        if not self._values:
            raise AssertionError("FakeTime ran out of values")
        return self._values.pop(0)


class Recorder:
    """A gate whose network verbs are swapped for in-memory recorders."""

    def __init__(self) -> None:
        self.quiesce_calls: list[float | None] = []
        self.clear_calls = 0
        self.unsettled_results: list[tuple[str, ...]] = []
        self.renew_error: BaseException | None = None
        self.unsettled_wait: asyncio.Event | None = None
        self.waiter_args: list[tuple[float, float]] = []

    def gate(self) -> UpgradeDrainGate:
        gate = UpgradeDrainGate(FakeRedis(), _config())

        async def request_quiesce(*, ttl_s: float | None = None) -> None:
            self.quiesce_calls.append(ttl_s)

        async def clear_quiesce() -> None:
            self.clear_calls += 1

        async def unsettled_deliveries() -> tuple[str, ...]:
            if self.unsettled_wait is not None:
                await self.unsettled_wait.wait()
            if self.unsettled_results:
                return self.unsettled_results.pop(0)
            return ()

        async def _renew_lease(lease: float) -> None:
            if self.renew_error is not None:
                raise self.renew_error

        gate.request_quiesce = request_quiesce  # type: ignore[method-assign]
        gate.clear_quiesce = clear_quiesce  # type: ignore[method-assign]
        gate.unsettled_deliveries = unsettled_deliveries  # type: ignore[method-assign]
        gate._renew_lease = _renew_lease  # type: ignore[method-assign]
        return gate


class FakeGate:
    def __init__(self, outcome: Any) -> None:
        self._outcome = outcome
        self.clear_calls = 0

    async def await_drained(self) -> Any:
        if isinstance(self._outcome, BaseException):
            raise self._outcome
        return self._outcome

    async def clear_quiesce(self) -> None:
        self.clear_calls += 1


class FakeRenew:
    def __init__(self, result: Any = "renewed", error: BaseException | None = None) -> None:
        self.result = result
        self.error = error
        self.calls: list[tuple[Any, ...]] = []

    async def __call__(self, redis: Any, keys: Any, revision: Any, ttl_ms: Any) -> Any:
        self.calls.append((redis, keys, revision, ttl_ms))
        if self.error is not None:
            raise self.error
        return self.result


class RecorderCalls:
    def __init__(self, result_value: Any = None) -> None:
        self.calls: list[tuple[Any, ...]] = []
        self.error: BaseException | None = None
        self.result_value = result_value

    async def __call__(self, *args: Any) -> Any:
        self.calls.append(args)
        if self.error is not None:
            raise self.error
        return self.result_value


@contextlib.contextmanager
def _patched(monkeypatch: pytest.MonkeyPatch, **attrs: Any):
    for name, value in attrs.items():
        monkeypatch.setattr(_drain_mod, name, value)
    yield


# --- request_quiesce ----------------------------------------------------------


def test_request_quiesce_explicit_ttl_overrides_config() -> None:
    async def go() -> None:
        redis = FakeRedis()
        config = _config(upgrade_quiesce_ttl_s=999.0)
        await UpgradeDrainGate(redis, config).request_quiesce(ttl_s=2.5)
        assert redis.eval_calls[0][-1] == 2500

    asyncio.run(go())


def test_request_quiesce_ttl_is_floored_at_one_millisecond() -> None:
    async def go() -> None:
        redis = FakeRedis()
        await UpgradeDrainGate(redis, _config(upgrade_quiesce_ttl_s=0.00001)).request_quiesce()
        assert redis.eval_calls[0][-1] == 1

    asyncio.run(go())


@pytest.mark.parametrize("written", ["1"])
def test_request_quiesce_only_accepts_exactly_one(written: Any) -> None:
    async def go() -> None:
        redis = FakeRedis()
        redis.eval_result = written
        with pytest.raises(_drain_mod.QuiesceWriteRefused):
            await UpgradeDrainGate(redis, _config()).request_quiesce()

    asyncio.run(go())


def test_revision_reserved_zero_never_supersedes_a_positive_hook() -> None:
    assert UpgradeDrainGate(FakeRedis(), _config())._revision() == 0
    positive = _config(upgrade_revision=3, installation_id="x")
    assert UpgradeDrainGate(FakeRedis(), positive)._revision() == 3


# --- claim_status / _parse_marker ---------------------------------------------


def test_claim_status_unknown_when_the_marker_read_fails() -> None:
    async def go() -> None:
        redis = FakeRedis()
        redis.get_error = RuntimeError("unreachable")
        assert await UpgradeDrainGate(redis, _config()).claim_status() == {
            "state": "unknown",
            "since": None,
            "revision": None,
        }

    asyncio.run(go())


def test_claim_status_omits_ttl_when_pttl_errors() -> None:
    async def go() -> None:
        redis = FakeRedis()
        redis.get_result = '{"since":"2026-01-01T00:00:00+00:00","revision":4}'
        redis.pttl_error = RuntimeError("pttl failed")
        status = await UpgradeDrainGate(redis, _config()).claim_status()
        assert status == {
            "state": "quiescing",
            "since": "2026-01-01T00:00:00+00:00",
            "revision": 4,
        }
        assert "ttl_seconds" not in status

    asyncio.run(go())


@pytest.mark.parametrize(
    ("pttl", "expected"),
    [
        (0, None),
        (-1, None),
        (1001, 2),
    ],
)
def test_claim_status_ttl_seconds_ceiling_only_for_positive_int(
    pttl: Any, expected: int | None
) -> None:
    async def go() -> None:
        redis = FakeRedis()
        redis.get_result = '{"since":"2026-01-01T00:00:00+00:00","revision":4}'
        redis.pttl_result = pttl
        status = await UpgradeDrainGate(redis, _config()).claim_status()
        assert status.get("ttl_seconds") == expected
        if expected is None:
            assert "ttl_seconds" not in status

    asyncio.run(go())


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        (
            '{"since":"2026-01-01T00:00:00+02:00","revision":4}',
            {"state": "quiescing", "since": None, "revision": None},
        ),
        (
            '{"since":"2026-01-01T00:00:00+00:00","revision":true}',
            {"state": "quiescing", "since": None, "revision": None},
        ),
        (
            '{"since":"2026-01-01T00:00:00+00:00","revision":-1}',
            {"state": "quiescing", "since": None, "revision": None},
        ),
        (
            '{"since":"2026-01-01T00:00:00+00:00","revision":0}',
            {"state": "quiescing", "since": "2026-01-01T00:00:00+00:00", "revision": 0},
        ),
    ],
)
def test_parse_marker_requires_utc_and_a_non_negative_int_revision(
    raw: str, expected: dict[str, object]
) -> None:
    assert UpgradeDrainGate._parse_marker(raw) == expected


# --- _lanes / unsettled_deliveries --------------------------------------------


def test_pel_paging_cursor_continues_until_a_short_page() -> None:
    async def go() -> None:
        config = _config()
        redis = FakeRedis()
        first_page = [{"message_id": f"1-{i}"} for i in range(256)]
        second_page = [{"message_id": "2-0"}]
        redis.xpending_results = [first_page, second_page]
        redis.live = {config.delivery_lease_key("s-runs", "g-runs", "2-0")}

        found = await UpgradeDrainGate(redis, config).unsettled_deliveries()
        assert found == ("s-runs/g-runs/2-0",)
        calls = redis.xpending_calls
        assert calls[0] == ("s-runs", "g-runs", "-", "+", 256)
        # A full page advances the cursor with an exclusive bound on the last id.
        assert calls[1] == ("s-runs", "g-runs", "(1-255", "+", 256)
        # The second (short) page ends the lane; the eval lane is still read once.
        assert calls[2] == ("s-evals", "g-evals", "-", "+", 256)

    asyncio.run(go())


def test_unsettled_deliveries_sorts_across_both_lanes() -> None:
    async def go() -> None:
        config = _config()
        redis = FakeRedis()
        redis.xpending_results = [
            [{"message_id": "2-0"}],
            [{"message_id": "1-0"}],
        ]
        redis.live = {
            config.delivery_lease_key("s-runs", "g-runs", "2-0"),
            config.delivery_lease_key("s-evals", "g-evals", "1-0"),
        }
        found = await UpgradeDrainGate(redis, config).unsettled_deliveries()
        assert found == ("s-evals/g-evals/1-0", "s-runs/g-runs/2-0")

    asyncio.run(go())


def test_a_non_nogroup_response_error_propagates() -> None:
    async def go() -> None:
        redis = FakeRedis()
        redis.xpending_results = [ResponseError("WRONGTYPE Operation against a key")]
        with pytest.raises(ResponseError, match="WRONGTYPE"):
            await UpgradeDrainGate(redis, _config()).unsettled_deliveries()

    asyncio.run(go())


# --- await_drained ------------------------------------------------------------


def test_await_drained_clean_drain_leases_then_hands_off(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def go() -> None:
        recorder = Recorder()
        gate = recorder.gate()
        with _patched(
            monkeypatch,
            quiesce_lease_s=lambda _c: 0.25,
            time=FakeTime(100.0, 100.5),
        ):
            outcome = await gate.await_drained()
        assert outcome == DrainOutcome(drained=True, remaining=(), waited_s=0.5)
        assert outcome.drained is True
        assert outcome.remaining == ()
        # First the short waiting lease, then the 300 s handoff.
        assert recorder.quiesce_calls == [0.25, 300.0]
        assert recorder.clear_calls == 0

    asyncio.run(go())


def test_await_drained_refusal_keeps_the_waiting_lease_without_handoff(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def go() -> None:
        recorder = Recorder()
        recorder.unsettled_results = [("a/b/c",)]
        gate = recorder.gate()
        with _patched(
            monkeypatch,
            quiesce_lease_s=lambda _c: 0.25,
            time=FakeTime(100.0, 100.0, 100.75),
        ):
            outcome = await gate.await_drained(timeout_s=0.0)
        assert outcome.drained is False
        assert outcome.remaining == ("a/b/c",)
        assert outcome.waited_s == 0.75
        assert recorder.quiesce_calls == [0.25]
        assert recorder.clear_calls == 0

    asyncio.run(go())


def test_await_drained_explicit_timeout_and_interval_override_config(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def go() -> None:
        recorder = Recorder()
        gate = recorder.gate()
        captured: list[tuple[float, float]] = []

        async def capture(deadline: float, interval: float) -> tuple[str, ...]:
            captured.append((deadline, interval))
            return ()

        gate._wait_settled = capture  # type: ignore[method-assign]
        with _patched(
            monkeypatch,
            quiesce_lease_s=lambda _c: 0.1,
            time=FakeTime(10.0, 10.0),
        ):
            await gate.await_drained(timeout_s=2.0, poll_interval_s=0.125)
        assert captured == [(12.0, 0.125)]

    asyncio.run(go())


def test_await_drained_reports_a_heartbeat_that_ends_without_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def go() -> None:
        recorder = Recorder()
        recorder.unsettled_wait = asyncio.Event()
        gate = recorder.gate()
        with _patched(monkeypatch, quiesce_lease_s=lambda _c: 0.1):
            with pytest.raises(RuntimeError, match="heartbeat stopped unexpectedly"):
                await gate.await_drained()

    asyncio.run(go())


# --- _renew_lease / _wait_settled ---------------------------------------------


def test_renew_lease_sleeps_a_third_of_the_lease_then_renews(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def go() -> None:
        redis = FakeRedis()
        gate = UpgradeDrainGate(redis, _config())
        sleeps: list[float] = []
        calls = 0

        async def fake_sleep(delay: float) -> None:
            sleeps.append(delay)
            nonlocal calls
            calls += 1
            if calls >= 3:
                raise asyncio.CancelledError

        monkeypatch.setattr(asyncio, "sleep", fake_sleep)
        with pytest.raises(asyncio.CancelledError):
            await gate._renew_lease(0.9)
        assert sleeps == [pytest.approx(0.3), pytest.approx(0.3), pytest.approx(0.3)]
        assert [call[-1] for call in redis.eval_calls] == [900, 900]

    asyncio.run(go())


class _SleepRecorder:
    def __init__(self) -> None:
        self.calls: list[float] = []

    async def __call__(self, delay: float) -> None:
        self.calls.append(delay)


def test_wait_settled_logs_the_singular_form(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    sleep = _SleepRecorder()

    async def go() -> None:
        recorder = Recorder()
        recorder.unsettled_results = [("a/b/c",), ()]
        gate = recorder.gate()
        with _patched(monkeypatch, time=FakeTime(100.0)):
            monkeypatch.setattr(_drain_mod.asyncio, "sleep", sleep)
            caplog.set_level(logging.INFO)
            assert await gate._wait_settled(deadline=105.0, interval=5.0) == ()

    asyncio.run(go())
    messages = [record.getMessage() for record in caplog.records]
    assert messages == ["upgrade drain waiting on 1 in-flight delivery: a/b/c"]


def test_wait_settled_logs_the_plural_form(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    sleep = _SleepRecorder()

    async def go() -> None:
        recorder = Recorder()
        recorder.unsettled_results = [("a/b/c", "d/e/f"), ()]
        gate = recorder.gate()
        with _patched(monkeypatch, time=FakeTime(100.0)):
            monkeypatch.setattr(_drain_mod.asyncio, "sleep", sleep)
            caplog.set_level(logging.INFO)
            assert await gate._wait_settled(deadline=105.0, interval=5.0) == ()

    asyncio.run(go())
    messages = [record.getMessage() for record in caplog.records]
    assert messages == ["upgrade drain waiting on 2 in-flight deliveries: a/b/c, d/e/f"]


def test_wait_settled_sleeps_the_smaller_of_interval_and_remaining(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    sleep = _SleepRecorder()

    async def go() -> None:
        recorder = Recorder()
        recorder.unsettled_results = [("a/b/c",), ()]
        gate = recorder.gate()
        with _patched(monkeypatch, time=FakeTime(100.0)):
            monkeypatch.setattr(_drain_mod.asyncio, "sleep", sleep)
            await gate._wait_settled(deadline=103.0, interval=5.0)

    asyncio.run(go())
    assert sleep.calls[-1] == 3.0


# --- _hook_revision / _success_record_matches ---------------------------------


def test_hook_revision_treats_unset_as_zero() -> None:
    assert _hook_revision(_config(upgrade_revision=None)) == 0
    assert _hook_revision(_config(upgrade_revision=4)) == 4


@pytest.mark.parametrize(
    ("raw", "revision", "expected"),
    [
        ('{"revision":4}', 5, False),
        ('{"revision":4.0}', 4, False),
        ("[]", 4, False),
        (b"\xff\xfe", 4, False),
    ],
)
def test_success_record_matches_only_this_integer_revision(
    raw: Any, revision: int, expected: bool
) -> None:
    assert _success_record_matches(raw, revision) is expected


# --- _record_drain_success ----------------------------------------------------


def test_record_drain_success_sets_exact_payload_and_px() -> None:
    async def go() -> None:
        redis = FakeRedis()
        config = _config(upgrade_revision=4, upgrade_quiesce_ttl_s=30.0)
        await _record_drain_success(redis, config)
        assert len(redis.set_calls) == 1
        key, payload, kwargs = redis.set_calls[0]
        assert key == config.upgrade_drain_success_key()
        assert payload == '{"revision":4}'
        assert kwargs == {"px": 30000}

    asyncio.run(go())


def test_record_drain_success_px_is_floored_at_one_millisecond() -> None:
    async def go() -> None:
        redis = FakeRedis()
        config = _config(upgrade_quiesce_ttl_s=0.00001)
        await _record_drain_success(redis, config)
        assert redis.set_calls[0][2] == {"px": 1}

    asyncio.run(go())


# --- _attest_recorded_drain ---------------------------------------------------


def test_attest_refuses_when_the_record_cannot_be_read(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    async def go() -> None:
        redis = FakeRedis()
        redis.get_error = RuntimeError("unreachable")
        renew = FakeRenew()
        with _patched(monkeypatch, renew_pause=renew):
            caplog.set_level(logging.ERROR)
            assert await _attest_recorded_drain(redis, _config(upgrade_revision=4)) == 1
        assert renew.calls == []

    asyncio.run(go())
    assert any("could not be read" in record.getMessage() for record in caplog.records)


def test_attest_refuses_a_missing_record_without_renewing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def go() -> None:
        redis = FakeRedis()
        redis.get_result = None
        renew = FakeRenew()
        with _patched(monkeypatch, renew_pause=renew):
            assert await _attest_recorded_drain(redis, _config(upgrade_revision=4)) == 1
        assert renew.calls == []

    asyncio.run(go())


def test_attest_refuses_a_foreign_record_without_renewing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def go() -> None:
        redis = FakeRedis()
        redis.get_result = '{"revision":5}'
        renew = FakeRenew()
        with _patched(monkeypatch, renew_pause=renew):
            assert await _attest_recorded_drain(redis, _config(upgrade_revision=4)) == 1
        assert renew.calls == []

    asyncio.run(go())


def test_attest_renews_with_marker_keys_and_handoff_lease(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def go() -> None:
        redis = FakeRedis()
        redis.get_result = '{"revision":4}'
        renew = FakeRenew("renewed")
        config = _config(installation_id="acme", upgrade_revision=4, upgrade_legacy_quiesce=True)
        with _patched(monkeypatch, renew_pause=renew):
            assert await _attest_recorded_drain(redis, config) == 0
        assert len(renew.calls) == 1
        _redis, keys, revision, ttl_ms = renew.calls[0]
        assert keys == ("curie:test:upgrade:quiesce:acme", "curie:test:upgrade:quiesce")
        assert revision == 4
        assert ttl_ms == 300_000

    asyncio.run(go())


def test_attest_refuses_when_renewal_raises(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def go() -> None:
        redis = FakeRedis()
        redis.get_result = '{"revision":4}'
        renew = FakeRenew(error=RuntimeError("valkey"))
        with _patched(monkeypatch, renew_pause=renew):
            assert await _attest_recorded_drain(redis, _config(upgrade_revision=4)) == 1

    asyncio.run(go())


@pytest.mark.parametrize("outcome", ["absent"])
def test_attest_refuses_absent_or_foreign_authority(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    outcome: str,
) -> None:
    async def go() -> None:
        redis = FakeRedis()
        redis.get_result = '{"revision":4}'
        renew = FakeRenew(outcome)
        with _patched(monkeypatch, renew_pause=renew):
            caplog.set_level(logging.ERROR)
            assert await _attest_recorded_drain(redis, _config(upgrade_revision=4)) == 1

    asyncio.run(go())
    expected = (
        "refusing the upgrade: the recorded drain's pause authority is "
        f"{outcome} and nothing was rolled."
    )
    assert expected in [record.getMessage() for record in caplog.records]


# --- run_gate -----------------------------------------------------------------


def _patch_client(monkeypatch: pytest.MonkeyPatch, redis: FakeRedis) -> None:
    monkeypatch.setattr(_drain_mod, "_client", lambda _config: redis)


def test_run_gate_release_clears_then_deletes_the_success_record(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    async def go() -> None:
        redis = FakeRedis()
        _patch_client(monkeypatch, redis)
        config = _config(upgrade_revision=4)
        assert await run_gate(config, mode="release") == 0
        assert len(redis.eval_calls) == 1
        assert redis.eval_calls[0][0] is _drain_mod._CLEAR_OWNED_MARKER_LUA
        assert redis.delete_calls == [(config.upgrade_drain_success_key(),)]
        # Release does not install the one-shot retry policy.
        assert redis.retry_calls == []
        assert redis.aclose_calls == 1

    caplog.set_level(logging.INFO)
    asyncio.run(go())
    messages = [record.getMessage() for record in caplog.records]
    assert (
        "upgrade quiesce release processing completed; run with --mode status "
        "to confirm the current claim state"
    ) in messages


def test_run_gate_attest_delegates_and_returns_its_exit_code(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def go() -> None:
        redis = FakeRedis()
        _patch_client(monkeypatch, redis)
        calls = RecorderCalls(7)
        with _patched(monkeypatch, _attest_recorded_drain=calls):
            assert await run_gate(_config(), mode="attest") == 7
        assert len(calls.calls) == 1
        assert calls.calls[0][0] is redis

    asyncio.run(go())


def test_run_gate_hold_renews_with_the_configured_roll_hold(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    async def go() -> None:
        redis = FakeRedis()
        _patch_client(monkeypatch, redis)
        renew = FakeRenew("renewed")
        config = _config(
            installation_id="acme",
            upgrade_revision=4,
            upgrade_legacy_quiesce=True,
            upgrade_quiesce_ttl_s=1800.0,
        )
        with _patched(monkeypatch, renew_pause=renew):
            assert await run_gate(config, mode="hold") == 0
        _redis, keys, revision, ttl_ms = renew.calls[0]
        assert keys == ("curie:test:upgrade:quiesce:acme", "curie:test:upgrade:quiesce")
        assert revision == 4
        assert ttl_ms == 1_800_000

    caplog.set_level(logging.INFO)
    asyncio.run(go())
    messages = [record.getMessage() for record in caplog.records]
    assert "upgrade roll hold renewed for revision 4" in messages


@pytest.mark.parametrize("outcome", ["absent"])
def test_run_gate_hold_refuses_absent_or_foreign_authority(
    monkeypatch: pytest.MonkeyPatch, outcome: str
) -> None:
    async def go() -> None:
        redis = FakeRedis()
        _patch_client(monkeypatch, redis)
        with _patched(monkeypatch, renew_pause=FakeRenew(outcome)):
            assert await run_gate(_config(upgrade_revision=4), mode="hold") == 1
        assert redis.aclose_calls == 1

    asyncio.run(go())


def test_run_gate_hold_refuses_when_renewal_raises(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def go() -> None:
        redis = FakeRedis()
        _patch_client(monkeypatch, redis)
        renew = FakeRenew(error=RuntimeError("valkey"))
        with _patched(monkeypatch, renew_pause=renew):
            assert await run_gate(_config(upgrade_revision=4), mode="hold") == 1

    asyncio.run(go())


def test_run_gate_refused_drain_clears_and_returns_one(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    async def go() -> None:
        redis = FakeRedis()
        _patch_client(monkeypatch, redis)
        fake_gate = FakeGate(DrainOutcome(drained=False, remaining=("a/b/c",), waited_s=1.0))
        recorded = RecorderCalls()
        with _patched(
            monkeypatch,
            UpgradeDrainGate=lambda _r, _c: fake_gate,
            _record_drain_success=recorded,
        ):
            assert await run_gate(_config(), mode="drain") == 1
        assert fake_gate.clear_calls == 1
        assert recorded.calls == []
        assert redis.aclose_calls == 1

    caplog.set_level(logging.ERROR)
    asyncio.run(go())
    messages = [record.getMessage() for record in caplog.records]
    assert (
        "refusing the upgrade: 1 delivery is still in flight after 1.0s (a/b/c). "
        "Nothing was rolled and the fleet is claiming again; retry once these "
        "settle, or raise worker.upgradeDrain.timeoutSeconds."
    ) in messages


def test_run_gate_refusal_logs_the_plural_delivery_form(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    async def go() -> None:
        redis = FakeRedis()
        _patch_client(monkeypatch, redis)
        fake_gate = FakeGate(
            DrainOutcome(drained=False, remaining=("a/b/c", "d/e/f"), waited_s=2.5)
        )
        with _patched(monkeypatch, UpgradeDrainGate=lambda _r, _c: fake_gate):
            assert await run_gate(_config(), mode="drain") == 1

    caplog.set_level(logging.ERROR)
    asyncio.run(go())
    messages = [record.getMessage() for record in caplog.records]
    assert (
        "refusing the upgrade: 2 deliveries are still in flight after 2.5s "
        "(a/b/c, d/e/f). Nothing was rolled and the fleet is claiming again; "
        "retry once these settle, or raise worker.upgradeDrain.timeoutSeconds."
    ) in messages


def test_run_gate_fenced_quiesce_returns_one_without_clearing(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    async def go() -> None:
        redis = FakeRedis()
        _patch_client(monkeypatch, redis)
        fake_gate = FakeGate(_drain_mod.QuiesceWriteRefused("fenced"))
        with _patched(monkeypatch, UpgradeDrainGate=lambda _r, _c: fake_gate):
            assert await run_gate(_config(), mode="drain") == 1
        # A fenced write never took authority, so there is nothing to clear.
        assert fake_gate.clear_calls == 0

    caplog.set_level(logging.ERROR)
    asyncio.run(go())
    messages = [record.getMessage() for record in caplog.records]
    assert (
        "refusing the upgrade: quiesce marker write was fenced by a higher "
        "revision; workers were never asked to stop claiming. Nothing was rolled."
    ) in messages


def test_run_gate_clears_before_propagating_an_unreadable_lane(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def go() -> None:
        redis = FakeRedis()
        _patch_client(monkeypatch, redis)
        fake_gate = FakeGate(RuntimeError("lane unreadable"))
        with _patched(monkeypatch, UpgradeDrainGate=lambda _r, _c: fake_gate):
            with pytest.raises(RuntimeError, match="lane unreadable"):
                await run_gate(_config(), mode="drain")
        assert fake_gate.clear_calls == 1
        assert redis.aclose_calls == 1

    asyncio.run(go())


def test_run_gate_cancelled_drain_clears_and_returns_one(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def go() -> None:
        redis = FakeRedis()
        _patch_client(monkeypatch, redis)

        class CancelledGate(FakeGate):
            async def await_drained(self) -> Any:
                raise asyncio.CancelledError

        fake_gate = CancelledGate(None)
        recorded = RecorderCalls()
        with _patched(
            monkeypatch,
            UpgradeDrainGate=lambda _r, _c: fake_gate,
            _record_drain_success=recorded,
        ):
            assert await run_gate(_config(), mode="drain") == 1
        assert fake_gate.clear_calls == 1
        assert recorded.calls == []

    asyncio.run(go())


def test_run_gate_record_and_clear_failure_still_returns_one(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    async def go() -> None:
        redis = FakeRedis()
        _patch_client(monkeypatch, redis)

        class BrokenClearGate(FakeGate):
            async def clear_quiesce(self) -> None:
                self.clear_calls += 1
                raise RuntimeError("clear failed")

        fake_gate = BrokenClearGate(DrainOutcome(drained=True, remaining=(), waited_s=0.1))
        recorded = RecorderCalls()
        recorded.error = RuntimeError("set failed")
        with _patched(
            monkeypatch,
            UpgradeDrainGate=lambda _r, _c: fake_gate,
            _record_drain_success=recorded,
        ):
            assert await run_gate(_config(), mode="drain") == 1
        assert fake_gate.clear_calls == 1
        assert redis.aclose_calls == 1

    caplog.set_level(logging.ERROR)
    asyncio.run(go())
    messages = [record.getMessage() for record in caplog.records]
    assert (
        "refusing the upgrade: the quiesce marker could not be cleared after the "
        "success record write failed. Nothing was rolled."
    ) in messages


# --- run_gate signal handling -------------------------------------------------


class _Loop:
    """A stand-in event loop recording signal handlers it accepts or refuses."""

    def __init__(self, refuse: tuple[type[BaseException], ...] = ()) -> None:
        self.refuse = refuse
        self.added: list[tuple[int, Any]] = []
        self.removed: list[int] = []

    def add_signal_handler(self, sig: int, callback: Any) -> None:
        if self.refuse:
            raise self.refuse[0]("no signal support")
        self.added.append((sig, callback))

    def remove_signal_handler(self, sig: int) -> bool:
        self.removed.append(sig)
        return True


def test_run_gate_installs_and_removes_sigterm_and_sigint_handlers(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import signal

    async def go() -> None:
        redis = FakeRedis()
        _patch_client(monkeypatch, redis)
        fake_gate = FakeGate(DrainOutcome(drained=True, remaining=(), waited_s=0.1))
        loop = _Loop()
        monkeypatch.setattr(asyncio, "get_running_loop", lambda: loop)
        with _patched(
            monkeypatch,
            UpgradeDrainGate=lambda _r, _c: fake_gate,
            _record_drain_success=RecorderCalls(),
        ):
            assert await run_gate(_config(), mode="drain") == 0
        assert [sig for sig, _callback in loop.added] == [
            signal.SIGTERM,
            signal.SIGINT,
        ]
        assert loop.removed == [signal.SIGTERM, signal.SIGINT]

    asyncio.run(go())


def test_run_gate_tolerates_a_loop_that_cannot_install_signal_handlers(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def go() -> None:
        redis = FakeRedis()
        _patch_client(monkeypatch, redis)
        fake_gate = FakeGate(DrainOutcome(drained=True, remaining=(), waited_s=0.1))
        loop = _Loop(refuse=(NotImplementedError,))
        monkeypatch.setattr(asyncio, "get_running_loop", lambda: loop)
        with _patched(
            monkeypatch,
            UpgradeDrainGate=lambda _r, _c: fake_gate,
            _record_drain_success=RecorderCalls(),
        ):
            assert await run_gate(_config(), mode="drain") == 0
        assert loop.added == []
        assert loop.removed == []

    asyncio.run(go())


# --- _read_claim_status -------------------------------------------------------


def test_read_claim_status_closes_the_client(monkeypatch: pytest.MonkeyPatch) -> None:
    async def go() -> None:
        redis = FakeRedis()
        redis.get_result = '{"since":"2026-01-01T00:00:00+00:00","revision":4}'
        redis.pttl_result = 1000
        monkeypatch.setattr(_drain_mod, "_client", lambda _c: redis)
        status = await _read_claim_status(_config())
        assert status == {
            "state": "quiescing",
            "since": "2026-01-01T00:00:00+00:00",
            "revision": 4,
            "ttl_seconds": 1,
        }
        assert redis.aclose_calls == 1

    asyncio.run(go())


# --- _observed_arg ------------------------------------------------------------


@pytest.mark.parametrize("value", [" True "])
def test_observed_arg_accepts_true(value: str) -> None:
    assert _observed_arg(value) is True


@pytest.mark.parametrize("value", ["1", "unknown"])
def test_observed_arg_rejects_anything_else(value: str) -> None:
    with pytest.raises(argparse.ArgumentTypeError, match="expected true or false"):
        _observed_arg(value)


# --- main ---------------------------------------------------------------------


def test_main_refuses_an_unobserved_installation_before_any_client(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    def never(_config: WorkerConfig) -> Any:
        raise AssertionError("a client was created for an unobserved installation")

    monkeypatch.setattr(_drain_mod, "_client", never)
    caplog.set_level(logging.ERROR)
    assert main(["--mode", "drain", "--installation-id-observed=false"]) == 1
    messages = [record.getMessage() for record in caplog.records]
    assert (
        "refusing drain: installation ID was not observed during the upgrade "
        "render; no Valkey client was created and no marker was mutated"
    ) in messages


def test_main_status_is_allowed_for_an_unobserved_installation(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    async def status(_config: WorkerConfig) -> dict[str, object]:
        return {"state": "claims_enabled", "since": None, "revision": None}

    monkeypatch.setattr(_drain_mod, "_read_claim_status", status)
    assert (
        main(
            [
                "--mode",
                "status",
                "--json",
                "--installation-id-observed=false",
            ]
        )
        == 0
    )
    assert capsys.readouterr().out == '{"state":"claims_enabled","since":null,"revision":null}\n'


def test_main_status_text_logs_the_quiescing_revision_and_expiry(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    async def status(_config: WorkerConfig) -> dict[str, object]:
        return {
            "state": "quiescing",
            "since": "2026-01-01T00:00:00+00:00",
            "revision": 7,
            "ttl_seconds": 5,
        }

    monkeypatch.setattr(_drain_mod, "_read_claim_status", status)
    caplog.set_level(logging.INFO)
    assert main(["--mode", "status", "--with-ttl"]) == 0
    messages = [record.getMessage() for record in caplog.records]
    assert (
        "worker claims are quiescing since 2026-01-01T00:00:00+00:00 for upgrade "
        "revision 7; the marker expires in 5s unless released or renewed"
    ) in messages


def test_main_status_text_does_not_name_a_malformed_marker_revision(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    async def status(_config: WorkerConfig) -> dict[str, object]:
        return {"state": "quiescing", "since": None, "revision": None}

    monkeypatch.setattr(_drain_mod, "_read_claim_status", status)
    caplog.set_level(logging.INFO)
    assert main(["--mode", "status"]) == 0
    messages = [record.getMessage() for record in caplog.records]
    assert "worker claim state: quiescing" in messages


def test_main_dispatches_non_status_modes_to_run_gate(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def fake_run_gate(config: WorkerConfig, *, mode: str) -> int:
        assert mode == "hold"
        return 7

    monkeypatch.setattr(_drain_mod, "run_gate", fake_run_gate)
    assert main(["--mode", "hold"]) == 7
