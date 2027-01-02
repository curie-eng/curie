"""Kill switch + budgets against real Valkey and real Postgres.

Nothing is mocked: the kill test subscribes to the real Valkey channel and
asserts the SET flag and PUBLISH event actually land; the budget test round-trips
through Postgres.
"""

import json
import uuid
from collections.abc import Iterator
from typing import Any

import pytest
import redis
from curie_api.config import get_settings
from curie_internal.keyspace import KILL_CHANNEL, kill_key


@pytest.fixture
def valkey() -> Iterator[redis.Redis]:
    client: redis.Redis = redis.from_url(get_settings().valkey_dsn())
    try:
        yield client
    finally:
        client.close()


def _make_agent(client: Any, headers: dict[str, str]) -> str:
    agent = client.post(
        "/agents",
        json={"name": "kill-agent", "channel": {"kind": "slack", "address": "C000000K01"}},
        headers=headers,
    ).json()
    return str(agent["id"])


def test_kill_sets_flag_and_publishes_event(
    client: Any,
    auth_headers: dict[str, str],
    clean_db: None,
    valkey: redis.Redis,
) -> None:
    agent_id = _make_agent(client, auth_headers)
    key = kill_key(uuid.UUID(agent_id))
    valkey.delete(key)

    pubsub = valkey.pubsub()
    pubsub.subscribe(KILL_CHANNEL)
    pubsub.get_message(timeout=2)  # the subscribe confirmation

    try:
        resp = client.post(f"/agents/{agent_id}/kill", headers=auth_headers)
        assert resp.status_code == 200
        assert resp.json() == {"killed": True}

        # The flag is set with no TTL (persists until resume).
        assert valkey.get(key) == b"1"
        assert valkey.ttl(key) == -1

        # A kill event was published on the channel for this agent.
        _await_event(pubsub, agent_id, "kill")

        # GET reflects the killed state; kill is idempotent.
        assert client.get(f"/agents/{agent_id}/kill", headers=auth_headers).json() == {
            "killed": True
        }
        client.post(f"/agents/{agent_id}/kill", headers=auth_headers)
        assert valkey.get(key) == b"1"

        # Resume clears the flag and publishes a resume event.
        resumed = client.post(f"/agents/{agent_id}/resume", headers=auth_headers)
        assert resumed.json() == {"killed": False}
        assert valkey.exists(key) == 0
        _await_event(pubsub, agent_id, "resume")
        assert client.get(f"/agents/{agent_id}/kill", headers=auth_headers).json() == {
            "killed": False
        }
    finally:
        pubsub.close()
        valkey.delete(key)


def test_reset_thread_queues_a_pending_request(
    client: Any,
    auth_headers: dict[str, str],
    clean_db: None,
    valkey: redis.Redis,
) -> None:
    """#713: the endpoint queues the thread for the worker's maintenance tick
    to drain -- it does not (cannot, from the API process) release the
    sandbox itself. Real Valkey, real SADD, no mocking."""
    from curie_api.threadreset import THREAD_RESET_SET

    agent_id = _make_agent(client, auth_headers)
    valkey.srem(THREAD_RESET_SET, "t-reset-1")
    try:
        resp = client.post(
            f"/agents/{agent_id}/threads/t-reset-1/reset", headers=auth_headers
        )
        assert resp.status_code == 200
        assert resp.json() == {"requested": True, "route_existed": None}
        assert valkey.sismember(THREAD_RESET_SET, "t-reset-1")

        # Idempotent: requesting an already-pending thread again is a no-op.
        again = client.post(
            f"/agents/{agent_id}/threads/t-reset-1/reset", headers=auth_headers
        )
        assert again.status_code == 200
        assert valkey.scard(THREAD_RESET_SET) >= 1
    finally:
        valkey.srem(THREAD_RESET_SET, "t-reset-1")


def test_thread_reset_state_is_pollable_until_the_worker_drains(
    client: Any,
    auth_headers: dict[str, str],
    clean_db: None,
    valkey: redis.Redis,
) -> None:
    """#735: the POST only *queues* a reset; the release lands on the worker's
    maintenance tick, up to reclaim_interval_s (30s) later. GET .../reset exposes
    that pending state (wiring the previously-uncalled ``is_pending``) so the
    operator workflow "reset the thread, then message to confirm" can poll to
    completion instead of adopting the still-live pre-reset sandbox and reading a
    stale answer. Real Valkey, real SADD/SREM, no mocking."""
    from curie_api.threadreset import THREAD_RESET_SET

    agent_id = _make_agent(client, auth_headers)
    thread = "t-reset-poll-1"
    url = f"/agents/{agent_id}/threads/{thread}/reset"
    valkey.srem(THREAD_RESET_SET, thread)
    try:
        # Nothing outstanding yet.
        before = client.get(url, headers=auth_headers)
        assert before.status_code == 200
        assert before.json() == {"requested": False, "route_existed": None}

        # POST enqueues; the poll now reports the reset as still outstanding.
        assert client.post(url, headers=auth_headers).json() == {
            "requested": True,
            "route_existed": None,
        }
        pending = client.get(url, headers=auth_headers)
        assert pending.status_code == 200
        assert pending.json() == {"requested": True, "route_existed": None}

        # Simulate the worker's maintenance tick draining THIS thread's request
        # (it SPOPs the member, then releases the sandbox). The poll then reads
        # False -- the signal the CLI waits on before it reports success.
        valkey.srem(THREAD_RESET_SET, thread)
        released = client.get(url, headers=auth_headers)
        assert released.status_code == 200
        assert released.json() == {"requested": False, "route_existed": None}
    finally:
        valkey.srem(THREAD_RESET_SET, thread)


def test_thread_reset_state_stays_pending_while_release_is_in_progress_or_failed(
    client: Any,
    auth_headers: dict[str, str],
    clean_db: None,
    valkey: redis.Redis,
) -> None:
    """#812 (was #806 incomplete): the worker claims a reset off THREAD_RESET_SET
    (atomic SPOP) and moves it into THREAD_RESET_INFLIGHT_SET for the duration of
    ``release_thread``, clearing it only on success. While the request sits in the
    in-progress set -- the release still running, OR failed/timed out -- GET
    .../reset must still report ``requested: True`` (``is_pending`` reads the union
    of both sets), so the CLI does not report a false ``released: true`` before or
    independent of the actual release. Real Valkey, real SADD/SREM, no mocking."""
    from curie_api.threadreset import THREAD_RESET_INFLIGHT_SET, THREAD_RESET_SET

    agent_id = _make_agent(client, auth_headers)
    thread = "t-reset-inflight-1"
    url = f"/agents/{agent_id}/threads/{thread}/reset"
    valkey.srem(THREAD_RESET_SET, thread)
    valkey.srem(THREAD_RESET_INFLIGHT_SET, thread)
    try:
        # Simulate the worker having SPOPped the request (so it is gone from the
        # request set) and moved it into the in-progress set: the release is
        # underway, or it raised/timed out and was left here.
        valkey.sadd(THREAD_RESET_INFLIGHT_SET, thread)
        assert not valkey.sismember(THREAD_RESET_SET, thread)

        inflight = client.get(url, headers=auth_headers)
        assert inflight.status_code == 200
        # not a false "released"
        assert inflight.json() == {"requested": True, "route_existed": None}

        # Only once the worker confirms the release (SREM from the in-progress
        # set) does the poll read False -- the signal the CLI reports success on.
        valkey.srem(THREAD_RESET_INFLIGHT_SET, thread)
        done = client.get(url, headers=auth_headers)
        assert done.status_code == 200
        assert done.json() == {"requested": False, "route_existed": None}
    finally:
        valkey.srem(THREAD_RESET_SET, thread)
        valkey.srem(THREAD_RESET_INFLIGHT_SET, thread)


def test_thread_reset_state_reports_whether_the_drained_reset_matched_a_route(
    client: Any,
    auth_headers: dict[str, str],
    clean_db: None,
    valkey: redis.Redis,
) -> None:
    """#3699: once the worker has drained a reset it leaves the outcome under
    ``THREAD_RESET_RESULT_PREFIX + thread_key``. GET .../reset reads it only when
    the reset is no longer pending: ``released`` is ``route_existed: true``,
    ``no-route`` is ``route_existed: false`` (the key matched no route, so
    nothing was released), and anything else -- an expired result, or a worker
    that predates the result -- is ``null``. Real Valkey, no mocking."""
    from curie_api.threadreset import (
        THREAD_RESET_INFLIGHT_SET,
        THREAD_RESET_RESULT_PREFIX,
        THREAD_RESET_SET,
    )

    agent_id = _make_agent(client, auth_headers)
    thread = "slack:C0EXAMPLE1:t-reset-result-1"
    url = f"/agents/{agent_id}/threads/{thread}/reset"
    result_key = f"{THREAD_RESET_RESULT_PREFIX}{thread}"

    def cleanup() -> None:
        valkey.srem(THREAD_RESET_SET, thread)
        valkey.srem(THREAD_RESET_INFLIGHT_SET, thread)
        valkey.delete(result_key)

    cleanup()
    try:
        # No result recorded (expired, or a worker that predates it): unknown.
        assert client.get(url, headers=auth_headers).json() == {
            "requested": False,
            "route_existed": None,
        }

        # The worker drained a reset whose key matched no route.
        valkey.set(result_key, "no-route", ex=3600)
        no_route = client.get(url, headers=auth_headers)
        assert no_route.status_code == 200
        assert no_route.json() == {"requested": False, "route_existed": False}

        # The worker drained a reset that released a route.
        valkey.set(result_key, "released", ex=3600)
        released = client.get(url, headers=auth_headers)
        assert released.json() == {"requested": False, "route_existed": True}

        # A value this API does not know is unknown, never a guess.
        valkey.set(result_key, "something-newer", ex=3600)
        assert client.get(url, headers=auth_headers).json() == {
            "requested": False,
            "route_existed": None,
        }

        # While a reset is outstanding the result is withheld, even when an
        # earlier reset's result is still on the key.
        valkey.set(result_key, "no-route", ex=3600)
        valkey.sadd(THREAD_RESET_INFLIGHT_SET, thread)
        assert client.get(url, headers=auth_headers).json() == {
            "requested": True,
            "route_existed": None,
        }
    finally:
        cleanup()


def test_a_new_thread_reset_request_clears_the_previous_result(
    client: Any,
    auth_headers: dict[str, str],
    clean_db: None,
    valkey: redis.Redis,
) -> None:
    """#3699: a fresh request must never read the previous reset's result, so
    the POST deletes the result key before it queues the request."""
    from curie_api.threadreset import THREAD_RESET_RESULT_PREFIX, THREAD_RESET_SET

    agent_id = _make_agent(client, auth_headers)
    thread = "slack:C0EXAMPLE1:t-reset-result-2"
    url = f"/agents/{agent_id}/threads/{thread}/reset"
    result_key = f"{THREAD_RESET_RESULT_PREFIX}{thread}"
    valkey.srem(THREAD_RESET_SET, thread)
    valkey.set(result_key, "no-route", ex=3600)
    try:
        resp = client.post(url, headers=auth_headers)
        assert resp.status_code == 200
        assert resp.json() == {"requested": True, "route_existed": None}
        assert valkey.exists(result_key) == 0
        assert valkey.sismember(THREAD_RESET_SET, thread)

        # The worker has not answered the new request yet: once it is no longer
        # pending the caller still sees "unknown", not the stale no-route.
        valkey.srem(THREAD_RESET_SET, thread)
        assert client.get(url, headers=auth_headers).json() == {
            "requested": False,
            "route_existed": None,
        }
    finally:
        valkey.srem(THREAD_RESET_SET, thread)
        valkey.delete(result_key)


def test_reset_thread_requires_a_real_agent(
    client: Any, auth_headers: dict[str, str], clean_db: None
) -> None:
    missing = "/agents/00000000-0000-0000-0000-000000000000/threads/t-x/reset"
    assert client.post(missing, headers=auth_headers).status_code == 404
    # The poll surface (#735) is scoped to a real agent the same way.
    assert client.get(missing, headers=auth_headers).status_code == 404


def _budget(usd: float | None, tokens: int | None) -> dict[str, Any]:
    """A budget as the API answers it: the old name repeats the new one's value."""

    return {"max_usd_per_run": usd, "max_usd_per_day": usd, "max_output_tokens_per_run": tokens}


@pytest.mark.parametrize("name", ["max_usd_per_run", "max_usd_per_day"])
def test_budget_round_trips_through_postgres_under_both_names(
    client: Any, auth_headers: dict[str, str], clean_db: None, name: str
) -> None:
    url = f"/agents/{_make_agent(client, auth_headers)}/budget"

    # Defaults are null until set.
    assert client.get(url, headers=auth_headers).json() == _budget(None, None)

    put = client.put(
        url, json={name: 5.0, "max_output_tokens_per_run": 1000}, headers=auth_headers
    )
    assert put.status_code == 200
    assert put.json() == _budget(5.0, 1000)

    # Persisted: a fresh GET reads it back from the database, and its body can be sent back.
    read = client.get(url, headers=auth_headers).json()
    assert read == _budget(5.0, 1000)
    assert client.put(url, json=read, headers=auth_headers).json() == read

    assert client.put(url, json={name: None}, headers=auth_headers).json() == _budget(None, None)


@pytest.mark.parametrize(("new", "old"), [(5, 9), (None, 9), (5, None)])
def test_two_different_usd_limits_are_refused_and_change_nothing(
    client: Any, auth_headers: dict[str, str], clean_db: None, new: int | None, old: int | None
) -> None:
    url = f"/agents/{_make_agent(client, auth_headers)}/budget"
    client.put(url, json={"max_usd_per_run": 7}, headers=auth_headers)

    refused = client.put(
        url, json={"max_usd_per_run": new, "max_usd_per_day": old}, headers=auth_headers
    )

    assert refused.status_code == 422, refused.text
    assert "two names for one limit" in refused.json()["detail"][0]["msg"]
    assert client.get(url, headers=auth_headers).json() == _budget(7.0, None)


def test_budget_rejects_non_positive(
    client: Any, auth_headers: dict[str, str], clean_db: None
) -> None:
    agent_id = _make_agent(client, auth_headers)
    resp = client.put(
        f"/agents/{agent_id}/budget",
        json={"max_usd_per_day": -1},
        headers=auth_headers,
    )
    assert resp.status_code == 422


@pytest.mark.parametrize(
    ("body", "said"),
    [
        # A misspelled or newer name used to clear both limits without a word.
        ('{"max_usd_per_week": 9}', "Unknown budget field: max_usd_per_week. Nothing was changed."),
        ('{"max_usd_per_day": 9, "limit": 9}', "Unknown budget field: limit. Nothing was changed."),
        # Python's JSON reader takes these; the sandbox would not boot with them.
        ('{"max_usd_per_day": Infinity}', "finite number"),
        ('{"max_usd_per_day": 1e999}', "finite number"),
        ('{"max_usd_per_day": NaN}', "finite number"),
        ('{"max_usd_per_run": Infinity}', "finite number"),
        ('{"max_usd_per_week": Infinity}', "Unknown budget field: max_usd_per_week."),
        ('{"max_usd_per_week": [1e999]}', "Unknown budget field: max_usd_per_week."),
        ('{"max_usd_per_day": [1e999]}', "valid number"),
        # One more than the integer column holds.
        ('{"max_output_tokens_per_run": 2147483648}', "less than or equal to 2147483647"),
    ],
)
def test_a_refused_budget_says_why_and_changes_nothing(
    client: Any, auth_headers: dict[str, str], clean_db: None, body: str, said: str
) -> None:
    agent_id = _make_agent(client, auth_headers)
    budget = _budget(5.0, 1000)
    url = f"/agents/{agent_id}/budget"
    assert client.put(url, json=budget, headers=auth_headers).status_code == 200

    refused = client.put(
        url, content=body, headers={**auth_headers, "Content-Type": "application/json"}
    )

    assert refused.status_code == 422, refused.text
    assert said in refused.json()["detail"][0]["msg"]
    assert client.get(url, headers=auth_headers).json() == budget


@pytest.mark.parametrize("name", ["max_usd_per_run", "max_usd_per_day"])
def test_a_change_of_one_limit_leaves_the_other_person_s_change(
    client: Any, auth_headers: dict[str, str], clean_db: None, name: str
) -> None:
    url = f"/agents/{_make_agent(client, auth_headers)}/budget"

    def change(**limits: Any) -> Any:
        response = client.patch(url, json=limits, headers=auth_headers)
        assert response.status_code == 200, response.text
        return response.json()

    client.put(
        url, json={"max_usd_per_day": 5, "max_output_tokens_per_run": 1000}, headers=auth_headers
    )
    # Both people read 5 and 1000, then each saves the one limit they changed.
    change(**{name: 9})
    assert change(max_output_tokens_per_run=2000) == _budget(9.0, 2000)
    # Null is the platform default. A limit that is not named never changes.
    assert change(**{name: None}) == _budget(None, 2000)
    assert change() == _budget(None, 2000)

    refused = client.patch(url, json={"max_usd_per_week": 9}, headers=auth_headers)
    assert refused.status_code == 422
    assert client.get(url, headers=auth_headers).json()["max_output_tokens_per_run"] == 2000


def test_a_put_replaces_both_limits_even_when_one_equals_the_value_it_read(
    client: Any, auth_headers: dict[str, str], clean_db: None
) -> None:
    """Two people read 25 and 4096. The second save wins whole, never half of each."""
    from curie_api.crud import agents as crud_agents
    from curie_api.models import Agent
    from sqlalchemy.ext.asyncio import AsyncSession, create_async_engine

    agent_id = uuid.UUID(_make_agent(client, auth_headers))
    url = f"/agents/{agent_id}/budget"
    client.put(
        url, json={"max_usd_per_run": 25, "max_output_tokens_per_run": 4096}, headers=auth_headers
    )

    async def both() -> None:
        engine = create_async_engine(get_settings().database_url)
        async with AsyncSession(engine) as first, AsyncSession(engine) as second:
            ours = await first.get(Agent, agent_id)
            theirs = await second.get(Agent, agent_id)
            assert ours is not None and theirs is not None
            await crud_agents.update_budget(first, ours, 40, 4096)
            await crud_agents.update_budget(second, theirs, 25, 8192)
        await engine.dispose()

    client.portal.call(both)
    assert client.get(url, headers=auth_headers).json() == _budget(25.0, 8192)


def test_a_budget_stored_before_infinity_was_refused_can_be_replaced(
    client: Any, auth_headers: dict[str, str], clean_db: None
) -> None:
    from sqlalchemy import text
    from sqlalchemy.ext.asyncio import create_async_engine

    agent_id = _make_agent(client, auth_headers)
    url = f"/agents/{agent_id}/budget"

    async def store_infinity() -> None:
        engine = create_async_engine(get_settings().database_url)
        async with engine.begin() as conn:
            await conn.execute(text("UPDATE curie.agents SET max_usd_per_day = 'Infinity'"))
        await engine.dispose()

    client.portal.call(store_infinity)

    assert client.get(url, headers=auth_headers).json()["max_usd_per_day"] is None
    saved = client.put(url, json={"max_usd_per_day": 9}, headers=auth_headers)
    assert saved.json()["max_usd_per_day"] == 9.0


def test_cost_composes_metrics_for_the_agent(
    client: Any, auth_headers: dict[str, str], clean_db: None
) -> None:
    agent_id = _make_agent(client, auth_headers)
    resp = client.get(
        f"/agents/{agent_id}/cost",
        params={"start": "2026-04-06T00:00:00+00:00", "end": "2026-07-05T23:59:00+00:00"},
        headers=auth_headers,
    )
    assert resp.status_code == 200
    body = resp.json()
    assert "total_usd" in body
    assert isinstance(body["points"], list)
    assert body["total_usd"] == pytest.approx(sum(p["value"] for p in body["points"]))


def test_cost_filters_langfuse_by_the_agent_trace_token(
    client: Any, auth_headers: dict[str, str], clean_db: None
) -> None:
    # The per-agent cost query must filter Langfuse by the `agent-<id>` trace-name
    # token (a `contains` match), not by the agent's display name -- matching on
    # the name never matched a real runner trace, which read $0 for every agent.
    from curie_api.deps import get_langfuse

    agent_id = _make_agent(client, auth_headers)

    captured: list[dict[str, Any]] = []

    class CapturingLangfuse:
        async def query_metrics(self, query: dict[str, Any]) -> list[dict[str, Any]]:
            captured.append(query)
            return []

    client.app.dependency_overrides[get_langfuse] = lambda: CapturingLangfuse()
    try:
        resp = client.get(f"/agents/{agent_id}/cost", headers=auth_headers)
        assert resp.status_code == 200
    finally:
        client.app.dependency_overrides.pop(get_langfuse, None)

    assert captured, "cost endpoint issued no Langfuse metrics query"
    filters = captured[0]["filters"]
    assert any(
        f["operator"] == "contains" and f["value"] == f"agent-{agent_id}"
        for f in filters
    ), f"agent trace-token filter missing from {filters}"


def test_cost_names_the_models_it_has_no_price_for(
    client: Any, auth_headers: dict[str, str], clean_db: None
) -> None:
    """One priced model must not make a total look complete (the sum skips the other)."""

    from curie_api.deps import get_langfuse

    agent_id = _make_agent(client, auth_headers)
    usage = [
        {"providedModelName": "acme-small", "sum_totalTokens": "900", "sum_totalCost": 1.5},
        {"providedModelName": "acme-large", "sum_totalTokens": "4000", "sum_totalCost": 0},
        {"providedModelName": None, "sum_totalTokens": 7, "sum_totalCost": None},
        # A span that used nothing has no cost to miss.
        {"providedModelName": "acme-idle", "sum_totalTokens": 0, "sum_totalCost": 0},
    ]

    class PerModelLangfuse:
        async def query_metrics(self, query: dict[str, Any]) -> list[dict[str, Any]]:
            assert f"agent-{agent_id}" in [f["value"] for f in query["filters"]]
            if query.get("dimensions") == [{"field": "providedModelName"}]:
                return usage
            total = {"sum_totalTokens": 4907, "sum_totalCost": 1.5}
            if "timeDimension" in query:
                return [{"time_dimension": "2026-07-05", **total}]
            return [total]

    client.app.dependency_overrides[get_langfuse] = lambda: PerModelLangfuse()
    try:
        report = client.get(f"/agents/{agent_id}/cost", headers=auth_headers).json()
        usage[1]["sum_totalCost"] = 2
        usage[2]["sum_totalTokens"] = 0
        complete = client.get(f"/agents/{agent_id}/cost", headers=auth_headers).json()
    finally:
        client.app.dependency_overrides.pop(get_langfuse, None)

    assert report["total_usd"] == 1.5
    assert report["cost_known"] is True
    assert report["unpriced_models"] == ["acme-large", "unknown model"]
    assert complete["unpriced_models"] == []


def test_control_endpoints_require_api_key(client: Any) -> None:
    missing = "00000000-0000-0000-0000-000000000000"
    assert client.get(f"/agents/{missing}/kill").status_code == 401


def test_missing_agent_is_404(
    client: Any, auth_headers: dict[str, str], clean_db: None
) -> None:
    missing = "00000000-0000-0000-0000-000000000000"
    assert (
        client.post(f"/agents/{missing}/kill", headers=auth_headers).status_code == 404
    )


def _await_event(pubsub: Any, agent_id: str, action: str) -> dict[str, Any]:
    """Read the channel until the event for this agent + action arrives.

    Tolerates intervening events (idempotent re-kills, other tests sharing the
    global channel) by matching on agent_id and action.
    """

    for _ in range(20):
        message = pubsub.get_message(ignore_subscribe_messages=True, timeout=2)
        if message and message.get("type") == "message":
            data: dict[str, Any] = json.loads(message["data"])
            if data.get("agent_id") == agent_id and data.get("action") == action:
                return data
    raise AssertionError(f"no {action} event for {agent_id} on the kill channel")
