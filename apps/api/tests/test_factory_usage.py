"""Token usage and estimated cost per factory run (#3223).

Pinned interface (the implementation must provide), all in
``curie_api.factory_usage`` unless noted:

- ``Price``: per-token Decimal rates ``prompt``, ``completion``, ``cache_read``,
  ``cache_write`` plus ``source: str`` and ``as_of: datetime`` (keyword ctor).
- ``PriceBook`` protocol: ``async price(model: str) -> Price | None``.
- ``get_price_book``: a FastAPI dependency the usage ingress route resolves its
  price book through. Tests inject a fake with
  ``app.dependency_overrides[get_price_book] = lambda: fake``. No network.
- ``async work_item_usage(session, work_item_id)`` backs the read route.
- ``POST /v1/work-item-progress/{request_id}/usage`` (``work_item.progress``
  token, 201 on record and on replay). Body:
  ``{"turn_id", "primary_model", "models": [{"model", "input_tokens",
  "cached_input_tokens", "cache_write_tokens", "output_tokens"}]}``.
- ``GET /work-items/{id}/usage`` (platform key) returns ``work_item_id``,
  ``total_tokens``, ``estimated_cost_usd``, ``cost_complete``, ``roles``
  (``{"implementer": {"tokens", "estimated_cost_usd"}, "reviewer": {...}}``),
  ``models`` (per model: ``model``, ``role``, the four token counts,
  ``estimated_cost_usd``), ``requests`` (``request_id``, ``tokens``,
  ``estimated_cost_usd``), ``pr_number``, ``pr_url``, ``price_sources``
  (``source``, ``as_of``). Money is a JSON number or decimal string.
- Table ``curie.execution_request_model_usage`` (see the plan).
- The terminal status comment carries one ``Usage:`` line above FINAL_MARKER.

Admission and terminal comment plumbing reuse test_factory_terminus.py.
"""

from __future__ import annotations

import json
import sys
import threading
import time
import uuid
from collections.abc import Iterator
from datetime import UTC, datetime
from decimal import Decimal
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any

import anyio
import pytest
from aiohttp import web
from aiohttp.test_utils import TestServer
from claude_agent_sdk import AssistantMessage, ResultMessage, TextBlock
from curie_internal import sandbox_token
from curie_runner.usage_report import UsageReporter

sys.path.insert(0, str(Path(__file__).resolve().parent))

from curie_api import factory_usage
from curie_api.config import get_settings
from curie_api.factory_notices import FINAL_MARKER
from curie_api.factory_usage import OpenRouterPriceBook, Price, get_price_book, match_price
from forge_fakes.github_comments import _rows, admitted, comments  # noqa: F401  (fixtures)
from test_factory_status_comment import _admit, _execute, _finish_failed, _marked
from test_factory_terminus import _reconcile, _request, _start_running  # noqa: F401  (fixtures)

pytestmark = pytest.mark.usefixtures("clean_db")

IMPLEMENTER = "example-org/implementer-model-PLACEHOLDER"
REVIEWER = "example-org/reviewer-model-PLACEHOLDER"
UNPRICED = "example-org/unpriced-model-PLACEHOLDER"
SOURCE = "https://prices.example.com/api/v1/models"
AS_OF = datetime(2026, 9, 1, 12, 0, tzinfo=UTC)
USAGE_LINE = (
    "Usage: implementer 1,500,000 tokens ($2.00), reviewers 300,000 tokens ($0.40), "
    f"total $2.40 (estimated from {SOURCE} prices as of 2026-09-01)"
)


class _FakePriceBook:
    """Fabricated rates: 1 USD per million prompt tokens, 2 per million completion."""

    def __init__(self) -> None:
        self.asked: list[str] = []

    async def price(self, model: str) -> Price | None:
        self.asked.append(model)
        if model not in {IMPLEMENTER, REVIEWER}:
            return None
        return Price(
            prompt=Decimal("0.000001"),
            completion=Decimal("0.000002"),
            cache_read=Decimal("0.0000001"),
            cache_write=Decimal("0.000003"),
            source=SOURCE,
            as_of=AS_OF,
        )


@pytest.fixture
def priced(admitted: Any) -> Any:  # noqa: F811
    client, github, sink = admitted
    book = _FakePriceBook()
    client.app.dependency_overrides[get_price_book] = lambda: book
    yield client, github, sink, book
    client.app.dependency_overrides.pop(get_price_book, None)


def _token(request_id: uuid.UUID, *, scope: str = "work_item.progress") -> str:
    return sandbox_token.mint(
        get_settings().api_key,
        agent=str(request_id),
        scope=scope,
        exp=int(time.time()) + 3600,
    )


def _entry(model: str, inp: int, out: int, cached: int = 0, write: int = 0) -> dict[str, Any]:
    return {
        "model": model,
        "input_tokens": inp,
        "cached_input_tokens": cached,
        "cache_write_tokens": write,
        "output_tokens": out,
    }


def _usage(
    client: Any,
    request_id: uuid.UUID,
    models: list[dict[str, Any]],
    *,
    turn_id: str = "turn-1",
    primary: str | None = IMPLEMENTER,
    token: str | None = None,
    path_id: uuid.UUID | None = None,
) -> Any:
    return client.post(
        f"/v1/work-item-progress/{path_id or request_id}/usage",
        headers={"X-API-Key": token if token is not None else _token(request_id)},
        json={"turn_id": turn_id, "primary_model": primary, "models": models},
    )


def _stored(request_id: uuid.UUID) -> list[dict[str, Any]]:
    return _rows(
        "SELECT turn_id, model, role, input_tokens, cached_input_tokens, "
        "cache_write_tokens, output_tokens, estimated_cost_usd, price_source, price_as_of "
        "FROM curie.execution_request_model_usage "
        "WHERE execution_request_id = :id ORDER BY model",
        {"id": request_id},
    )


def _money(value: Any) -> Decimal:
    return Decimal(str(value))


STANDARD = [_entry(IMPLEMENTER, 1_000_000, 500_000), _entry(REVIEWER, 200_000, 100_000)]


# --- authentication -------------------------------------------------------------


def test_wrong_credentials_are_401_and_store_nothing(priced: Any) -> None:
    client, github, sink, _book = priced
    request_id = _admit(client, github, sink, 9601)
    wrong = {
        "state scope": _token(request_id, scope="state"),
        "another request": _token(uuid.uuid4()),
        "platform key": get_settings().api_key,
        "empty": "",
    }
    for name, token in wrong.items():
        response = _usage(client, request_id, STANDARD, token=token)
        assert response.status_code == 401, (name, response.text)
    other = _usage(client, request_id, STANDARD, path_id=uuid.uuid4())
    assert other.status_code == 401, other.text
    assert _stored(request_id) == []


# --- record, role split, pricing, dedup -----------------------------------------


def test_a_report_is_stored_per_model_with_role_and_price(priced: Any) -> None:
    client, github, sink, _book = priced
    request_id = _admit(client, github, sink, 9602)

    response = _usage(
        client,
        request_id,
        [
            _entry(IMPLEMENTER, 1_000_000, 500_000, cached=100_000, write=10_000),
            _entry(REVIEWER, 200_000, 100_000),
        ],
    )

    assert response.status_code == 201, response.text
    rows = {row["model"]: row for row in _stored(request_id)}
    assert set(rows) == {IMPLEMENTER, REVIEWER}
    impl = rows[IMPLEMENTER]
    assert impl["role"] == "implementer"
    assert (impl["input_tokens"], impl["cached_input_tokens"]) == (1_000_000, 100_000)
    assert (impl["cache_write_tokens"], impl["output_tokens"]) == (10_000, 500_000)
    # 1.00 prompt + 0.01 cache read + 0.03 cache write + 1.00 completion
    assert impl["estimated_cost_usd"] == Decimal("2.040000")
    assert impl["price_source"] == SOURCE
    assert impl["price_as_of"] == AS_OF
    assert rows[REVIEWER]["role"] == "reviewer"
    assert rows[REVIEWER]["estimated_cost_usd"] == Decimal("0.400000")


def test_a_replayed_turn_is_a_no_op(priced: Any) -> None:
    client, github, sink, _book = priced
    request_id = _admit(client, github, sink, 9603)
    assert _usage(client, request_id, STANDARD, turn_id="turn-a").status_code == 201
    replay = _usage(client, request_id, STANDARD, turn_id="turn-a")
    assert replay.status_code == 201, replay.text
    assert len(_stored(request_id)) == 2
    assert _usage(client, request_id, STANDARD, turn_id="turn-b").status_code == 201
    assert len(_stored(request_id)) == 4


def test_an_unknown_model_keeps_tokens_with_no_cost_and_no_source(priced: Any) -> None:
    client, github, sink, _book = priced
    request_id = _admit(client, github, sink, 9604)
    response = _usage(
        client,
        request_id,
        [_entry(IMPLEMENTER, 1000, 10), _entry(UNPRICED, 700, 70)],
    )
    assert response.status_code == 201, response.text
    rows = {row["model"]: row for row in _stored(request_id)}
    unpriced = rows[UNPRICED]
    assert (unpriced["input_tokens"], unpriced["output_tokens"]) == (700, 70)
    assert unpriced["role"] == "reviewer"
    assert unpriced["estimated_cost_usd"] is None
    assert unpriced["price_source"] is None
    assert unpriced["price_as_of"] is None
    assert rows[IMPLEMENTER]["estimated_cost_usd"] is not None


def test_a_single_model_with_no_primary_is_the_implementer(priced: Any) -> None:
    client, github, sink, _book = priced
    request_id = _admit(client, github, sink, 9605)
    response = _usage(client, request_id, [_entry(REVIEWER, 10, 1)], primary=None)
    assert response.status_code == 201, response.text
    assert [row["role"] for row in _stored(request_id)] == ["implementer"]


@pytest.mark.parametrize(
    "models",
    [
        [_entry(f"example-org/m{i}", 1, 1) for i in range(21)],
        [_entry(IMPLEMENTER, 10**12 + 1, 1)],
        [_entry(IMPLEMENTER, -1, 1)],
    ],
)
def test_out_of_bounds_reports_are_refused(priced: Any, models: list[dict[str, Any]]) -> None:
    client, github, sink, _book = priced
    request_id = _admit(client, github, sink, 9606)
    response = _usage(client, request_id, models)
    assert response.status_code == 422, response.text
    assert _stored(request_id) == []


# --- aggregation and the read route -----------------------------------------------


def _second_request(work_item_id: uuid.UUID, first: uuid.UUID) -> uuid.UUID:
    """A CI-fix round: a second request on the same work item."""

    second = uuid.uuid4()
    _execute(
        "INSERT INTO curie.execution_requests "
        "(id, work_item_id, sequence, status, wait_deadline, objective, requester, "
        "reply_kind, reply_address, reply_conversation_id) "
        "SELECT :id, work_item_id, 2, 'waiting', clock_timestamp() + interval '30 seconds', "
        "objective, requester, reply_kind, reply_address, reply_conversation_id "
        "FROM curie.execution_requests WHERE id = :first",
        {"id": second, "first": first},
    )
    _execute("UPDATE curie.work_items SET next_sequence = 3 WHERE id = :id", {"id": work_item_id})
    return second


def test_usage_sums_across_rounds_of_one_work_item_only(priced: Any) -> None:
    client, github, sink, _book = priced
    first = _admit(client, github, sink, 9607)
    work_item_id = _request(9607)["work_item_id"]
    epoch = _start_running(client, first)
    assert _usage(client, first, STANDARD).status_code == 201
    _finish_failed(client, first, epoch, "ci_failed")
    second = _second_request(work_item_id, first)
    assert _usage(client, second, STANDARD, turn_id="turn-round-2").status_code == 201

    stranger = _admit(client, github, sink, 9608)
    assert _usage(client, stranger, STANDARD).status_code == 201

    headers = {"X-API-Key": get_settings().api_key}
    response = client.get(f"/work-items/{work_item_id}/usage", headers=headers)
    assert response.status_code == 200, response.text
    body = response.json()
    assert body["work_item_id"] == str(work_item_id)
    assert body["total_tokens"] == 2 * 1_800_000
    assert _money(body["estimated_cost_usd"]) == Decimal("4.80")
    assert body["cost_complete"] is True
    assert body["roles"]["implementer"]["tokens"] == 3_000_000
    assert _money(body["roles"]["implementer"]["estimated_cost_usd"]) == Decimal("4.00")
    assert body["roles"]["reviewer"]["tokens"] == 600_000
    assert _money(body["roles"]["reviewer"]["estimated_cost_usd"]) == Decimal("0.80")
    by_model = {entry["model"]: entry for entry in body["models"]}
    assert by_model[IMPLEMENTER]["role"] == "implementer"
    assert by_model[IMPLEMENTER]["input_tokens"] == 2_000_000
    assert by_model[REVIEWER]["output_tokens"] == 200_000
    assert {entry["request_id"] for entry in body["requests"]} == {str(first), str(second)}
    assert all(entry["tokens"] == 1_800_000 for entry in body["requests"])
    assert [entry["source"] for entry in body["price_sources"]] == [SOURCE]
    assert "pr_number" in body and "pr_url" in body


def test_usage_with_an_unpriced_model_is_not_cost_complete(priced: Any) -> None:
    client, github, sink, _book = priced
    request_id = _admit(client, github, sink, 9609)
    work_item_id = _request(9609)["work_item_id"]
    _usage(client, request_id, [_entry(IMPLEMENTER, 1000, 10), _entry(UNPRICED, 5, 5)])
    headers = {"X-API-Key": get_settings().api_key}
    body = client.get(f"/work-items/{work_item_id}/usage", headers=headers).json()
    assert body["cost_complete"] is False
    assert body["total_tokens"] == 1020


def test_a_zero_token_row_for_an_unpriced_model_is_stored_unpriced_and_costs_zero(
    priced: Any,
) -> None:
    client, github, sink, _book = priced
    request_id = _admit(client, github, sink, 9640)
    work_item_id = _request(9640)["work_item_id"]
    _start_running(client, request_id)

    response = _usage(client, request_id, [_entry(UNPRICED, 0, 0)], primary=UNPRICED)

    assert response.status_code == 201, response.text
    (row,) = _stored(request_id)
    assert row["role"] == "implementer"
    assert (row["input_tokens"], row["output_tokens"]) == (0, 0)
    assert row["estimated_cost_usd"] is None
    assert row["price_source"] is None
    assert row["price_as_of"] is None
    headers = {"X-API-Key": get_settings().api_key}
    body = client.get(f"/work-items/{work_item_id}/usage", headers=headers).json()
    assert body["total_tokens"] == 0
    assert body["requests_without_usage"] == 0
    assert body["cost_complete"] is True
    assert _money(body["estimated_cost_usd"]) == Decimal(0)


def test_a_nonzero_unpriced_row_stays_incomplete_beside_a_zero_unpriced_row(
    priced: Any,
) -> None:
    client, github, sink, _book = priced
    request_id = _admit(client, github, sink, 9641)
    work_item_id = _request(9641)["work_item_id"]
    _start_running(client, request_id)
    assert _usage(client, request_id, [_entry(UNPRICED, 0, 0)], primary=UNPRICED).status_code == 201
    assert (
        _usage(
            client, request_id, [_entry(UNPRICED, 5, 5)], turn_id="turn-2", primary=UNPRICED
        ).status_code
        == 201
    )

    headers = {"X-API-Key": get_settings().api_key}
    body = client.get(f"/work-items/{work_item_id}/usage", headers=headers).json()
    assert body["total_tokens"] == 10
    assert body["cost_complete"] is False


def test_the_blocked_run_comment_shows_the_explanation_and_a_complete_zero_usage_line(
    priced: Any,
) -> None:
    explanation = (
        "Could not complete: in-sandbox verification is unavailable before "
        "implementation, so no model round ran. Check units_rs: package_registry."
    )
    client, github, sink, _book = priced
    request_id = _admit(client, github, sink, 9642)
    _reconcile()
    epoch = _start_running(client, request_id)
    assert _usage(client, request_id, [_entry(UNPRICED, 0, 0)], primary=UNPRICED).status_code == 201
    _finish_failed(client, request_id, epoch, "early_stop", detail=explanation)
    _reconcile()

    (comment,) = _marked(sink, request_id)
    body = comment["body"]
    assert "**Agent-reported reason:** in-sandbox verification is unavailable" in body
    assert "Agent's last message:" not in body
    assert "Cause: early_stop" in body
    lines = body.splitlines()
    assert "Usage: implementer 0 tokens ($0.00), total $0.00" in lines
    assert body.index("Usage: implementer 0 tokens") < body.index(FINAL_MARKER)


def test_the_read_route_needs_the_platform_key_and_404s_unknown_items(priced: Any) -> None:
    client, github, sink, _book = priced
    _admit(client, github, sink, 9610)
    work_item_id = _request(9610)["work_item_id"]
    headers = {"X-API-Key": get_settings().api_key}
    assert client.get(f"/work-items/{uuid.uuid4()}/usage", headers=headers).status_code == 404
    assert client.get(f"/work-items/{work_item_id}/usage").status_code == 401
    empty = client.get(f"/work-items/{work_item_id}/usage", headers=headers)
    assert empty.status_code == 200, empty.text
    assert empty.json()["total_tokens"] == 0


# --- the terminal status comment ---------------------------------------------------


def test_the_terminal_comment_states_the_split_above_the_final_marker(priced: Any) -> None:
    client, github, sink, _book = priced
    request_id = _admit(client, github, sink, 9611)
    _reconcile()
    epoch = _start_running(client, request_id)
    assert _usage(client, request_id, STANDARD).status_code == 201
    _finish_failed(client, request_id, epoch, "runner_escalated")
    _reconcile()

    (comment,) = _marked(sink, request_id)
    body = comment["body"]
    lines = body.splitlines()
    assert USAGE_LINE in lines
    assert body.index(USAGE_LINE) < body.index(FINAL_MARKER)
    cause = [line for line in lines if line.startswith("Cause: ")]
    assert cause == ["Cause: runner_escalated"]


def test_terminal_comments_report_only_their_execution_request_usage(priced: Any) -> None:
    client, github, sink, _book = priced
    first = _admit(client, github, sink, 9639)
    work_item_id = _request(9639)["work_item_id"]
    _reconcile()
    first_epoch = _start_running(client, first)
    assert _usage(client, first, STANDARD).status_code == 201
    _finish_failed(client, first, first_epoch, "ci_failed")
    _reconcile()

    (first_comment,) = _marked(sink, first)
    assert [line for line in first_comment["body"].splitlines() if line.startswith("Usage:")] == [
        USAGE_LINE
    ]

    second = _second_request(work_item_id, first)
    second_epoch = _start_running(client, second)
    assert _usage(client, second, [_entry(IMPLEMENTER, 20_000, 5_000)]).status_code == 201
    _finish_failed(client, second, second_epoch, "runner_escalated")
    _reconcile()

    (second_comment,) = _marked(sink, second)
    (usage,) = [line for line in second_comment["body"].splitlines() if line.startswith("Usage:")]
    assert usage == (
        "Usage: implementer 25,000 tokens ($0.03), "
        f"total $0.03 (estimated from {SOURCE} prices as of 2026-09-01)"
    )

    async def check_first_request_usage() -> None:
        async with client.app.state.sessionmaker() as session:
            first_usage = await factory_usage.request_usage(session, first)
        assert {name: role.tokens for name, role in first_usage.roles.items()} == {
            "implementer": 1_500_000,
            "reviewer": 300_000,
        }

    client.portal.call(check_first_request_usage)

    headers = {"X-API-Key": get_settings().api_key}
    response = client.get(f"/work-items/{work_item_id}/usage", headers=headers)
    assert response.status_code == 200, response.text
    body = response.json()
    assert body["total_tokens"] == 1_825_000
    assert body["roles"]["implementer"]["tokens"] == 1_525_000
    assert body["roles"]["reviewer"]["tokens"] == 300_000
    assert _money(body["estimated_cost_usd"]) == Decimal("2.43")


def _ticket_lines(body: str) -> list[str]:
    return [line for line in body.splitlines() if line.startswith("This ticket so far:")]


def test_each_terminal_comment_shows_what_the_ticket_cost_up_to_that_run(priced: Any) -> None:
    client, github, sink, _book = priced
    first = _admit(client, github, sink, 9651)
    work_item_id = _request(9651)["work_item_id"]
    _reconcile()
    epoch = _start_running(client, first)
    assert _usage(client, first, STANDARD).status_code == 201
    _finish_failed(client, first, epoch, "ci_failed")
    _reconcile()
    second = _second_request(work_item_id, first)
    epoch = _start_running(client, second)
    assert _usage(client, second, [_entry(IMPLEMENTER, 20_000, 5_000)]).status_code == 201
    _finish_failed(client, second, epoch, "runner_escalated")
    _reconcile()

    (comment,) = _marked(sink, second)
    assert _ticket_lines(comment["body"]) == ["This ticket so far: $2.43 in 2 runs."]
    # A person reads it without opening the details.
    assert "This ticket so far:" in comment["body"].split("<details>", 1)[0]

    # A later edit of the first comment does not take in the run after it.
    _execute(
        "UPDATE curie.factory_terminal_notices SET finalized_at = NULL, rendered_digest = NULL "
        "WHERE execution_request_id = :id",
        {"id": first},
    )
    _reconcile()
    (comment,) = _marked(sink, first)
    assert _rows(
        "SELECT finalized_at IS NOT NULL AS done FROM curie.factory_terminal_notices "
        "WHERE execution_request_id = :id",
        {"id": first},
    ) == [{"done": True}]
    assert _ticket_lines(comment["body"]) == ["This ticket so far: $2.40 in 1 run."]


@pytest.mark.parametrize(
    ("second_usage", "expected"),
    [
        (None, "This ticket so far: at least $2.40 in 2 runs."),
        ([(UNPRICED, 5, 5)], "This ticket so far: at least $2.40 in 2 runs."),
    ],
)
def test_the_ticket_total_says_at_least_when_a_run_has_no_known_cost(
    priced: Any, second_usage: list[tuple[str, int, int]] | None, expected: str
) -> None:
    client, github, sink, _book = priced
    first = _admit(client, github, sink, 9652)
    work_item_id = _request(9652)["work_item_id"]
    epoch = _start_running(client, first)
    assert _usage(client, first, STANDARD).status_code == 201
    _finish_failed(client, first, epoch, "ci_failed")
    second = _second_request(work_item_id, first)
    epoch = _start_running(client, second)
    if second_usage is not None:
        entries = [_entry(*entry) for entry in second_usage]
        assert _usage(client, second, entries).status_code == 201
    _finish_failed(client, second, epoch, "runner_escalated")
    _reconcile()

    (comment,) = _marked(sink, second)
    assert _ticket_lines(comment["body"]) == [expected]


@pytest.mark.parametrize(
    ("marks", "expected"),
    [
        (["open:a", "closed:a"], "This ticket so far: $2.40 in 1 run."),
        # The runner repeats an open whose answer was lost, and the first one can arrive last.
        (["open:a", "closed:a", "open:a"], "This ticket so far: $2.40 in 1 run."),
        # A CI fix is a second turn of the run, and its sandbox died.
        (["open:a", "closed:a", "open:b"], "This ticket so far: at least $2.40 in 1 run."),
    ],
)
def test_the_ticket_total_says_at_least_when_a_turn_never_reported(
    priced: Any, marks: list[str], expected: str
) -> None:
    client, github, sink, _book = priced
    request_id = _admit(client, github, sink, 9656)
    work_item_id = _request(9656)["work_item_id"]
    epoch = _start_running(client, request_id)
    assert _usage(client, request_id, STANDARD).status_code == 201
    for mark in marks:
        assert _usage(client, request_id, [], turn_id=mark).status_code == 201
    _finish_failed(client, request_id, epoch, "runner_escalated")
    _reconcile()

    (comment,) = _marked(sink, request_id)
    assert _ticket_lines(comment["body"]) == [expected]
    headers = {"X-API-Key": get_settings().api_key}
    usage = client.get(f"/work-items/{work_item_id}/usage", headers=headers).json()
    assert usage["runs"] == 1
    assert usage["cost_complete"] is ("at least" not in expected)


@pytest.mark.parametrize("unpriced", [False, True])
def test_a_ticket_with_no_known_cost_shows_no_amount(priced: Any, unpriced: bool) -> None:
    client, github, sink, _book = priced
    request_id = _admit(client, github, sink, 9653)
    epoch = _start_running(client, request_id)
    if unpriced:
        assert _usage(client, request_id, [_entry(UNPRICED, 5, 5)]).status_code == 201
    _finish_failed(client, request_id, epoch, "runner_escalated")
    _reconcile()

    (comment,) = _marked(sink, request_id)
    assert _ticket_lines(comment["body"]) == ["This ticket so far: 1 run, cost unknown."]


def test_a_ticket_that_never_started_shows_no_total(priced: Any) -> None:
    client, github, sink, _book = priced
    request_id = _admit(client, github, sink, 9654)
    _execute(
        "UPDATE curie.execution_requests SET status = 'cancelled', terminal_cause = "
        "'issue_cancelled', terminal_at = clock_timestamp() WHERE id = :id",
        {"id": request_id},
    )
    _reconcile()

    for comment in _marked(sink, request_id):
        assert _ticket_lines(comment["body"]) == []


def test_the_usage_route_counts_runs_that_used_a_model(priced: Any) -> None:
    client, github, sink, _book = priced
    first = _admit(client, github, sink, 9655)
    work_item_id = _request(9655)["work_item_id"]
    headers = {"X-API-Key": get_settings().api_key}
    url = f"/work-items/{work_item_id}/usage"
    assert client.get(url, headers=headers).json()["runs"] == 0
    epoch = _start_running(client, first)
    assert client.get(url, headers=headers).json()["runs"] == 1
    _finish_failed(client, first, epoch, "ci_failed")
    _second_request(work_item_id, first)
    assert client.get(url, headers=headers).json()["runs"] == 1


def test_an_unpriced_role_says_cost_unknown(priced: Any) -> None:
    client, github, sink, _book = priced
    request_id = _admit(client, github, sink, 9612)
    _reconcile()
    epoch = _start_running(client, request_id)
    _usage(client, request_id, [_entry(IMPLEMENTER, 1_000_000, 500_000), _entry(UNPRICED, 5, 5)])
    _finish_failed(client, request_id, epoch, "runner_escalated")
    _reconcile()

    (comment,) = _marked(sink, request_id)
    (usage,) = [line for line in comment["body"].splitlines() if line.startswith("Usage:")]
    assert "implementer 1,500,000 tokens ($2.00)" in usage
    assert "reviewers 10 tokens (cost unknown)" in usage


def test_a_run_with_no_usage_says_so(priced: Any) -> None:
    client, github, sink, _book = priced
    request_id = _admit(client, github, sink, 9613)
    _reconcile()
    epoch = _start_running(client, request_id)
    _finish_failed(client, request_id, epoch, "runner_escalated")
    _reconcile()

    (comment,) = _marked(sink, request_id)
    (usage,) = [line for line in comment["body"].splitlines() if line.startswith("Usage:")]
    assert usage == "Usage: not reported for 1 run"
    assert "Cause: runner_escalated" in comment["body"]
    assert FINAL_MARKER in comment["body"]


# --- role from the runner (#3223 review) --------------------------------------------
#
# Pinned: each ``models`` entry may carry ``role`` ("implementer" | "reviewer").
# When present it is authoritative over the primary_model comparison, and the
# dedup key is (request, turn_id, model, role).


def _roled(model: str, role: str, inp: int, out: int) -> dict[str, Any]:
    return {**_entry(model, inp, out), "role": role}


def test_an_explicit_role_wins_over_the_primary_model(priced: Any) -> None:
    client, github, sink, _book = priced
    request_id = _admit(client, github, sink, 9620)
    response = _usage(
        client,
        request_id,
        [_roled(IMPLEMENTER, "reviewer", 10, 1), _roled(REVIEWER, "implementer", 20, 2)],
    )
    assert response.status_code == 201, response.text
    rows = {row["model"]: row["role"] for row in _stored(request_id)}
    assert rows == {IMPLEMENTER: "reviewer", REVIEWER: "implementer"}


def test_an_unknown_role_is_refused(priced: Any) -> None:
    client, github, sink, _book = priced
    request_id = _admit(client, github, sink, 9621)
    response = _usage(client, request_id, [_roled(IMPLEMENTER, "judge", 10, 1)])
    assert response.status_code == 422, response.text
    assert _stored(request_id) == []


def test_one_model_in_two_roles_is_stored_twice_and_aggregated_by_role(priced: Any) -> None:
    client, github, sink, _book = priced
    request_id = _admit(client, github, sink, 9622)
    work_item_id = _request(9622)["work_item_id"]
    _reconcile()
    epoch = _start_running(client, request_id)
    models = [
        _roled(IMPLEMENTER, "implementer", 1_000_000, 500_000),
        _roled(IMPLEMENTER, "reviewer", 200_000, 100_000),
    ]
    assert _usage(client, request_id, models).status_code == 201
    replay = _usage(client, request_id, models)
    assert replay.status_code == 201, replay.text
    stored = sorted((row["model"], row["role"]) for row in _stored(request_id))
    assert stored == [(IMPLEMENTER, "implementer"), (IMPLEMENTER, "reviewer")]

    headers = {"X-API-Key": get_settings().api_key}
    body = client.get(f"/work-items/{work_item_id}/usage", headers=headers).json()
    assert body["roles"]["implementer"]["tokens"] == 1_500_000
    assert body["roles"]["reviewer"]["tokens"] == 300_000
    by = {(entry["model"], entry["role"]): entry for entry in body["models"]}
    assert set(by) == {(IMPLEMENTER, "implementer"), (IMPLEMENTER, "reviewer")}

    _finish_failed(client, request_id, epoch, "runner_escalated")
    _reconcile()
    (comment,) = _marked(sink, request_id)
    assert USAGE_LINE in comment["body"].splitlines()


# --- a missing report is not a complete zero (#3223 review) --------------------------
#
# Pinned: GET /work-items/{id}/usage returns ``requests_without_usage``, the count
# of the work item's requests with ``started_at`` set and no usage rows;
# ``cost_complete`` is false when it is > 0. Each terminal Usage line counts
# only its own request.


def test_a_started_request_with_no_usage_is_not_a_complete_zero(priced: Any) -> None:
    client, github, sink, _book = priced
    request_id = _admit(client, github, sink, 9623)
    work_item_id = _request(9623)["work_item_id"]
    _start_running(client, request_id)
    headers = {"X-API-Key": get_settings().api_key}
    body = client.get(f"/work-items/{work_item_id}/usage", headers=headers).json()
    assert body["total_tokens"] == 0
    assert body["requests_without_usage"] == 1
    assert body["cost_complete"] is False


@pytest.mark.parametrize("lost", [False, True])
def test_a_turn_that_never_reported_makes_the_cost_a_lower_bound(
    priced: Any,
    lost: bool,
) -> None:
    """A CI fix is a second turn of one request, so the request has usage either way."""

    client, github, sink, _book = priced
    request_id = _admit(client, github, sink, 9651)
    work_item_id = _request(9651)["work_item_id"]
    _reconcile()
    epoch = _start_running(client, request_id)
    # Each post is sent twice: a runner repeats one whose answer was lost.
    for turn_id, models in (
        ("open:aaa", []),
        ("turn-1", STANDARD),
        ("closed:aaa", []),
        # This open was slower than its close.
        ("closed:slow", []),
        ("open:slow", []),
        ("open:bbb", []),
        *([] if lost else [("closed:bbb", [])]),
    ):
        for _ in range(2):
            assert _usage(client, request_id, models, turn_id=turn_id).status_code == 201
    _finish_failed(client, request_id, epoch, "ci_failed")
    _reconcile()

    headers = {"X-API-Key": get_settings().api_key}
    body = client.get(f"/work-items/{work_item_id}/usage", headers=headers).json()
    assert body["cost_complete"] is not lost
    assert body["requests_with_partial_usage"] == int(lost)
    assert body["requests_without_usage"] == 0
    assert _money(body["estimated_cost_usd"]) == Decimal("2.40")
    assert {model["model"] for model in body["models"]} == {IMPLEMENTER, REVIEWER}
    (comment,) = _marked(sink, request_id)
    (line,) = [line for line in comment["body"].splitlines() if line.startswith("Usage:")]
    if lost:
        assert "total at least $2.40" in line
        assert line.endswith(", usage not reported for part of 1 run")
    else:
        assert line == USAGE_LINE


def test_a_run_whose_only_turn_was_lost_reported_nothing(priced: Any) -> None:
    client, github, sink, _book = priced
    request_id = _admit(client, github, sink, 9652)
    work_item_id = _request(9652)["work_item_id"]
    _start_running(client, request_id)
    assert _usage(client, request_id, [], turn_id="open:ccc").status_code == 201

    headers = {"X-API-Key": get_settings().api_key}
    body = client.get(f"/work-items/{work_item_id}/usage", headers=headers).json()
    assert body["models"] == []
    assert body["cost_complete"] is False
    assert (body["requests_without_usage"], body["requests_with_partial_usage"]) == (1, 0)


def test_a_never_started_request_is_not_counted_as_missing(priced: Any) -> None:
    client, github, sink, _book = priced
    _admit(client, github, sink, 9624)
    work_item_id = _request(9624)["work_item_id"]
    headers = {"X-API-Key": get_settings().api_key}
    body = client.get(f"/work-items/{work_item_id}/usage", headers=headers).json()
    assert body["requests_without_usage"] == 0
    assert body["cost_complete"] is True


def test_the_terminal_line_names_runs_that_reported_no_usage(priced: Any) -> None:
    client, github, sink, _book = priced
    first = _admit(client, github, sink, 9625)
    work_item_id = _request(9625)["work_item_id"]
    _reconcile()
    epoch = _start_running(client, first)
    _finish_failed(client, first, epoch, "ci_failed")
    second = _second_request(work_item_id, first)
    epoch2 = _start_running(client, second)
    assert _usage(client, second, STANDARD).status_code == 201

    headers = {"X-API-Key": get_settings().api_key}
    body = client.get(f"/work-items/{work_item_id}/usage", headers=headers).json()
    assert body["requests_without_usage"] == 1
    assert body["cost_complete"] is False

    _finish_failed(client, second, epoch2, "runner_escalated")
    _reconcile()
    (first_comment,) = _marked(sink, first)
    assert "Usage: not reported for 1 run" in first_comment["body"].splitlines()
    (comment,) = _marked(sink, second)
    (usage,) = [line for line in comment["body"].splitlines() if line.startswith("Usage:")]
    assert usage == USAGE_LINE


@pytest.mark.parametrize("include_reviewer_totals", [True, False])
def test_a_follow_up_turn_stores_only_its_increment_and_keeps_the_reviewer_role(
    priced: Any,
    include_reviewer_totals: bool,
) -> None:
    """Two turns of one request store the running model_usage once.

    The runner posts each turn's own slice. The stored rows and the terminal
    Usage line must sum to that slice, with the reviewer model still reviewer
    after a follow-up that never sees the reviewer again.
    """

    captured: list[dict[str, Any]] = []

    def _sdk_usage(inp: int, out: int) -> dict[str, int]:
        return {
            "input_tokens": inp,
            "output_tokens": out,
            "cache_read_input_tokens": 0,
            "cache_creation_input_tokens": 0,
        }

    def _model_usage(inp: int, out: int) -> dict[str, int]:
        return {
            "inputTokens": inp,
            "outputTokens": out,
            "cacheReadInputTokens": 0,
            "cacheCreationInputTokens": 0,
        }

    def _assistant(
        model: str, usage: dict[str, int], *, parent: str | None = None
    ) -> AssistantMessage:
        return AssistantMessage(
            content=[TextBlock(text="x")],
            model=model,
            parent_tool_use_id=parent,
            usage=usage,
        )

    def _result(**overrides: Any) -> ResultMessage:
        fields: dict[str, Any] = {
            "subtype": "success",
            "duration_ms": 1,
            "duration_api_ms": 1,
            "is_error": False,
            "num_turns": 1,
            "session_id": "sdk-session-PLACEHOLDER",
            "result": "done",
        }
        fields.update(overrides)
        return ResultMessage(**fields)

    async def drive() -> None:
        app = web.Application()

        async def usage(request: web.Request) -> web.Response:
            captured.append(await request.json())
            return web.json_response({"recorded": True}, status=201)

        app.router.add_post("/v1/work-item-progress/{request_id}/usage", usage)
        server = TestServer(app)
        await server.start_server()
        try:
            url = str(server.make_url("/v1/work-item-progress/example-request/usage"))
            reporter = UsageReporter(url, "sbx.example-usage-token.signature")
            reporter.observe(_assistant(IMPLEMENTER, _sdk_usage(1_000_000, 500_000)))
            reporter.observe(
                _assistant(REVIEWER, _sdk_usage(200_000, 100_000), parent="toolu_example")
            )
            reviewer_totals = (
                {REVIEWER: _model_usage(200_000, 100_000)} if include_reviewer_totals else {}
            )
            await reporter.report(
                _result(
                    model_usage={
                        IMPLEMENTER: _model_usage(1_000_000, 500_000),
                        **reviewer_totals,
                    },
                    uuid="turn-a",
                ),
                IMPLEMENTER,
            )
            reporter.observe(_assistant(IMPLEMENTER, _sdk_usage(500_000, 200_000)))
            await reporter.report(
                _result(
                    model_usage={
                        IMPLEMENTER: _model_usage(1_500_000, 700_000),
                        **reviewer_totals,
                    },
                    uuid="turn-b",
                ),
                IMPLEMENTER,
            )
        finally:
            await server.close()

    anyio.run(drive)
    assert len(captured) == 2

    client, github, sink, _book = priced
    request_id = _admit(client, github, sink, 9630)
    _reconcile()
    epoch = _start_running(client, request_id)
    for body in captured:
        response = client.post(
            f"/v1/work-item-progress/{request_id}/usage",
            headers={"X-API-Key": _token(request_id)},
            json=body,
        )
        assert response.status_code == 201, response.text
    rows = _stored(request_id)
    by_turn = {(row["turn_id"], row["role"], row["model"]): row for row in rows}
    assert set(by_turn) == {
        ("turn-a", "implementer", IMPLEMENTER),
        ("turn-a", "reviewer", REVIEWER),
        ("turn-b", "implementer", IMPLEMENTER),
    }
    assert by_turn[("turn-b", "implementer", IMPLEMENTER)]["input_tokens"] == 500_000
    assert by_turn[("turn-b", "implementer", IMPLEMENTER)]["output_tokens"] == 200_000
    assert by_turn[("turn-a", "reviewer", REVIEWER)]["output_tokens"] == 100_000
    assert sum(row["output_tokens"] for row in rows) == 800_000

    _finish_failed(client, request_id, epoch, "runner_escalated")
    _reconcile()
    (comment,) = _marked(sink, request_id)
    (usage,) = [line for line in comment["body"].splitlines() if line.startswith("Usage:")]
    assert usage == (
        "Usage: implementer 2,200,000 tokens ($2.90), reviewers 300,000 tokens ($0.40), "
        f"total $3.30 (estimated from {SOURCE} prices as of 2026-09-01)"
    )


# --- a context-window suffix on the model id (#3992) --------------------------------
#
# Recorded from https://openrouter.ai/api/v1/models on 2026-10-05, trimmed to the
# entries near the Opus id. Its rates reproduce the reviewer cost a factory run
# stored for the base id (0.155917 for 16 input, 45,517 cache read, 29,094 cache
# write and 64 output tokens).

MODELS_PAYLOAD = json.loads(
    (Path(__file__).resolve().parent / "fixtures" / "openrouter_models_2026-10-05.json").read_text()
)
FAST = "z-ai/glm-5.3-flash"
OPUS = "anthropic/claude-opus-5.5"
OPUS_1M = f"{OPUS}[1m]"


def test_a_context_window_suffix_is_priced_at_the_base_models_rates() -> None:
    assert match_price(MODELS_PAYLOAD, OPUS_1M) == {
        "prompt": Decimal("0.000004"),
        "completion": Decimal("0.00002"),
        "cache_read": Decimal("0.0000002"),
        "cache_write": Decimal("0.000005"),
    }
    assert match_price(MODELS_PAYLOAD, "claude-opus-5-5[1m]") == match_price(MODELS_PAYLOAD, OPUS)
    assert match_price(MODELS_PAYLOAD, "anthropic/claude-opus-5.6[1m]") is None
    batch = match_price(MODELS_PAYLOAD, f"{OPUS}:batch")
    assert batch is not None
    assert batch["prompt"] == Decimal("0.000002")


@pytest.fixture
def recorded_prices(admitted: Any) -> Iterator[Any]:  # noqa: F811
    """The real price book, reading the recorded payload over HTTP."""

    payload = json.dumps(MODELS_PAYLOAD).encode()

    class _Handler(BaseHTTPRequestHandler):
        def do_GET(self) -> None:  # noqa: N802
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)

        def log_message(self, *_args: Any) -> None:
            return

    server = ThreadingHTTPServer(("127.0.0.1", 0), _Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    client, github, sink = admitted
    book = OpenRouterPriceBook(f"http://127.0.0.1:{server.server_port}/api/v1/models")
    client.app.dependency_overrides[get_price_book] = lambda: book
    try:
        yield client, github, sink
    finally:
        client.app.dependency_overrides.pop(get_price_book, None)
        server.shutdown()
        server.server_close()


def test_a_suffixed_opus_run_is_priced_in_full_and_counted_once(recorded_prices: Any) -> None:
    """The runner's report for a run keyed ``[1m]`` prices every row.

    The SDK keys ``model_usage`` with the configured id and
    ``AssistantMessage.model`` with the base id (installed claude_agent_sdk/types.py).
    """

    captured: list[dict[str, Any]] = []

    def _sdk_usage(inp: int, out: int, cached: int = 0, write: int = 0) -> dict[str, int]:
        return {
            "input_tokens": inp,
            "output_tokens": out,
            "cache_read_input_tokens": cached,
            "cache_creation_input_tokens": write,
        }

    def _model_usage(inp: int, out: int, cached: int = 0, write: int = 0) -> dict[str, int]:
        return {
            "inputTokens": inp,
            "outputTokens": out,
            "cacheReadInputTokens": cached,
            "cacheCreationInputTokens": write,
        }

    async def drive() -> None:
        app = web.Application()

        async def usage(request: web.Request) -> web.Response:
            captured.append(await request.json())
            return web.json_response({"recorded": True}, status=201)

        app.router.add_post("/v1/work-item-progress/{request_id}/usage", usage)
        async with TestServer(app) as server:
            url = str(server.make_url("/v1/work-item-progress/example-request/usage"))
            reporter = UsageReporter(url, "sbx.example-usage-token.signature")
            reporter.observe(
                AssistantMessage(
                    content=[TextBlock(text="x")],
                    model=OPUS,
                    usage=_sdk_usage(16, 64, cached=45517, write=29094),
                    parent_tool_use_id="toolu_example",
                    message_id="msg_reviewer_example",
                )
            )
            await reporter.report(
                ResultMessage(
                    subtype="success",
                    duration_ms=1,
                    duration_api_ms=1,
                    is_error=False,
                    num_turns=1,
                    session_id="sdk-session-PLACEHOLDER",
                    result="done",
                    uuid="turn-suffixed",
                    model_usage={
                        FAST: _model_usage(35696, 9279, cached=750720),
                        OPUS_1M: _model_usage(16, 4498, cached=45517, write=29094),
                    },
                ),
                OPUS_1M,
            )

    anyio.run(drive)
    assert len(captured) == 1

    client, github, sink = recorded_prices
    request_id = _admit(client, github, sink, 9650)
    work_item_id = _request(9650)["work_item_id"]
    _reconcile()
    epoch = _start_running(client, request_id)
    response = client.post(
        f"/v1/work-item-progress/{request_id}/usage",
        headers={"X-API-Key": _token(request_id)},
        json=captured[0],
    )
    assert response.status_code == 201, response.text

    rows = {(row["role"], row["model"]): row for row in _stored(request_id)}
    assert set(rows) == {
        ("implementer", FAST),
        ("implementer", OPUS_1M),
        ("reviewer", OPUS_1M),
    }
    assert all(row["estimated_cost_usd"] is not None for row in rows.values())
    assert rows[("reviewer", OPUS_1M)]["estimated_cost_usd"] == Decimal("0.155917")
    assert rows[("implementer", OPUS_1M)]["estimated_cost_usd"] == Decimal("0.088680")
    assert rows[("implementer", FAST)]["estimated_cost_usd"] == Decimal("0.032516")

    headers = {"X-API-Key": get_settings().api_key}
    body = client.get(f"/work-items/{work_item_id}/usage", headers=headers).json()
    assert body["cost_complete"] is True
    assert _money(body["estimated_cost_usd"]) == sum(
        (_money(entry["estimated_cost_usd"]) for entry in body["models"]), Decimal(0)
    )
    assert _money(body["estimated_cost_usd"]) == Decimal("0.277113")

    _finish_failed(client, request_id, epoch, "runner_escalated")
    _reconcile()
    (comment,) = _marked(sink, request_id)
    (usage,) = [line for line in comment["body"].splitlines() if line.startswith("Usage:")]
    assert "cost unknown" not in usage
    assert usage.startswith(
        "Usage: implementer 800,129 tokens ($0.12), reviewers 74,691 tokens ($0.16), "
        "total $0.28 (estimated from http://127.0.0.1:"
    ), usage
