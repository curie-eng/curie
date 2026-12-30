"""DB-free contract for the work-item cost summary route and schema (#6515)."""

from __future__ import annotations

from decimal import Decimal
from typing import Any

from curie_api.export_openapi import build_openapi
from curie_api.main import create_app
from curie_api.schemas.workitems import WorkItemCostSummaryOut
from fastapi.routing import APIRoute


def _api_routes(routes: Any, seen: set[int]) -> list[APIRoute]:
    found: list[APIRoute] = []
    for route in routes or []:
        if id(route) in seen:
            continue
        seen.add(id(route))
        if isinstance(route, APIRoute):
            found.append(route)
        found.extend(_api_routes(getattr(route, "routes", None), seen))
        original = getattr(route, "original_router", None)
        if original is not None:
            found.extend(_api_routes(getattr(original, "routes", None), seen))
    return found


def test_cost_summary_route_is_declared_before_work_item_detail() -> None:
    paths = [route.path for route in _api_routes(create_app().routes, set())]
    assert "/work-items/cost-summary" in paths
    assert "/work-items/{work_item_id}" in paths
    assert paths.index("/work-items/cost-summary") < paths.index("/work-items/{work_item_id}")


def test_openapi_declares_cost_summary_path_and_bounds() -> None:
    document = build_openapi()
    operation = document["paths"]["/work-items/cost-summary"]["get"]
    params = {param["name"]: param for param in operation.get("parameters", [])}
    days = params["days"]
    assert days["required"] is False
    assert days["schema"]["minimum"] == 1
    assert days["schema"]["maximum"] == 365
    assert days["schema"].get("default") == 30

    schema = document["components"]["schemas"]["WorkItemCostSummaryOut"]
    assert {
        "days",
        "tickets",
        "pull_requests",
        "merged_pull_requests",
        "total_estimated_cost_usd",
        "average_per_merged_pull_request_usd",
        "incomplete_cost_tickets",
    } <= set(schema["properties"])


def test_cost_summary_schema_serializes_a_null_average() -> None:
    summary = WorkItemCostSummaryOut(
        days=30,
        tickets=0,
        pull_requests=0,
        merged_pull_requests=0,
        total_estimated_cost_usd=Decimal("0"),
        average_per_merged_pull_request_usd=None,
        incomplete_cost_tickets=0,
    )
    payload = summary.model_dump(mode="json")
    assert payload["average_per_merged_pull_request_usd"] is None
    assert Decimal(str(payload["total_estimated_cost_usd"])) == Decimal("0")
