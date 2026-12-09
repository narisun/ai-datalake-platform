"""KPI monitor pages: heatmap cells, exception ranking, formatting and the routes."""

from __future__ import annotations

import json
from typing import Any

import httpx
import pytest
from fastapi.testclient import TestClient

from datalake.explore.app import ROLE_COOKIE, create_app
from datalake.explore.cube_client import CubeClient
from datalake.explore.kpi import (
    format_value,
    heatmap,
    period_label,
    ranked_exceptions,
    trend_svg,
    worst,
)


def _result(component: str, pillar: str, segment: str, status: str, **more: Any) -> dict[str, Any]:
    return {
        "result_id": f"{component}|{segment}",
        "component_id": component,
        "kpi_id": component.split(".")[0],
        "pillar": pillar,
        "kpi_name": "A KPI",
        "component_name": component,
        "unit": "percent",
        "grain": "W",
        "period_start": "2026-11-23T00:00:00.000",
        "dimension": "Geography",
        "segment": segment,
        "value": "0.8",
        "baseline": "0.9",
        "lower_limit": "0.87",
        "upper_limit": None,
        "sample_size": "120",
        "status": status,
        "signal": None,
        "notification": None,
        "breach_in_tolerances": None,
        **more,
    }


ROWS = [
    _result("S1.service_level", "Serve", "South", "Alert", breach_in_tolerances="2.5"),
    _result("S3.abandonment_rate", "Serve", "South", "Watch", breach_in_tolerances="0.3"),
    _result("S1.service_level", "Serve", "West", "On track"),
    _result("R2.renewal_rate", "Retain", "Northeast", "Alert", breach_in_tolerances="1.1"),
    _result(
        "R10.first_attempt_rate",
        "Retain",
        "West",
        "Alert",
        breach_in_tolerances="0.6",
        notification="Critical",
    ),
    _result("R5.mrr", "Retain", "West", "Suppressed"),
]


def test_a_cell_takes_its_most_severe_status_and_counts_coverage() -> None:
    segments, grid = heatmap(ROWS, "Geography")
    assert segments == ["Northeast", "South", "West"]
    serve = {c.segment: c for c in grid[2]}
    assert (serve["South"].status, serve["South"].exceptions) == ("Alert", 2)
    assert (serve["South"].assessed, serve["South"].eligible) == (2, 2)
    assert serve["Northeast"].eligible == 0
    retain_west = {c.segment: c for c in grid[1]}["West"]
    assert (retain_west.status, retain_west.assessed, retain_west.eligible) == ("Alert", 1, 2)
    assert "pillar=Serve" in serve["South"].url
    assert "seg=South" in serve["South"].url


def test_worst_ignores_statuses_that_were_not_assessed() -> None:
    assert worst(["Suppressed", "No data"]) == "No data"
    assert worst(["On track", "Watch"]) == "Watch"


def test_exceptions_rank_alerts_first_then_critical_then_by_breach() -> None:
    ranked = [(r["component_id"], r["segment"]) for r in ranked_exceptions(ROWS)]
    assert ranked == [
        ("R10.first_attempt_rate", "West"),
        ("S1.service_level", "South"),
        ("R2.renewal_rate", "Northeast"),
        ("S3.abandonment_rate", "South"),
    ]


@pytest.mark.parametrize(
    ("value", "unit", "shown"),
    [
        ("0.9123", "percent", "91.2%"),
        ("1234.5", "currency", "$1,234"),
        ("42.5", "currency", "$42.50"),
        ("3.456", "multiple", "3.46x"),
        ("1", "days", "1.0 day"),
        ("12.25", "seconds", "12.2 seconds"),
        ("60123", "count", "60,123"),
        (None, "count", ""),
    ],
)
def test_values_are_shown_in_their_unit(value: str | None, unit: str, shown: str) -> None:
    assert format_value(value, unit) == shown


def test_period_labels() -> None:
    assert period_label("2026-11-01T00:00:00.000", "M") == "Nov 2026"
    assert period_label("2026-10-01", "Q") == "Q4 2026"
    assert period_label("2026-11-23", "W") == "week of 2026-11-23"


def test_the_trend_draws_value_baseline_and_limits() -> None:
    history = [
        _result("S1.service_level", "Serve", "South", status, period_start=f"2026-{m:02d}-01")
        for m, status in ((9, "On track"), (10, "Watch"), (11, "Alert"))
    ]
    svg = trend_svg(history)
    assert svg.startswith("<svg")
    assert svg.count("<circle") == 3
    assert 'class="pt alert"' in svg
    assert 'class="baseline"' in svg
    assert trend_svg(history[:1]) == ""


# --- Routes ---------------------------------------------------------------------------

CATALOG = [
    {
        "component_id": "S1.service_level",
        "kpi_id": "S1",
        "pillar": "Serve",
        "kpi_name": "Emergency Call Answer Service Level (SL)",
        "component_name": "Answered within 10 seconds",
        "unit": "percent",
        "grain": "W",
        "direction": "higher",
        "baseline_method": "median13",
        "tolerance": "3",
        "tolerance_kind": "pp",
        "source_status": "Live",
        "missing_source": None,
        "owner": "Emergency Services",
        "definition": "Calls answered within 10 seconds / calls offered.",
        "drill": "fct_cases?m=cases",
        "latest_value": "0.82",
        "latest_status": "Alert",
    },
    {
        "component_id": "S6",
        "kpi_id": "S6",
        "pillar": "Serve",
        "kpi_name": "Emergency Service Availability (Uptime)",
        "component_name": "Emergency Service Availability (Uptime)",
        "unit": None,
        "grain": "W",
        "direction": None,
        "baseline_method": None,
        "tolerance": None,
        "tolerance_kind": None,
        "source_status": "Source not connected",
        "missing_source": "Telephony uptime monitoring",
        "owner": "Emergency Services",
        "definition": "Available minutes / scheduled minutes.",
        "drill": None,
        "latest_value": None,
        "latest_status": None,
    },
]


def _prefixed(rows: list[dict[str, Any]], cube: str) -> list[dict[str, Any]]:
    return [{f"{cube}.{k}": v for k, v in row.items()} for row in rows]


def _filter(query: dict[str, Any], member: str) -> str | None:
    for item in query.get("filters", []):
        if item["member"].endswith(f".{member}"):
            return item["values"][0]
    return None


class FakeKpiCube:
    def __init__(self) -> None:
        self.queries: list[dict[str, Any]] = []

    def handle(self, request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/meta"):
            return httpx.Response(200, json={"cubes": []})
        query = json.loads(request.content)["query"]
        self.queries.append(query)
        if query["dimensions"][0].startswith("kpi_catalog"):
            component = _filter(query, "component_id")
            rows = [r for r in CATALOG if component in (None, r["component_id"])]
            return httpx.Response(200, json={"data": _prefixed(rows, "kpi_catalog")})
        dimension = _filter(query, "dimension")
        rows = [r for r in ROWS if dimension in (None, r["dimension"])]
        if dimension == "All":
            rows = [{**r, "dimension": "All", "segment": "All"} for r in ROWS[:3]]
        for member in ("pillar", "segment", "component_id"):
            wanted = _filter(query, member)
            if wanted is not None:
                rows = [r for r in rows if r[member] == wanted]
        return httpx.Response(200, json={"data": _prefixed(rows, "kpi_results")})


@pytest.fixture
def fake() -> FakeKpiCube:
    return FakeKpiCube()


@pytest.fixture
def browser(fake: FakeKpiCube) -> TestClient:
    http = httpx.AsyncClient(transport=httpx.MockTransport(fake.handle))
    app = create_app(CubeClient(http, "http://cube:4000", "secret"), ["analyst"])
    client = TestClient(app, follow_redirects=False)
    client.cookies.set(ROLE_COOKIE, "analyst")
    return client


def test_the_monitor_shows_the_heatmap_and_ranked_exceptions(
    browser: TestClient, fake: FakeKpiCube
) -> None:
    page = browser.get("/kpi?dim=Geography")
    assert page.status_code == 200
    assert "/kpi/cell?pillar=Serve&amp;dim=Geography&amp;seg=South" in page.text
    assert "2 exceptions · 2/2 assessed" in page.text
    assert page.text.index("R10 R10.first_attempt_rate") < page.text.index("S1 S1.service_level")
    assert "Critical" in page.text
    assert all(_filter(q, "is_latest") == "1" for q in fake.queries)


def test_an_unknown_dimension_falls_back_to_geography(browser: TestClient) -> None:
    assert "Northeast" in browser.get("/kpi?dim=Shoe+size").text


def test_a_cell_lists_its_kpis_most_severe_first(browser: TestClient) -> None:
    page = browser.get("/kpi/cell?pillar=Serve&dim=Geography&seg=South")
    assert page.status_code == 200
    assert page.text.index("S1.service_level") < page.text.index("S3.abandonment_rate")
    assert "R2.renewal_rate" not in page.text


def test_the_catalog_lists_live_and_unconnected_kpis(browser: TestClient) -> None:
    page = browser.get("/kpi/catalog")
    assert "2 KPIs in the framework; 1 are calculated" in page.text
    assert "Source not connected" in page.text
    assert "Telephony uptime monitoring" in page.text
    assert 'href="/kpi/c/S1.service_level"' in page.text


def test_a_component_page_has_its_definition_trend_breakdown_and_records(
    browser: TestClient,
) -> None:
    page = browser.get("/kpi/c/S1.service_level?dim=Geography&seg=South")
    assert page.status_code == 200
    assert "Calls answered within 10 seconds / calls offered." in page.text
    assert 'href="/cube/fct_cases?m=cases"' in page.text
    assert "/kpi/c/S1.service_level?dim=Geography&amp;seg=West" in page.text
    assert "Median of the previous 13 periods, tolerance 3 percentage points" in page.text


def test_an_unknown_component_is_a_problem(browser: TestClient) -> None:
    assert browser.get("/kpi/c/X9.nothing").status_code == 404


def test_without_a_role_the_monitor_asks_for_one() -> None:
    http = httpx.AsyncClient(transport=httpx.MockTransport(FakeKpiCube().handle))
    app = create_app(CubeClient(http, "http://cube:4000", "secret"), ["analyst"])
    response = TestClient(app, follow_redirects=False).get("/kpi")
    assert response.headers["location"] == "/role"
