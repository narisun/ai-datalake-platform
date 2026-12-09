"""KPI monitor pages: heatmap cells, exception ranking, formatting and the routes."""

from __future__ import annotations

import asyncio
import json
from typing import Any

import httpx
import pytest
from fastapi.testclient import TestClient

from datalake.explore.app import ROLE_COOKIE, create_app
from datalake.explore.cube_client import CubeClient, CubeError
from datalake.explore.kpi import (
    KeepWarm,
    Warmer,
    format_value,
    heatmap,
    landing_queries,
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
    assert serve["South"].url == "/kpi?pillar=Serve&seg=South"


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


def test_the_monitor_shows_pillars_heatmap_and_ranked_exceptions(
    browser: TestClient, fake: FakeKpiCube
) -> None:
    page = browser.get("/kpi?dim=Geography")
    assert page.status_code == 200
    assert 'href="/kpi?pillar=Serve&amp;seg=South"' in page.text
    assert "2 exceptions · 2/2 assessed" in page.text
    assert page.text.index("R10.first_attempt_rate</a>") < page.text.index("S1.service_level</a>")
    assert "Critical" in page.text
    assert "/static/medicalert-logo.svg" in page.text
    assert "Needs attention" in page.text
    latest = [q for q in fake.queries if q["dimensions"][0].startswith("kpi_results")]
    history = {_filter(q, "component_id") for q in latest if _filter(q, "is_latest") is None}
    assert {"G24.net_sales", "R1.active_members", "S1.service_level", "D1.amount"} <= history


def test_an_unknown_dimension_falls_back_to_geography(browser: TestClient) -> None:
    assert "Northeast" in browser.get("/kpi?dim=Shoe+size").text


def test_selecting_a_cell_lists_its_kpis_in_the_panel(browser: TestClient) -> None:
    page = browser.get("/kpi?pillar=Serve&seg=South")
    assert page.status_code == 200
    panel = page.text[page.text.index('aria-label="Drill-down"') :]
    assert "Serve · South" in panel
    assert panel.index("S1.service_level") < panel.index("S3.abandonment_rate")
    assert "R2.renewal_rate" not in panel


def test_the_old_cell_page_redirects_to_the_monitor(browser: TestClient) -> None:
    response = browser.get("/kpi/cell?pillar=Serve&dim=Geography&seg=South")
    assert response.headers["location"] == "/kpi?pillar=Serve&seg=South"


def test_selecting_a_kpi_shows_its_detail_in_the_panel(
    browser: TestClient, fake: FakeKpiCube
) -> None:
    page = browser.get("/kpi?pillar=Serve&seg=South&c=S1.service_level")
    panel = page.text[page.text.index('aria-label="Drill-down"') :]
    assert "Calls answered within 10 seconds / calls offered." in panel
    assert 'href="/cube/fct_cases?m=cases"' in panel
    assert 'href="/kpi/c/S1.service_level?dim=Geography&amp;seg=South"' in panel
    assert "/kpi?pillar=Serve&amp;seg=West&amp;c=S1.service_level" in panel
    history = [q for q in fake.queries if q.get("order")]
    assert ("S1.service_level", "Geography") in {
        (_filter(q, "component_id"), _filter(q, "dimension")) for q in history
    }
    assert all(_filter(q, "segment") is None for q in history)


def test_the_monitor_warms_the_likely_next_queries_once(
    browser: TestClient, fake: FakeKpiCube
) -> None:
    browser.get("/kpi?dim=Geography")
    warmed = [q for q in fake.queries if _filter(q, "is_latest") == "1"]
    assert {_filter(q, "dimension") for q in warmed} >= {"Channel", "Product", "All"}
    count = len(fake.queries)
    browser.get("/kpi?dim=Geography")
    # The page's own queries run again; nothing is warmed twice.
    assert len(fake.queries) - count <= 7


def test_the_catalog_filters_by_pillar_source_and_search(browser: TestClient) -> None:
    assert "Showing 1 of 2 KPIs" in browser.get("/kpi/catalog?src=missing").text
    assert "Showing 0 of 2 KPIs" in browser.get("/kpi/catalog?pillar=Grow").text
    assert "Showing 1 of 2 KPIs" in browser.get("/kpi/catalog?q=uptime").text


def test_the_logo_is_served(browser: TestClient) -> None:
    response = browser.get("/static/medicalert-logo.svg")
    assert response.status_code == 200
    assert response.headers["content-type"].startswith("image/svg+xml")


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
    assert "Latest period by segment" in page.text
    assert "Median of the previous 13 periods, tolerance 3 percentage points" in page.text


def test_an_unknown_component_is_a_problem(browser: TestClient) -> None:
    assert browser.get("/kpi/c/X9.nothing").status_code == 404


def test_without_a_role_the_monitor_asks_for_one() -> None:
    http = httpx.AsyncClient(transport=httpx.MockTransport(FakeKpiCube().handle))
    app = create_app(CubeClient(http, "http://cube:4000", "secret"), ["analyst"])
    response = TestClient(app, follow_redirects=False).get("/kpi")
    assert response.headers["location"] == "/role"


# --- Keeping Cube warm ----------------------------------------------------------------


class StubCube(CubeClient):
    """Answers every query as the fake does; refuses one role; can be made slow."""

    def __init__(self, fake: FakeKpiCube, refused: str = "") -> None:
        super().__init__(httpx.AsyncClient(), "http://cube:4000", "secret")
        self.fake = fake
        self.refused = refused
        self.delay = 0.0
        self.calls: list[tuple[str, dict[str, Any]]] = []

    async def load(self, role: str, query: dict[str, Any]) -> list[dict[str, Any]]:
        self.calls.append((role, query))
        if role == self.refused:
            raise CubeError("role may not see kpi_results")
        await asyncio.sleep(self.delay)
        request = httpx.Request("POST", "http://cube:4000/load", json={"query": query})
        return self.fake.handle(request).json()["data"]


def _keep_warm(stub: StubCube) -> tuple[KeepWarm, Warmer]:
    warmer = Warmer(stub)
    return KeepWarm(stub, warmer, ["analyst", "finance"]), warmer


def test_keep_warm_warms_each_role_once_until_cube_answers_slowly(
    fake: FakeKpiCube, monkeypatch: pytest.MonkeyPatch
) -> None:
    stub = StubCube(fake, refused="finance")
    keep, warmer = _keep_warm(stub)

    async def scenario() -> list[list[str]]:
        rounds = [await keep.tick()]
        await warmer.idle()
        first = len(stub.calls)
        rounds.append(await keep.tick())  # cached: only the probe
        assert len(stub.calls) == first + 1
        monkeypatch.setattr(KeepWarm, "COLD", 0.01)
        stub.delay = 0.02  # a new dbt build: Cube has nothing cached
        rounds.append(await keep.tick())
        await warmer.idle()
        return rounds

    assert asyncio.run(scenario()) == [["analyst"], [], ["analyst"]]
    warmed = {
        (_filter(q, "dimension"), _filter(q, "component_id"))
        for role, q in stub.calls
        if role == "analyst"
    }
    assert ("Channel", None) in warmed
    assert ("All", "G24.net_sales") in warmed
    assert ("All", "S1.service_level") in warmed  # the top exception in the fake
    # The refused role was probed once and then left alone.
    assert [r for r, _ in stub.calls].count("finance") == 1


def test_landing_queries_cover_every_dimension_and_the_catalog() -> None:
    queries = landing_queries(ROWS)
    dims = {_filter(q, "dimension") for q in queries if _filter(q, "is_latest") == "1"}
    assert dims == {
        "All",
        "Member type",
        "Plan and funding",
        "Lifecycle",
        "Channel",
        "Product",
        "Geography",
        "Partner and program",
        "Engagement and value",
    }
    assert any(q["dimensions"][0].startswith("kpi_catalog") for q in queries)


def test_the_app_runs_the_warm_up_while_it_serves(fake: FakeKpiCube) -> None:
    http = httpx.AsyncClient(transport=httpx.MockTransport(fake.handle))
    app = create_app(CubeClient(http, "http://cube:4000", "secret"), ["analyst"])
    with TestClient(app) as client:
        client.cookies.set(ROLE_COOKIE, "analyst")
        assert client.get("/kpi").status_code == 200
    assert any(_filter(q, "dimension") == "Channel" for q in fake.queries)
