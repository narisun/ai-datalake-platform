"""KPI monitor pages: the core scorecard, its drill-down pages, formatting and warm-up."""

from __future__ import annotations

import asyncio
import csv
import json
from pathlib import Path
from typing import Any

import httpx
import pytest
from fastapi.testclient import TestClient

from datalake.explore.app import ROLE_COOKIE, create_app
from datalake.explore.cube_client import CubeClient, CubeError
from datalake.explore.kpi import (
    HEADLINES,
    KeepWarm,
    Warmer,
    core_heatmap,
    core_view,
    format_value,
    landing_queries,
    period_label,
    ranked_exceptions,
    trend_svg,
    worst,
)
from datalake.explore.scorecard import BY_KEY, CORE, PILLARS, core_of, tier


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


REGISTER = Path(__file__).parents[2] / "dbt" / "seeds" / "kpi_register.csv"


def test_the_scorecard_has_24_core_kpis_in_four_pillars() -> None:
    assert len(CORE) == 24
    assert sorted(k.number for k in CORE) == list(range(1, 25))
    sizes = {p: sum(k.pillar == p for k in CORE) for p in PILLARS}
    assert sizes == {"Grow": 4, "Retain": 7, "Serve": 7, "Donations": 6}


def test_every_register_kpi_has_one_tier_and_core_measures_exist() -> None:
    with REGISTER.open(encoding="utf-8") as handle:
        rows = list(csv.DictReader(handle))
    components = {r["component_id"] for r in rows}
    kpis = {r["kpi_id"] for r in rows}
    for k in CORE:
        assert set(k.measures) | set(k.related) <= components, k.name
    tiers = {t: {i for i in kpis if tier(i) == t} for t in ("Core", "Management", "Diagnostic")}
    assert {t: len(ids) for t, ids in tiers.items()} == {
        "Core": 36,
        "Management": 35,
        "Diagnostic": 20,
    }


def test_a_measure_belongs_to_its_core_kpi_or_the_one_it_explains() -> None:
    assert core_of("S2.answer_p95") is BY_KEY["3"]
    assert core_of("R12.decline_rate") is BY_KEY["13"]
    assert core_of("G99.unknown") is None


def test_a_core_kpi_takes_its_most_severe_measure() -> None:
    view = core_view(BY_KEY["3"], [r for r in ROWS if r["segment"] == "South"], {})
    assert view.status == "Alert"
    assert view.exceptions == 2
    assert view.headline is not None
    assert view.headline.component_id == "S1.service_level"
    assert core_view(BY_KEY["23"], ROWS, {}).status == "Not measured"


def test_the_heatmap_has_a_line_per_reporting_core_kpi() -> None:
    segments, lines = core_heatmap([BY_KEY["3"], BY_KEY["10"], BY_KEY["4"]], ROWS, {}, "Geography")
    assert segments == ["Northeast", "South", "West"]
    assert [k.number for k, _ in lines] == [3, 10]  # KPI 4 reports no segment
    answer = dict(zip(segments, lines[0][1], strict=True))
    assert answer["Northeast"] is None
    south = answer["South"]
    assert south is not None
    assert (south.status, south.exceptions, south.value) == ("Alert", 2, "80.0%")
    assert south.url == "/kpi/k/3?dim=Geography&seg=South"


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


def _catalog(component: str, pillar: str, name: str, **more: Any) -> dict[str, Any]:
    return {
        "component_id": component,
        "kpi_id": component.split(".")[0],
        "pillar": pillar,
        "kpi_name": f"{name} KPI",
        "component_name": name,
        "unit": "percent",
        "grain": "W",
        "direction": "higher",
        "baseline_method": "median13",
        "tolerance": "3",
        "tolerance_kind": "pp",
        "source_status": "Live",
        "missing_source": None,
        "owner": "Emergency Services",
        "definition": f"{name}: the definition.",
        "drill": None,
        "latest_value": "0.8",
        "latest_status": "On track",
        **more,
    }


CATALOG = [
    _catalog(
        "S1.service_level",
        "Serve",
        "Answered within 10 seconds",
        definition="Calls answered within 10 seconds / calls offered.",
        drill="fct_cases?m=cases",
        latest_status="Alert",
    ),
    _catalog("S3.abandonment_rate", "Serve", "Abandonment rate"),
    _catalog("R2.renewal_rate", "Retain", "Renewal rate of the due cohort"),
    _catalog("R12.decline_rate", "Retain", "Decline rate", latest_status="Alert", owner="Finance"),
    _catalog(
        "S6",
        "Serve",
        "Emergency Service Availability (Uptime)",
        kpi_name="Emergency Service Availability (Uptime)",
        unit=None,
        source_status="Source not connected",
        missing_source="Telephony uptime monitoring",
        latest_value=None,
        latest_status=None,
    ),
]

# The latest overall result of each component.
OVERALL = [
    _result("S1.service_level", "Serve", "All", "Alert", breach_in_tolerances="2.5"),
    _result("S3.abandonment_rate", "Serve", "All", "Watch", breach_in_tolerances="0.4"),
    _result("R2.renewal_rate", "Retain", "All", "On track"),
    _result("R12.decline_rate", "Retain", "All", "Alert", notification="Critical"),
]


def _prefixed(rows: list[dict[str, Any]], cube: str) -> list[dict[str, Any]]:
    return [{f"{cube}.{k}": v for k, v in row.items()} for row in rows]


def _filter(query: dict[str, Any], member: str) -> str | None:
    for item in query.get("filters", []):
        if item["member"].endswith(f".{member}"):
            return item["values"][0]
    return None


def _values(query: dict[str, Any], member: str) -> list[str] | None:
    for item in query.get("filters", []):
        if item["member"].endswith(f".{member}"):
            return list(item["values"])
    return None


class FakeKpiCube:
    def __init__(self) -> None:
        self.queries: list[dict[str, Any]] = []

    def handle(self, request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/meta"):
            return httpx.Response(200, json={"cubes": []})
        query = json.loads(request.content)["query"]
        self.queries.append(query)
        components = _values(query, "component_id")
        if query["dimensions"][0].startswith("kpi_catalog"):
            rows = [r for r in CATALOG if components is None or r["component_id"] in components]
            return httpx.Response(200, json={"data": _prefixed(rows, "kpi_catalog")})
        dimension = _filter(query, "dimension")
        rows = [{**r, "dimension": "All"} for r in OVERALL] if dimension == "All" else ROWS
        rows = [r for r in rows if dimension in (None, r["dimension"])]
        if components is not None:
            rows = [r for r in rows if r["component_id"] in components]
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


def _crumbs(html: str) -> str:
    start = html.index('aria-label="Breadcrumb"')
    return html[start : html.index("</nav>", start)]


def test_the_scorecard_shows_the_24_core_kpis_by_pillar(
    browser: TestClient, fake: FakeKpiCube
) -> None:
    page = browser.get("/kpi")
    assert page.status_code == 200
    assert page.text.count('class="tile ') == 24
    for pillar in PILLARS:
        assert f'href="/kpi/p/{pillar}"' in page.text
    assert 'href="/kpi/k/3"' in page.text  # emergency call answer, in Alert
    assert "Waiting for Telephony uptime monitoring" in page.text
    assert 'aria-label="Drill-down"' not in page.text  # no side panel
    assert "/static/medicalert-logo.svg" in page.text
    # The sparklines come from one query for every headline.
    lists = [_values(q, "component_id") for q in fake.queries]
    assert list(HEADLINES) in lists


def test_the_scorecard_lists_core_exceptions_and_what_lies_beneath(browser: TestClient) -> None:
    text = browser.get("/kpi").text
    attention = text[text.index("Needs attention on the scorecard") : text.index("Beneath the")]
    assert attention.index("S1.service_level") < attention.index("S3.abandonment_rate")
    assert "R12.decline_rate" not in attention
    beneath = text[text.index('id="beneath-title"') :]
    assert 'href="/kpi/c/R12.decline_rate"' in beneath
    assert 'href="/kpi/k/13"' in beneath  # the core KPI it explains


@pytest.mark.parametrize(
    ("old", "new"),
    [
        (
            "/kpi?c=S1.service_level&dim=Geography&seg=South",
            "/kpi/c/S1.service_level?dim=Geography&seg=South",
        ),
        ("/kpi?pillar=Serve&dim=Channel", "/kpi/p/Serve?dim=Channel"),
        ("/kpi/cell?pillar=Serve&dim=Geography&seg=South", "/kpi/p/Serve"),
        ("/kpi/p/Nowhere", "/kpi"),
    ],
)
def test_old_and_unknown_links_redirect(browser: TestClient, old: str, new: str) -> None:
    response = browser.get(old)
    assert response.status_code == 303
    assert response.headers["location"] == new


def test_a_pillar_page_maps_its_core_kpis_by_segment(browser: TestClient) -> None:
    page = browser.get("/kpi/p/Serve")
    assert page.status_code == 200
    crumbs = _crumbs(page.text)
    assert '<a href="/kpi">Scorecard</a>' in crumbs
    assert '<span aria-current="page">Serve</span>' in crumbs
    assert page.text.count('class="tile ') == 7
    assert 'href="/kpi/k/3?dim=Geography&amp;seg=South"' in page.text
    assert 'value="/kpi/p/Serve?dim=Channel"' in page.text  # the dimension picker
    assert 'aria-label="Drill-down"' not in page.text


def test_a_core_kpi_page_drills_by_segment_with_a_trail_back_up(browser: TestClient) -> None:
    page = browser.get("/kpi/k/3?dim=Geography&seg=South")
    assert page.status_code == 200
    crumbs = _crumbs(page.text)
    for link in ('href="/kpi"', 'href="/kpi/p/Serve"', 'href="/kpi/k/3"'):
        assert link in crumbs
    assert '<span aria-current="page">Geography: South</span>' in crumbs
    assert "Up to 3 · Emergency call answer" in crumbs
    # The measures in the segment link on to the measure page for the same segment.
    assert 'href="/kpi/c/S1.service_level?dim=Geography&amp;seg=South"' in page.text
    # The breakdown drills sideways to the other segments.
    assert 'href="/kpi/k/3?dim=Geography&amp;seg=West"' in page.text
    assert 'href="/cube/fct_cases?m=cases"' in page.text
    assert 'aria-label="Drill-down"' not in page.text


def test_a_core_kpi_page_shows_what_explains_it(browser: TestClient) -> None:
    page = browser.get("/kpi/k/13")
    related = page.text[page.text.index("What explains it") :]
    assert 'href="/kpi/c/R12.decline_rate"' in related
    assert "Critical" in related


def test_an_unknown_core_kpi_is_a_problem(browser: TestClient) -> None:
    assert browser.get("/kpi/k/99").status_code == 404


def test_the_catalog_filters_by_pillar_source_tier_and_search(browser: TestClient) -> None:
    assert "Showing 1 of 5 KPIs" in browser.get("/kpi/catalog?src=missing").text
    assert "Showing 0 of 5 KPIs" in browser.get("/kpi/catalog?pillar=Grow").text
    assert "Showing 1 of 5 KPIs" in browser.get("/kpi/catalog?q=uptime").text
    assert "Showing 1 of 5 KPIs" in browser.get("/kpi/catalog?tier=Management").text


def test_the_logo_is_served(browser: TestClient) -> None:
    response = browser.get("/static/medicalert-logo.svg")
    assert response.status_code == 200
    assert response.headers["content-type"].startswith("image/svg+xml")


def test_the_catalog_lists_live_and_unconnected_kpis_with_their_tier(browser: TestClient) -> None:
    page = browser.get("/kpi/catalog")
    assert "Source not connected" in page.text
    assert "Telephony uptime monitoring" in page.text
    assert 'href="/kpi/c/S1.service_level"' in page.text
    assert 'href="/kpi/k/13"' in page.text  # R12 explains core KPI 13
    assert 'aria-label="Drill-down"' not in page.text


def test_a_measure_page_has_its_trail_definition_trend_breakdown_and_records(
    browser: TestClient,
) -> None:
    page = browser.get("/kpi/c/S1.service_level?dim=Geography&seg=South")
    assert page.status_code == 200
    crumbs = _crumbs(page.text)
    assert 'href="/kpi/k/3"' in crumbs
    assert 'href="/kpi/c/S1.service_level"' in crumbs
    assert '<span aria-current="page">Geography: South</span>' in crumbs
    assert "Calls answered within 10 seconds / calls offered." in page.text
    assert 'href="/cube/fct_cases?m=cases"' in page.text
    assert 'href="/kpi/c/S1.service_level?dim=Geography&amp;seg=West"' in page.text
    assert "Latest period by geography" in page.text
    assert "Median of the previous 13 periods, tolerance 3 percentage points" in page.text
    assert 'aria-label="Drill-down"' not in page.text


def test_an_unknown_component_is_a_problem(browser: TestClient) -> None:
    assert browser.get("/kpi/c/X9.nothing").status_code == 404


def test_the_scorecard_warms_the_likely_next_queries_once(
    browser: TestClient, fake: FakeKpiCube
) -> None:
    browser.get("/kpi")
    assert any(_filter(q, "dimension") == "Geography" for q in fake.queries)
    count = len(fake.queries)
    browser.get("/kpi")
    # The page's own three queries run again; nothing is warmed twice.
    assert len(fake.queries) - count == 3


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
    assert any(_values(q, "component_id") == list(HEADLINES) for _, q in stub.calls)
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
