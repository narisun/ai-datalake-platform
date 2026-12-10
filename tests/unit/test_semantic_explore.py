"""The Cube model generator, the explorer's URLs and queries, and the explorer app over a
fake Cube."""

# pyright: reportUnknownMemberType=false, reportUnknownArgumentType=false
# pyright: reportUnknownVariableType=false

from __future__ import annotations

import json
from typing import Any

import httpx
import pytest
from fastapi.testclient import TestClient

from datalake.explore.app import ROLE_COOKIE, create_app
from datalake.explore.cube_client import CubeClient, CubeError, sign_token
from datalake.explore.navigation import (
    Cut,
    NavigationError,
    View,
    cubes_from_meta,
    format_cuts,
    grouped_query,
    parse_cuts,
    parse_period,
    parse_view,
    period_label,
    row_value,
    rows_query,
)
from datalake.policy.policy_file import parse_access_rules
from datalake.semantic.cube_model import CubeModelError, build_cube_model

POLICY = parse_access_rules(
    """
hidden_schemas: [analytics_staging]
roles:
  analyst: {domains: [sales], max_classification: internal}
  support: {domains: [sales], max_classification: confidential}
  finance: {domains: [finance], max_classification: restricted}
"""
)


def _column(name: str, data_type: str, *tags: str) -> dict[str, Any]:
    return {"name": name, "data_type": data_type, "tags": list(tags)}


def _model(
    name: str,
    columns: list[dict[str, Any]],
    cube: dict[str, Any] | None,
    schema: str = "analytics_marts",
) -> dict[str, Any]:
    meta: dict[str, Any] = {"openmetadata": {"domain": "sales"}}
    if cube is not None:
        meta["cube"] = cube
    return {
        "resource_type": "model",
        "name": name,
        "schema": schema,
        "relation_name": f'"lake"."{schema}"."{name}"',
        "tags": ["internal"],
        "config": {"meta": meta},
        "columns": {c["name"]: c for c in columns},
    }


def _manifest(**overrides: Any) -> dict[str, Any]:
    customer = _model(
        "dim_customer",
        [
            _column("customer_id", "varchar"),
            _column("email", "varchar", "confidential"),
            _column("country", "varchar"),
        ],
        {"primary_key": "customer_id", "measures": [{"name": "customers", "type": "count"}]},
    )
    orders = _model(
        "fct_orders",
        [
            _column("order_id", "varchar"),
            _column("customer_id", "varchar"),
            _column("country", "varchar"),
            _column("ordered_at", "timestamp(6)"),
            _column("amount", "decimal(18,2)"),
        ],
        {
            "title": "Orders",
            "primary_key": "order_id",
            "measures": [
                {"name": "revenue", "type": "sum", "sql": "amount", "format": "number_2"},
                {"name": "orders", "type": "count"},
            ],
            "joins": [
                {"to": "dim_customer", "relationship": "many_to_one", "column": "customer_id"}
            ],
            "hierarchies": [{"name": "geography", "levels": ["country", "customer_id"]}],
        },
    )
    staging = _model(
        "stg_orders",
        [_column("order_id", "varchar")],
        {"primary_key": "order_id", "measures": [{"name": "n", "type": "count"}]},
        "analytics_staging",
    )
    plain = _model("agg_daily_revenue", [_column("order_date", "date")], None)
    nodes = {
        "model.p.dim_customer": customer,
        "model.p.fct_orders": orders,
        "model.p.stg_orders": staging,
        "model.p.agg_daily_revenue": plain,
    }
    nodes.update(overrides)
    return {"metadata": {"generated_at": "2026-12-09T03:00:00.000000Z"}, "nodes": nodes}


# --- the model generator -----------------------------------------------------------------


def test_only_marked_models_outside_hidden_schemas_become_cubes() -> None:
    cubes = {c["name"]: c for c in build_cube_model(_manifest(), POLICY)["cubes"]}
    assert set(cubes) == {"dim_customer", "fct_orders"}


def test_columns_become_typed_dimensions_and_measures_are_checked() -> None:
    orders = next(
        c for c in build_cube_model(_manifest(), POLICY)["cubes"] if c["name"] == "fct_orders"
    )
    types = {d["name"]: d["type"] for d in orders["dimensions"]}
    assert types == {
        "order_id": "string",
        "customer_id": "string",
        "country": "string",
        "ordered_at": "time",
        "amount": "number",
    }
    assert orders["sql_table"] == '"lake"."analytics_marts"."fct_orders"'
    assert orders["joins"] == [
        {
            "name": "dim_customer",
            "relationship": "many_to_one",
            "sql": "{CUBE}.customer_id = {dim_customer}.customer_id",
        }
    ]
    assert orders["meta"]["links"] == {"order_id": "fct_orders", "customer_id": "dim_customer"}
    assert orders["meta"]["time_dimension"] == "ordered_at"


def test_each_role_is_offered_only_members_at_or_below_its_ceiling() -> None:
    customer = next(
        c for c in build_cube_model(_manifest(), POLICY)["cubes"] if c["name"] == "dim_customer"
    )
    policies = {p["group"]: p["member_level"]["includes"] for p in customer["access_policy"]}
    # finance is in another domain, so it gets no policy and Cube denies it.
    assert set(policies) == {"analyst", "support"}
    assert "email" not in policies["analyst"]
    assert "email" in policies["support"]


@pytest.mark.parametrize(
    ("change", "message"),
    [
        ({"primary_key": "nope"}, "primary_key"),
        ({"measures": [{"name": "x", "type": "median", "sql": "amount"}]}, "unknown type"),
        ({"measures": [{"name": "x", "type": "sum"}]}, "needs a column"),
        ({"measures": []}, "at least one measure"),
        ({"joins": [{"to": "nowhere", "column": "customer_id"}]}, "is not a cube"),
        ({"hierarchies": [{"name": "h", "levels": ["country"]}]}, "bad levels"),
        (
            {"hierarchies": [{"name": "h", "levels": ["dim_customer.nope", "country"]}]},
            "bad levels",
        ),
        (
            {"hierarchies": [{"name": "h", "levels": ["stg_orders.order_id", "country"]}]},
            "bad levels",
        ),
        ({"label": "nope"}, "label"),
        ({"refresh_every": "soon"}, "refresh_every"),
        ({"refresh_every": "1 hour'; drop table x --"}, "refresh_every"),
        ({"measures": [{"name": "amount", "type": "sum", "sql": "amount"}]}, "already used"),
    ],
)
def test_bad_cube_blocks_are_refused(change: dict[str, Any], message: str) -> None:
    manifest = _manifest()
    spec = manifest["nodes"]["model.p.fct_orders"]["config"]["meta"]["cube"]
    spec.update(change)
    with pytest.raises(CubeModelError, match=message):
        build_cube_model(manifest, POLICY)


def test_a_cube_may_reuse_results_until_the_next_dbt_build() -> None:
    manifest = _manifest()
    spec = manifest["nodes"]["model.p.fct_orders"]["config"]["meta"]["cube"]
    spec["refresh_every"] = "1 hour"
    cubes = {c["name"]: c for c in build_cube_model(manifest, POLICY)["cubes"]}
    assert cubes["fct_orders"]["refresh_key"] == {
        "every": "1 hour",
        "sql": "SELECT '2026-12-09T03:00:00.000000Z'",
    }
    assert "refresh_key" not in cubes["dim_customer"]


def test_hierarchies_may_drill_through_a_joined_cube_and_live_in_meta() -> None:
    manifest = _manifest()
    spec = manifest["nodes"]["model.p.fct_orders"]["config"]["meta"]["cube"]
    spec["hierarchies"] = [{"name": "h", "levels": ["dim_customer.country", "customer_id"]}]
    spec["label"] = "order_id"
    orders = next(
        c for c in build_cube_model(manifest, POLICY)["cubes"] if c["name"] == "fct_orders"
    )
    assert "hierarchies" not in orders  # Cube's own hierarchies cannot cross cubes
    assert orders["meta"]["hierarchies"] == [
        {"name": "h", "levels": ["dim_customer.country", "customer_id"]}
    ]
    assert orders["meta"]["label"] == "order_id"


# --- navigation ---------------------------------------------------------------------------

META: dict[str, Any] = {
    "cubes": [
        {
            "name": "fct_orders",
            "title": "Orders",
            "meta": {
                "primary_key": "order_id",
                "time_dimension": "ordered_at",
                "links": {"order_id": "fct_orders", "customer_id": "dim_customer"},
                "hierarchies": [
                    {"name": "geography", "levels": ["country", "customer_id"]},
                    {"name": "tiers", "levels": ["dim_customer.tier", "customer_id"]},
                    {"name": "hidden", "levels": ["dim_customer.secret", "customer_id"]},
                ],
            },
            "dimensions": [
                {
                    "name": "fct_orders.order_id",
                    "title": "Orders Order id",
                    "shortTitle": "Order id",
                    "type": "string",
                },
                {"name": "fct_orders.customer_id", "shortTitle": "Customer id", "type": "string"},
                {"name": "fct_orders.country", "shortTitle": "Country", "type": "string"},
                {"name": "fct_orders.ordered_at", "shortTitle": "Ordered at", "type": "time"},
            ],
            "measures": [
                {
                    "name": "fct_orders.revenue",
                    "shortTitle": "Revenue",
                    "format": {"type": "custom-numeric", "value": ",.2~f", "alias": "number_2"},
                },
                {"name": "fct_orders.orders", "shortTitle": "Orders"},
            ],
        },
        {
            "name": "dim_customer",
            "title": "Customers",
            "meta": {
                "primary_key": "customer_id",
                "time_dimension": None,
                "links": {"customer_id": "dim_customer"},
                "label": "full_name",
            },
            "dimensions": [
                {"name": "dim_customer.customer_id", "shortTitle": "Customer id", "type": "string"},
                {"name": "dim_customer.full_name", "shortTitle": "Full name", "type": "string"},
                {"name": "dim_customer.country", "shortTitle": "Country", "type": "string"},
                {"name": "dim_customer.tier", "shortTitle": "Tier", "type": "string"},
                {"name": "dim_customer.joined_at", "shortTitle": "Joined at", "type": "time"},
            ],
            "measures": [{"name": "dim_customer.customers", "shortTitle": "Customers"}],
        },
    ]
}
CUBES = cubes_from_meta(META)
ORDERS = CUBES["fct_orders"]


@pytest.mark.parametrize(
    ("text", "granularity", "start", "end"),
    [
        ("2026", "year", "2026-01-01", "2026-12-31"),
        ("2026-Q4", "quarter", "2026-10-01", "2026-12-31"),
        ("2024-02", "month", "2024-02-01", "2024-02-29"),
        ("2026-11-05", "day", "2026-11-05", "2026-11-05"),
    ],
)
def test_periods(text: str, granularity: str, start: str, end: str) -> None:
    period = parse_period(text)
    assert (period.granularity, period.start.isoformat(), period.end.isoformat()) == (
        granularity,
        start,
        end,
    )
    assert period_label(f"{start}T00:00:00.000", granularity) == text


@pytest.mark.parametrize("text", ["26", "2026-13", "2026-Q5", "2026-02-30", "last year"])
def test_bad_periods(text: str) -> None:
    with pytest.raises(NavigationError):
        parse_period(text)


def test_cuts_round_trip_with_escapes_and_nulls() -> None:
    cuts = (
        Cut("country", "GB"),
        Cut("note", "a|b\\c"),
        Cut("customer_id", None),
        Cut("x", "~literal"),
    )
    assert parse_cuts(format_cuts(cuts)) == cuts


def test_drilling_down_time_then_rolling_up_with_breadcrumbs() -> None:
    view = parse_view(ORDERS, None, None, None)
    assert view.by == "ordered_at:year"
    month = view.drill("2026", ORDERS).drill("2026-Q4", ORDERS)  # type: ignore[union-attr]
    assert month is not None
    assert (
        month.url() == "/cube/fct_orders?by=ordered_at:month&cut=ordered_at:2026|ordered_at:2026-Q4"
    )
    crumbs = month.crumbs(ORDERS)
    assert [label for label, _ in crumbs] == ["All", "Ordered at: 2026", "Ordered at: 2026-Q4"]
    assert crumbs[1][1] == "/cube/fct_orders?by=ordered_at:quarter&cut=ordered_at:2026"
    # The narrowest time cut applies.
    query = grouped_query(month, ORDERS)
    assert query["timeDimensions"] == [
        {
            "dimension": "fct_orders.ordered_at",
            "dateRange": ["2026-10-01", "2026-12-31"],
            "granularity": "month",
        }
    ]


def test_drilling_through_a_hierarchy_and_stopping_at_the_bottom() -> None:
    view = parse_view(ORDERS, "country", "ordered_at:2026", "revenue")
    below = view.drill("GB", ORDERS)
    assert below is not None
    assert below.by == "customer_id"
    assert below.drill("1", ORDERS) is None
    query = grouped_query(below, ORDERS)
    assert query["measures"] == ["fct_orders.revenue"]
    assert query["dimensions"] == ["fct_orders.customer_id", "dim_customer.full_name"]
    assert query["filters"] == [
        {"member": "fct_orders.country", "operator": "equals", "values": ["GB"]}
    ]
    assert query["timeDimensions"] == [
        {"dimension": "fct_orders.ordered_at", "dateRange": ["2026-01-01", "2026-12-31"]}
    ]


def test_a_null_cut_filters_for_no_value() -> None:
    view = View("fct_orders", "customer_id", (Cut("country", None),))
    assert grouped_query(view, ORDERS)["filters"] == [
        {"member": "fct_orders.country", "operator": "notSet"}
    ]


def test_rows_query_is_ungrouped_newest_first() -> None:
    query = rows_query(View("fct_orders", cuts=(Cut("customer_id", "1"),)), ORDERS)
    assert query["ungrouped"] is True
    assert query["order"] == [["fct_orders.ordered_at", "desc"]]


@pytest.mark.parametrize(
    ("by", "cut", "m"),
    [
        ("nope", None, None),
        ("ordered_at:week", None, None),
        ("country:month", None, None),
        (None, "nope:1", None),
        (None, "ordered_at:2026-13", None),
        (None, None, "profit"),
    ],
)
def test_bad_views_are_refused(by: str | None, cut: str | None, m: str | None) -> None:
    with pytest.raises(NavigationError):
        parse_view(ORDERS, by, cut, m)


# --- the app over a fake Cube -------------------------------------------------------------


class FakeCube:
    def __init__(self) -> None:
        self.queries: list[tuple[str, dict[str, Any]]] = []

    def handle(self, request: httpx.Request) -> httpx.Response:
        token = request.headers["Authorization"]
        role = json.loads(_b64(token.split(".")[1]))["role"]
        if request.url.path.endswith("/meta"):
            return httpx.Response(200, json=META if role == "analyst" else {"cubes": []})
        query = json.loads(request.content)["query"]
        self.queries.append((role, query))
        if "fct_orders.email" in query.get("dimensions", []):
            return httpx.Response(
                400, json={"error": "Error: Access Denied: Cannot select from columns [email]"}
            )
        if query.get("ungrouped") and query["dimensions"][0].startswith("dim_customer"):
            return httpx.Response(
                200,
                json={
                    "data": [
                        {
                            "dim_customer.customer_id": "1",
                            "dim_customer.country": "GB",
                            "dim_customer.full_name": "Ada Lovelace",
                        }
                    ]
                },
            )
        if "timeDimensions" in query and query["timeDimensions"][0].get("granularity") == "year":
            return httpx.Response(
                200,
                json={
                    "data": [
                        {
                            "fct_orders.ordered_at.year": "2026-01-01T00:00:00.000",
                            "fct_orders.revenue": "1250.5",
                            "fct_orders.orders": "3",
                        }
                    ]
                },
            )
        if query.get("dimensions", [""])[0] == "fct_orders.customer_id":
            return httpx.Response(
                200,
                json={
                    "data": [
                        {
                            "fct_orders.customer_id": "1",
                            "dim_customer.full_name": "Ada Lovelace",
                            "fct_orders.revenue": "1000",
                            "fct_orders.orders": "2",
                        }
                    ]
                },
            )
        if query.get("dimensions") == ["fct_orders.country"]:
            return httpx.Response(
                200,
                json={
                    "data": [
                        {
                            "fct_orders.country": "GB",
                            "fct_orders.revenue": "1000",
                            "fct_orders.orders": "2",
                        },
                        {
                            "fct_orders.country": None,
                            "fct_orders.revenue": "250.5",
                            "fct_orders.orders": "1",
                        },
                    ]
                },
            )
        return httpx.Response(
            200, json={"data": [{"fct_orders.revenue": "99", "fct_orders.orders": "1"}]}
        )


def _b64(text: str) -> bytes:
    import base64

    return base64.urlsafe_b64decode(text + "=" * (-len(text) % 4))


@pytest.fixture
def fake() -> FakeCube:
    return FakeCube()


@pytest.fixture
def browser(fake: FakeCube) -> TestClient:
    http = httpx.AsyncClient(transport=httpx.MockTransport(fake.handle))
    app = create_app(CubeClient(http, "http://cube:4000", "secret"), ["analyst", "support"])
    client = TestClient(app, follow_redirects=False)
    client.cookies.set(ROLE_COOKIE, "analyst")
    return client


def test_without_a_role_you_are_sent_to_choose_one(fake: FakeCube) -> None:
    http = httpx.AsyncClient(transport=httpx.MockTransport(fake.handle))
    client = TestClient(
        create_app(CubeClient(http, "http://c", "s"), ["analyst"]), follow_redirects=False
    )
    assert client.get("/").headers["location"] == "/role"
    response = client.post("/role", data={"role": "analyst"})
    assert ROLE_COOKIE in response.headers["set-cookie"]
    assert client.post("/role", data={"role": "admin"}).headers.get("set-cookie") is None


def test_home_lists_the_roles_cubes(browser: TestClient) -> None:
    page = browser.get("/").text
    assert 'href="/cube/fct_orders"' in page
    assert "Customers" in page


def test_cube_page_values_are_drill_links(browser: TestClient, fake: FakeCube) -> None:
    page = browser.get("/cube/fct_orders").text
    assert 'href="/cube/fct_orders?by=ordered_at:quarter&amp;cut=ordered_at:2026"' in page
    assert "1,250.50" in page
    assert fake.queries[-1][0] == "analyst"


def test_cube_page_by_country_links_null_and_rows(browser: TestClient) -> None:
    page = browser.get("/cube/fct_orders?by=country").text
    assert 'href="/cube/fct_orders?by=customer_id&amp;cut=country:GB"' in page
    assert 'href="/cube/fct_orders?by=customer_id&amp;cut=country:~"' in page
    assert 'href="/cube/fct_orders/rows?cut=country:GB"' in page


def test_bottom_level_links_to_the_entity_page(browser: TestClient) -> None:
    page = browser.get("/cube/fct_orders?by=customer_id&cut=country:GB").text
    # customer_id is the bottom of the hierarchy: no drill link, but the customer's page.
    assert 'href="/entity/dim_customer/1"' in page
    assert '<strong>Ada Lovelace</strong> <span class="subtext">1</span>' in page
    assert 'href="/cube/fct_orders?by=' not in page.split("<tbody>")[1].split("</tbody>")[0]


def test_entity_page_shows_attributes_and_related_facts(browser: TestClient) -> None:
    page = browser.get("/entity/dim_customer/1").text
    assert "GB" in page
    assert 'href="/cube/fct_orders?by=ordered_at:year&amp;cut=customer_id:1"' in page


def test_bad_urls_and_unknown_cubes_show_a_problem_page(browser: TestClient) -> None:
    assert browser.get("/cube/fct_orders?by=ordered_at:week").status_code == 400
    assert browser.get("/cube/payroll").status_code == 404


def test_a_role_with_no_cubes_sees_none(browser: TestClient) -> None:
    browser.cookies.set(ROLE_COOKIE, "support")
    assert "may see no cubes" in browser.get("/").text


def test_cube_errors_are_shown_not_raised(fake: FakeCube) -> None:
    async def run() -> None:
        http = httpx.AsyncClient(transport=httpx.MockTransport(fake.handle))
        client = CubeClient(http, "http://cube", "s")
        with pytest.raises(CubeError, match="Access Denied"):
            await client.load("analyst", {"dimensions": ["fct_orders.email"]})

    import asyncio

    asyncio.run(run())


def test_tokens_name_the_role_and_expire() -> None:
    claims = json.loads(_b64(sign_token("secret", "analyst", 60).split(".")[1]))
    assert claims["role"] == "analyst"
    assert claims["exp"] > 0


def test_measure_format_comes_from_cubes_format_alias() -> None:
    from datalake.explore.navigation import format_measure

    revenue = ORDERS.measures["revenue"]
    assert revenue.format == "number_2"
    assert format_measure("277330", revenue) == "277,330.00"
    assert format_measure("20015", ORDERS.measures["orders"]) == "20,015"


def test_a_fact_offers_the_attributes_of_the_cubes_it_joins() -> None:
    assert {"dim_customer.country", "dim_customer.tier", "dim_customer.full_name"} <= set(
        ORDERS.dimensions
    )
    # The joined key is the fact's own column; the joined dates are not its time.
    assert "dim_customer.customer_id" not in ORDERS.dimensions
    assert "dim_customer.joined_at" not in ORDERS.dimensions
    assert ORDERS.joined == {"dim_customer": "Customers"}
    assert set(ORDERS.own_dimensions()) == {"order_id", "customer_id", "country", "ordered_at"}


def test_joined_attributes_group_cut_and_drill() -> None:
    view = parse_view(ORDERS, "dim_customer.tier", "dim_customer.country:GB", None)
    query = grouped_query(view, ORDERS)
    assert query["dimensions"] == ["dim_customer.tier"]
    assert query["filters"] == [
        {"member": "dim_customer.country", "operator": "equals", "values": ["GB"]}
    ]
    below = view.drill("Gold", ORDERS)
    assert below is not None
    assert below.url() == (
        "/cube/fct_orders?by=customer_id&cut=dim_customer.country:GB|dim_customer.tier:Gold"
    )
    assert row_value({"dim_customer.tier": "Gold"}, view, ORDERS) == "Gold"
    assert rows_query(view, ORDERS)["dimensions"] == [
        "fct_orders.order_id",
        "fct_orders.customer_id",
        "fct_orders.country",
        "fct_orders.ordered_at",
    ]


def test_a_level_the_role_may_not_see_drops_out_of_the_hierarchy() -> None:
    assert ("dim_customer.tier", "customer_id") in ORDERS.hierarchies
    assert all("dim_customer.secret" not in levels for levels in ORDERS.hierarchies)


def test_a_cube_the_role_may_not_see_adds_nothing() -> None:
    only_orders = {"cubes": [c for c in META["cubes"] if c["name"] == "fct_orders"]}
    orders = cubes_from_meta(only_orders)["fct_orders"]
    assert all(d.cube == "" for d in orders.dimensions.values())
    assert orders.hierarchies == (("country", "customer_id"),)


def test_rates_are_shown_as_percentages() -> None:
    from datalake.explore.navigation import Member, format_measure

    assert format_measure("0.7254", Member("rate", "Rate", "number", format="percent")) == "72.5%"


def test_group_by_choices_are_grouped_by_cube(browser: TestClient) -> None:
    page = browser.get("/cube/fct_orders?by=country").text
    assert '<optgroup label="Customers">' in page
    assert 'value="/cube/fct_orders?by=dim_customer.tier"' in page


def test_the_view_lists_each_filter_with_a_link_that_removes_it(browser: TestClient) -> None:
    page = browser.get("/cube/fct_orders?by=customer_id&cut=country:GB").text
    assert 'aria-label="Drill-down"' not in page  # no side panel
    bar = page[
        page.index('aria-label="This view"') : page.index(
            "</dl>", page.index('aria-label="This view"')
        )
    ]
    assert "Country: GB" in bar
    assert 'href="/cube/fct_orders?by=customer_id"' in bar
    assert '<li class="on">Customer' in bar  # the current level of the drill path


def test_entity_heading_uses_the_label_when_visible(fake: FakeCube) -> None:
    http = httpx.AsyncClient(transport=httpx.MockTransport(fake.handle))
    client = TestClient(create_app(CubeClient(http, "http://c", "s"), ["analyst"]))
    client.cookies.set(ROLE_COOKIE, "analyst")
    page = client.get("/entity/dim_customer/1").text
    assert "<h1>Ada Lovelace</h1>" in page
    assert "Customers · 1" in page


def test_a_key_is_shown_with_its_name_when_the_role_may_see_it() -> None:
    from datalake.explore.navigation import row_name

    assert ORDERS.names == {"customer_id": "dim_customer.full_name"}
    view = View("fct_orders", "customer_id")
    assert grouped_query(view, ORDERS)["dimensions"] == [
        "fct_orders.customer_id",
        "dim_customer.full_name",
    ]
    assert row_name({"dim_customer.full_name": "Ada"}, view, ORDERS) == "Ada"
    hidden = {"cubes": [dict(c) for c in META["cubes"]]}
    customer = hidden["cubes"][1]
    customer["dimensions"] = [d for d in customer["dimensions"] if "full_name" not in d["name"]]
    assert cubes_from_meta(hidden)["fct_orders"].names == {}
