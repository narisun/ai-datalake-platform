"""KPI monitoring pages: the heatmap, its exceptions and each KPI's trend and breakdowns.

Pages:
    /kpi?dim=&pillar=&seg=&c=&st= the monitor: pillar cards, a segment x pillar heatmap
                                 for one shared dimension and the ranked exceptions, with
                                 a drill-down panel for the selected cell or KPI
    /kpi/cell?pillar=&dim=&seg=  redirects to the monitor with that cell selected
    /kpi/catalog                 all 91 KPIs, live or waiting for a source
    /kpi/c/{component}?dim=&seg= one KPI: definition, trend against its baseline band,
                                 the latest value in every segment, and the records

The numbers come from the `kpi_results` and `kpi_catalog` cubes, queried as the viewer's
role, so a role that may not see them sees a problem page rather than the numbers.
"""

# Cube's JSON is untyped.
# pyright: reportUnknownMemberType=false, reportUnknownArgumentType=false
# pyright: reportUnknownVariableType=false

from __future__ import annotations

import asyncio
import json
import time
from collections.abc import Awaitable, Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass
from typing import Any
from urllib.parse import urlencode

from fastapi import FastAPI, Request
from fastapi.responses import HTMLResponse, RedirectResponse, Response

from datalake.explore.cube_client import CubeClient, CubeError

RESULTS = "kpi_results"
CATALOG = "kpi_catalog"
PILLARS = ("Grow", "Retain", "Serve", "Donations")
# The KPI each pillar card leads with.
HEADLINES = {
    "Grow": "G24.net_sales",
    "Retain": "R1.active_members",
    "Serve": "S1.service_level",
    "Donations": "D1.amount",
}
PILLAR_BLURBS = {
    "Grow": "New members, campaigns, products and sales",
    "Retain": "Renewals, collections and terminations",
    "Serve": "Emergency response, member service and fulfillment",
    "Donations": "Gifts, donors and recurring giving",
}
DIMENSIONS = (
    "Member type",
    "Plan and funding",
    "Lifecycle",
    "Channel",
    "Product",
    "Geography",
    "Partner and program",
    "Engagement and value",
)
ASSESSED = ("On track", "Watch", "Alert")
_RANK = {"Alert": 3, "Watch": 2, "On track": 1}
_RESULT_COLUMNS = (
    "result_id",
    "component_id",
    "kpi_id",
    "pillar",
    "kpi_name",
    "component_name",
    "unit",
    "grain",
    "period_start",
    "dimension",
    "segment",
    "value",
    "baseline",
    "lower_limit",
    "upper_limit",
    "sample_size",
    "status",
    "signal",
    "notification",
    "breach_in_tolerances",
)
_CATALOG_COLUMNS = (
    "component_id",
    "kpi_id",
    "pillar",
    "kpi_name",
    "component_name",
    "unit",
    "grain",
    "direction",
    "baseline_method",
    "tolerance",
    "tolerance_kind",
    "source_status",
    "missing_source",
    "owner",
    "definition",
    "drill",
    "latest_value",
    "latest_status",
)

Row = dict[str, Any]


# --- Formatting ---------------------------------------------------------------------


def _number(value: object) -> float | None:
    if value is None or value == "":
        return None
    try:
        return float(str(value))
    except ValueError:
        return None


def format_value(value: object, unit: str) -> str:
    """A KPI value in its unit: 0.912 percent is 91.2%, 1234.5 currency is $1,235."""
    number = _number(value)
    if number is None:
        return ""
    if unit == "percent":
        return f"{number * 100:.1f}%"
    if unit == "currency":
        return f"${number:,.2f}" if abs(number) < 100 else f"${number:,.0f}"
    if unit == "multiple":
        return f"{number:.2f}x"
    if unit in ("seconds", "minutes", "days", "months"):
        return f"{number:,.1f} {unit[:-1] if number == 1 else unit}"
    if unit in ("ratio", "score"):
        return f"{number:,.2f}"
    return f"{number:,.0f}" if number.is_integer() else f"{number:,.1f}"


def period_label(start: object, grain: str) -> str:
    text = str(start or "")[:10]
    if len(text) < 10:
        return text
    year, month = text[:4], int(text[5:7])
    if grain == "M":
        return f"{_MONTHS[month - 1]} {year}"
    if grain == "Q":
        return f"Q{(month - 1) // 3 + 1} {year}"
    return f"week of {text}"


_MONTHS = ("Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec")


def status_class(status: str) -> str:
    return {
        "Alert": "alert",
        "Watch": "watch",
        "On track": "ok",
    }.get(status, "none")


def component_url(component: str, dimension: str = "All", segment: str = "All") -> str:
    query = "" if dimension == "All" else "?" + urlencode({"dim": dimension, "seg": segment})
    return f"/kpi/c/{component}{query}"


def monitor_url(
    dim: str = "Geography", pillar: str = "", seg: str = "", c: str = "", st: str = ""
) -> str:
    """The monitor with a selection: the panel on the right shows the selected KPI (c),
    else the selected cell (pillar and seg), else the pillar's KPIs, else the top
    exceptions."""
    params = {"dim": dim, "pillar": pillar, "seg": seg, "c": c, "st": st}
    query = urlencode({k: v for k, v in params.items() if v and (k, v) != ("dim", "Geography")})
    return "/kpi" + (f"?{query}" if query else "")


# --- The heatmap --------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class Cell:
    pillar: str
    segment: str
    status: str
    exceptions: int
    assessed: int
    eligible: int
    url: str

    @property
    def css(self) -> str:
        return status_class(self.status)


def worst(statuses: Iterable[str]) -> str:
    """The most severe status: Alert, then Watch, then On track; No data if none assessed."""
    best = "No data"
    for status in statuses:
        if _RANK.get(status, 0) > _RANK.get(best, 0):
            best = status
    return best


def segments_of(rows: Sequence[Row]) -> list[str]:
    """Segments by name, with Unknown and Other last."""
    found = {str(row["segment"]) for row in rows}
    return sorted(found, key=lambda s: (s in ("Unknown", "Other"), s))


def heatmap(rows: Sequence[Row], dimension: str) -> tuple[list[str], list[list[Cell]]]:
    """(segments, one row of cells per pillar) for the latest results of one dimension.

    A cell takes its most severe status. Eligible counts the live components that report
    the segment; assessed counts those judged against a baseline."""
    segments = segments_of(rows)
    grid: list[list[Cell]] = []
    for pillar in PILLARS:
        line: list[Cell] = []
        for segment in segments:
            mine = [r for r in rows if r["pillar"] == pillar and r["segment"] == segment]
            statuses = [str(r["status"]) for r in mine]
            line.append(
                Cell(
                    pillar=pillar,
                    segment=segment,
                    status=worst(statuses),
                    exceptions=sum(s in ("Alert", "Watch") for s in statuses),
                    assessed=sum(s in ASSESSED for s in statuses),
                    eligible=len(mine),
                    url=monitor_url(dimension, pillar, segment),
                )
            )
        grid.append(line)
    return segments, grid


def ranked_exceptions(rows: Sequence[Row]) -> list[Row]:
    """Alerts before watches; within each, the furthest beyond tolerance first."""
    found = [r for r in rows if r["status"] in ("Alert", "Watch")]
    return sorted(
        found,
        key=lambda r: (
            -_RANK[r["status"]],
            r.get("notification") != "Critical",
            -(_number(r.get("breach_in_tolerances")) or 0.0),
            r["component_id"],
            r["segment"],
        ),
    )


# --- The trend chart ----------------------------------------------------------------


def trend_svg(history: Sequence[Row], width: int = 760, height: int = 240) -> str:
    """An inline SVG: the value over time, its baseline and the tolerance limits, with
    each period's point coloured by its status."""
    points = [r for r in history if _number(r.get("value")) is not None]
    if len(points) < 2:
        return ""
    values: list[float] = []
    for r in points:
        for key in ("value", "baseline", "lower_limit", "upper_limit"):
            number = _number(r.get(key))
            if number is not None:
                values.append(number)
    low, high = min(values), max(values)
    if high == low:
        high, low = high + 1, low - 1
    pad = (high - low) * 0.08
    low, high = low - pad, high + pad
    left, right, top, bottom = 64, 12, 12, 28
    span = len(points) - 1

    def x(index: int) -> float:
        return left + (width - left - right) * index / span

    def y(number: float) -> float:
        return top + (height - top - bottom) * (high - number) / (high - low)

    def line(key: str) -> str:
        parts: list[str] = []
        for index, row in enumerate(points):
            number = _number(row.get(key))
            if number is None:
                continue
            parts.append(f"{'M' if not parts else 'L'}{x(index):.1f},{y(number):.1f}")
        return " ".join(parts)

    unit = str(points[0].get("unit") or "")
    ticks = [low + (high - low) * step / 4 for step in range(5)]
    grid = "".join(
        f'<line x1="{left}" x2="{width - right}" y1="{y(t):.1f}" y2="{y(t):.1f}" class="grid"/>'
        f'<text x="{left - 6}" y="{y(t) + 4:.1f}" text-anchor="end">'
        f"{format_value(t, unit)}</text>"
        for t in ticks
    )
    labels = "".join(
        f'<text x="{x(index):.1f}" y="{height - 8}" '
        f'text-anchor="{"start" if index == 0 else "end" if index == span else "middle"}">'
        f"{str(row.get('period_start') or '')[:7]}</text>"
        for index, row in enumerate(points)
        if index in (0, span // 2, span)
    )
    dots = "".join(
        f'<circle cx="{x(index):.1f}" cy="{y(_number(row["value"]) or 0):.1f}" r="3.5" '
        f'class="pt {status_class(str(row.get("status") or ""))}">'
        f"<title>{period_label(row.get('period_start'), str(row.get('grain') or ''))}: "
        f"{format_value(row['value'], unit)} ({row.get('status')})</title></circle>"
        for index, row in enumerate(points)
    )
    return (
        f'<svg class="trend" viewBox="0 0 {width} {height}" role="img" '
        f'aria-label="Trend against baseline">{grid}'
        f'<path d="{line("lower_limit")}" class="limit"/>'
        f'<path d="{line("upper_limit")}" class="limit"/>'
        f'<path d="{line("baseline")}" class="baseline"/>'
        f'<path d="{line("value")}" class="value"/>{dots}{labels}</svg>'
    )


def spark_svg(history: Sequence[Row], width: int = 96, height: int = 30) -> str:
    """A small line of the value over time, for the pillar cards."""
    values = [n for n in (_number(r.get("value")) for r in history) if n is not None][-26:]
    if len(values) < 2:
        return ""
    low, high = min(values), max(values)
    if high == low:
        high, low = high + 1, low - 1
    step = width / (len(values) - 1)
    path = " ".join(
        f"{'M' if i == 0 else 'L'}{i * step:.1f},{2 + (height - 4) * (high - v) / (high - low):.1f}"
        for i, v in enumerate(values)
    )
    return (
        f'<svg class="spark" viewBox="0 0 {width} {height}" aria-hidden="true">'
        f'<path d="{path}"/></svg>'
    )


@dataclass(frozen=True, slots=True)
class PillarCard:
    pillar: str
    blurb: str
    status: str
    exceptions: int
    assessed: int
    eligible: int
    headline: Row | None
    spark: str
    url: str

    @property
    def css(self) -> str:
        return status_class(self.status)


def pillar_cards(
    overall: Sequence[Row], sparks: Mapping[str, Sequence[Row]], dimension: str
) -> list[PillarCard]:
    """One card per pillar from the latest overall results: its most severe status,
    exceptions, coverage and headline KPI."""
    cards: list[PillarCard] = []
    for pillar in PILLARS:
        mine = [r for r in overall if r["pillar"] == pillar]
        statuses = [str(r["status"]) for r in mine]
        headline = next((r for r in mine if r["component_id"] == HEADLINES[pillar]), None)
        cards.append(
            PillarCard(
                pillar=pillar,
                blurb=PILLAR_BLURBS[pillar],
                status=worst(statuses),
                exceptions=sum(s in ("Alert", "Watch") for s in statuses),
                assessed=sum(s in ASSESSED for s in statuses),
                eligible=len(mine),
                headline=headline,
                spark=spark_svg(sparks.get(pillar, ())),
                url=monitor_url(dimension, pillar),
            )
        )
    return cards


# --- Queries ------------------------------------------------------------------------


def _strip(rows: Sequence[Mapping[str, Any]], cube: str) -> list[Row]:
    prefix = f"{cube}."
    return [{key.removeprefix(prefix): value for key, value in row.items()} for row in rows]


def _equals(member: str, value: str, cube: str = RESULTS) -> dict[str, Any]:
    return {"member": f"{cube}.{member}", "operator": "equals", "values": [value]}


def latest_query(dimension: str, *more: dict[str, Any]) -> dict[str, Any]:
    return {
        "dimensions": [f"{RESULTS}.{c}" for c in _RESULT_COLUMNS],
        "filters": [_equals("is_latest", "1"), _equals("dimension", dimension), *more],
        "ungrouped": True,
        "limit": 10000,
    }


def history_query(component: str, dimension: str) -> dict[str, Any]:
    """Every period of one KPI in every segment of one dimension: one query serves the
    trend of each segment, so moving between segments needs no new query."""
    return {
        "dimensions": [f"{RESULTS}.{c}" for c in _RESULT_COLUMNS],
        "filters": [_equals("component_id", component), _equals("dimension", dimension)],
        "order": {f"{RESULTS}.period_start": "asc"},
        "ungrouped": True,
        "limit": 10000,
    }


def component_latest_query(component: str) -> dict[str, Any]:
    """The latest period of one KPI in every segment of every dimension."""
    return {
        "dimensions": [f"{RESULTS}.{c}" for c in _RESULT_COLUMNS],
        "filters": [_equals("is_latest", "1"), _equals("component_id", component)],
        "ungrouped": True,
        "limit": 10000,
    }


def in_segment(rows: Iterable[Row], segment: str) -> list[Row]:
    """The rows of one segment, oldest period first."""
    return sorted(
        (r for r in rows if r["segment"] == segment), key=lambda r: str(r.get("period_start"))
    )


def catalog_query(*filters: dict[str, Any]) -> dict[str, Any]:
    return {
        "dimensions": [f"{CATALOG}.{c}" for c in _CATALOG_COLUMNS],
        "filters": list(filters),
        "ungrouped": True,
        "limit": 1000,
    }


def _kpi_order(row: Row) -> tuple[int, int, str]:
    kpi = str(row.get("kpi_id") or "Z0")
    try:
        number = int(kpi[1:])
    except ValueError:
        number = 0
    return ("GRSD".find(kpi[0]), number, str(row.get("component_id")))


# --- Routes -------------------------------------------------------------------------

Page = Callable[..., HTMLResponse]


def register(
    app: FastAPI,
    client: CubeClient,
    role_of: Callable[[Request], str | None],
    page: Page,
    problem: Callable[[Request, str, str, int], HTMLResponse],
    roles: Sequence[str] = (),
) -> KeepWarm:
    """Adds the KPI pages to the app; returns the loop that keeps them warm, for the app
    to run while it serves."""
    warmer = Warmer(client)

    async def load(role: str, query: dict[str, Any], cube: str) -> list[Row]:
        warmer.seen(role, query)
        return _strip(await client.load(role, query), cube)

    async def guarded(request: Request, work: Callable[[str], Awaitable[Response]]) -> Response:
        role = role_of(request)
        if role is None:
            return RedirectResponse("/role", status_code=303)
        try:
            return await work(role)
        except CubeError as exc:
            return problem(request, role, str(exc), 502)

    @app.get("/kpi", response_class=HTMLResponse)
    async def monitor(
        request: Request,
        dim: str = "Geography",
        pillar: str = "",
        seg: str = "",
        c: str = "",
        st: str = "",
    ) -> Response:
        dimension = dim if dim in DIMENSIONS or dim == "All" else "Geography"
        pillar = pillar if pillar in PILLARS else ""
        status = st if st in ("Alert", "Watch") else ""
        # The selected KPI is shown for the selected segment, else overall.
        panel_dim, panel_seg = (dimension, seg) if seg and dimension != "All" else ("All", "All")

        async def work(role: str) -> Response:
            rows, overall, catalog, selected, *sparks = await asyncio.gather(
                load(role, latest_query(dimension), RESULTS),
                load(role, latest_query("All"), RESULTS) if dimension != "All" else _none(),
                load(role, catalog_query(), CATALOG),
                load(role, history_query(c, panel_dim), RESULTS) if c else _none(),
                *(load(role, history_query(HEADLINES[p], "All"), RESULTS) for p in PILLARS),
            )
            sparks = [in_segment(s, "All") for s in sparks]
            overall = overall or rows
            segments, grid = heatmap(rows, dimension)
            exceptions = [
                r
                for r in ranked_exceptions(rows)
                if (not pillar or r["pillar"] == pillar)
                and (not seg or r["segment"] == seg)
                and (not status or r["status"] == status)
            ]
            info = next((r for r in catalog if r["component_id"] == c), None) if c else None
            panel = _panel(
                c=c if info else "",
                info=info,
                history=in_segment(selected, panel_seg),
                rows=rows,
                overall=overall,
                dimension=dimension,
                pillar=pillar,
                seg=seg,
            )
            # Warm what the next click is likely to need: the other dimensions, and the
            # KPIs listed in the panel and at the top of the exceptions.
            next_dim = dimension if seg and panel.mode == "cell" else "All"
            warmer.warm(
                role,
                [latest_query(d) for d in ("All", *DIMENSIONS)]
                + [history_query(str(r["component_id"]), next_dim) for r in panel.rows]
                + [
                    history_query(str(r["component_id"]), dimension)
                    for r in exceptions[:15]
                    if dimension != "All"
                ]
                # The selected KPI's own page.
                + (
                    [
                        catalog_query(_equals("component_id", c, CATALOG)),
                        component_latest_query(c),
                    ]
                    if panel.mode == "component"
                    else []
                ),
            )
            return page(
                request,
                "kpi_monitor.html",
                role,
                nav="overview",
                dimension=dimension,
                dimensions=("All", *DIMENSIONS),
                pillar=pillar,
                pillars=PILLARS,
                seg=seg,
                st=status,
                c=c,
                cards=pillar_cards(overall, dict(zip(PILLARS, sparks, strict=True)), dimension),
                segments=segments,
                columns=list(zip(*grid, strict=True)) if grid and segments else [],
                exceptions=exceptions[:50],
                exception_total=len(exceptions),
                overall=_counts(overall),
                kpi_total=len({r["kpi_id"] for r in catalog}),
                kpi_live=len({r["kpi_id"] for r in catalog if r["source_status"] == "Live"}),
                panel=panel,
                fmt=format_value,
                period=period_label,
                css=status_class,
                link=component_url,
                url=monitor_url,
                grains=_GRAINS,
                directions=_DIRECTIONS,
                baselines=_BASELINES,
                tolerances=_TOLERANCES,
            )

        return await guarded(request, work)

    @app.get("/kpi/cell")
    async def cell(pillar: str, dim: str, seg: str) -> Response:
        return RedirectResponse(monitor_url(dim, pillar, seg), status_code=303)

    @app.get("/kpi/catalog", response_class=HTMLResponse)
    async def catalog(request: Request, pillar: str = "", q: str = "", src: str = "") -> Response:
        pillar = pillar if pillar in PILLARS else ""
        source = src if src in ("live", "missing") else ""
        needle = q.strip().lower()

        def wanted(row: Row) -> bool:
            if pillar and row["pillar"] != pillar:
                return False
            if source and (row["source_status"] == "Live") != (source == "live"):
                return False
            text = " ".join(
                str(row.get(k) or "")
                for k in ("kpi_id", "kpi_name", "component_name", "definition", "owner")
            )
            return not needle or needle in text.lower()

        async def work(role: str) -> Response:
            rows = sorted(await load(role, catalog_query(), CATALOG), key=_kpi_order)
            shown = [r for r in rows if wanted(r)]
            coverage = [
                (
                    p,
                    len({r["kpi_id"] for r in rows if r["pillar"] == p}),
                    len(
                        {
                            r["kpi_id"]
                            for r in rows
                            if r["pillar"] == p and r["source_status"] == "Live"
                        }
                    ),
                )
                for p in PILLARS
            ]
            missing = sorted({str(r["missing_source"]) for r in rows if r.get("missing_source")})
            return page(
                request,
                "kpi_catalog.html",
                role,
                nav="catalog",
                by_pillar=[(p, [r for r in shown if r["pillar"] == p]) for p in PILLARS],
                shown=len({r["kpi_id"] for r in shown}),
                kpis=len({r["kpi_id"] for r in rows}),
                kpi_total=len({r["kpi_id"] for r in rows}),
                live=sum(n for _, _, n in coverage),
                coverage=coverage,
                missing=missing,
                pillar=pillar,
                pillars=PILLARS,
                q=q,
                src=source,
                fmt=format_value,
                css=status_class,
                link=component_url,
                url=monitor_url,
                grains=_GRAINS,
            )

        return await guarded(request, work)

    @app.get("/kpi/c/{component}", response_class=HTMLResponse)
    async def component(
        request: Request, component: str, dim: str = "All", seg: str = "All"
    ) -> Response:
        async def work(role: str) -> Response:
            about, history, latest = await asyncio.gather(
                load(role, catalog_query(_equals("component_id", component, CATALOG)), CATALOG),
                load(role, history_query(component, dim), RESULTS),
                load(role, component_latest_query(component), RESULTS),
            )
            if not about:
                return problem(request, role, f"there is no KPI {component!r}", 404)
            info = about[0]
            history = in_segment(history, seg)
            breakdowns = [
                (
                    name,
                    sorted(
                        (r for r in latest if r["dimension"] == name),
                        key=lambda r: str(r["segment"]),
                    ),
                )
                for name in DIMENSIONS
            ]
            drill = str(info.get("drill") or "")
            warmer.warm(role, [history_query(component, name) for name, _ in breakdowns])
            return page(
                request,
                "kpi_component.html",
                role,
                nav=str(info.get("pillar") or ""),
                info=info,
                dimension=dim,
                segment=seg,
                current=history[-1] if history else None,
                recent=list(reversed(history[-13:])),
                chart=trend_svg(history[-53:]),
                breakdowns=[(n, rows) for n, rows in breakdowns if rows],
                explore=f"/cube/{drill}" if drill else "",
                fmt=format_value,
                period=period_label,
                css=status_class,
                link=component_url,
                url=monitor_url,
                grains=_GRAINS,
                directions=_DIRECTIONS,
                baselines=_BASELINES,
                tolerances=_TOLERANCES,
            )

        return await guarded(request, work)

    return KeepWarm(client, warmer, roles)


_GRAINS = {"W": "Weekly", "M": "Monthly", "Q": "Quarterly"}
_DIRECTIONS = {
    "higher": "Higher is better",
    "lower": "Lower is better",
    "range": "Within a range",
    "none": "Informational, not monitored",
}
_BASELINES = {
    "median13": "Median of the previous 13 periods",
    "prior_year": "Same period last year",
    "target": "Target",
    "none": "None",
}
_TOLERANCES = {"pp": "percentage points", "pct": "percent"}


@dataclass(frozen=True, slots=True)
class Panel:
    """What the drill-down panel on the right shows."""

    mode: str  # "component", "cell", "pillar" or "exceptions"
    title: str
    rows: list[Row]
    info: Row | None = None
    current: Row | None = None
    recent: tuple[Row, ...] = ()
    chart: str = ""
    segments: tuple[Row, ...] = ()
    explore: str = ""
    scope: str = "All members"


def _by_severity(row: Row) -> tuple[int, tuple[int, int, str]]:
    return (-_RANK.get(str(row["status"]), 0), _kpi_order(row))


def _panel(
    *,
    c: str,
    info: Row | None,
    history: Sequence[Row],
    rows: Sequence[Row],
    overall: Sequence[Row],
    dimension: str,
    pillar: str,
    seg: str,
) -> Panel:
    if c and info is not None:
        drill = str(info.get("drill") or "")
        scope = f"{dimension}: {seg}" if seg and dimension != "All" else "All members"
        return Panel(
            mode="component",
            title=f"{info['kpi_id']} {info['component_name']}",
            rows=[],
            info=info,
            current=history[-1] if history else None,
            recent=tuple(reversed(history[-6:])),
            chart=trend_svg(history[-27:], width=380, height=170),
            segments=tuple(
                sorted(
                    (r for r in rows if r["component_id"] == c),
                    key=lambda r: str(r["segment"]),
                )
            ),
            explore=f"/cube/{drill}" if drill else "",
            scope=scope,
        )
    if pillar and seg:
        mine = [r for r in rows if r["pillar"] == pillar and r["segment"] == seg]
        return Panel("cell", f"{pillar} · {seg}", sorted(mine, key=_by_severity))
    if pillar:
        mine = [r for r in overall if r["pillar"] == pillar]
        return Panel("pillar", pillar, sorted(mine, key=_by_severity))
    return Panel("exceptions", "Needs attention", ranked_exceptions(overall)[:12])


class Warmer:
    """Runs likely next queries in the background so Cube has their results cached when
    the viewer clicks. Each query runs as the viewer's role, so Trino's rules still
    decide what comes back; a query run in the last 50 minutes is not run again, and at
    most three run at once so they never crowd out the viewer's own."""

    TTL = 50 * 60.0

    def __init__(self, client: CubeClient) -> None:
        self._client = client
        self._recent: dict[tuple[str, str], float] = {}
        self._tasks: set[asyncio.Task[None]] = set()
        self._limits: dict[asyncio.AbstractEventLoop, asyncio.Semaphore] = {}

    @staticmethod
    def _key(role: str, query: Mapping[str, Any]) -> tuple[str, str]:
        return role, json.dumps(query, sort_keys=True)

    def forget(self, role: str) -> None:
        """Cube's cached results for the role are gone (a new dbt build), so anything
        warmed before must be warmed again."""
        self._recent = {k: t for k, t in self._recent.items() if k[0] != role}

    async def idle(self) -> None:
        """Waits until every warming query has finished."""
        while self._tasks:
            await asyncio.gather(*self._tasks)

    def seen(self, role: str, query: Mapping[str, Any]) -> None:
        self._recent[self._key(role, query)] = time.monotonic()

    def warm(self, role: str, queries: Iterable[dict[str, Any]]) -> None:
        now = time.monotonic()
        if len(self._recent) > 5000:
            self._recent = {k: t for k, t in self._recent.items() if now - t < self.TTL}
        for query in queries:
            key = self._key(role, query)
            if now - self._recent.get(key, -self.TTL) < self.TTL:
                continue
            self._recent[key] = now
            task = asyncio.create_task(self._run(role, query))
            self._tasks.add(task)
            task.add_done_callback(self._tasks.discard)

    async def _run(self, role: str, query: dict[str, Any]) -> None:
        limit = self._limits.setdefault(asyncio.get_running_loop(), asyncio.Semaphore(3))
        async with limit:
            try:
                await self._client.load(role, query)
            except CubeError:
                self._recent.pop(self._key(role, query), None)


class KeepWarm:
    """Keeps the landing page fast for every role that may see the KPIs.

    Once a minute it asks Cube, as each role, for the overall latest results. A slow
    answer means Cube had nothing cached: a new dbt build regenerated the model, or the
    cache expired. The role's landing queries are then warmed again: every dimension,
    the catalog, the pillar sparklines and the KPIs that need attention. The first round
    warms every role. A role Cube refuses is left alone for ten minutes."""

    INTERVAL = 60.0
    COLD = 1.0
    REFUSED = 600.0

    def __init__(self, client: CubeClient, warmer: Warmer, roles: Sequence[str]) -> None:
        self._client = client
        self._warmer = warmer
        self._roles = tuple(roles)
        self._warm: set[str] = set()
        self._refused: dict[str, float] = {}

    async def run(self) -> None:
        while True:
            await self.tick()
            await asyncio.sleep(self.INTERVAL)

    async def tick(self) -> list[str]:
        """Probes every role once; returns the roles it warmed."""
        warmed: list[str] = []
        for role in self._roles:
            if time.monotonic() < self._refused.get(role, 0.0):
                continue
            started = time.monotonic()
            try:
                overall = _strip(await self._client.load(role, latest_query("All")), RESULTS)
            except CubeError:
                self._refused[role] = time.monotonic() + self.REFUSED
                self._warm.discard(role)
                continue
            if role in self._warm and time.monotonic() - started < self.COLD:
                continue
            self._warm.add(role)
            self._warmer.forget(role)
            self._warmer.warm(role, landing_queries(overall))
            warmed.append(role)
        return warmed


def landing_queries(overall: Sequence[Row]) -> list[dict[str, Any]]:
    """What the monitor's first page and its first likely clicks ask Cube for."""
    return (
        [latest_query(d) for d in ("All", *DIMENSIONS)]
        + [catalog_query()]
        + [history_query(HEADLINES[p], "All") for p in PILLARS]
        + [history_query(str(r["component_id"]), "All") for r in ranked_exceptions(overall)[:12]]
    )


async def _none() -> list[Row]:
    return []


def _counts(rows: Sequence[Row]) -> dict[str, int]:
    counts = {"Alert": 0, "Watch": 0, "On track": 0, "Other": 0}
    for row in rows:
        status = str(row["status"])
        counts[status if status in counts else "Other"] += 1
    return counts
