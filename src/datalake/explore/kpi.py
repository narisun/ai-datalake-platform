"""KPI monitoring pages: the core scorecard and a drill-down from it to the records.

Every level is its own page, so the browser's back button steps back up the drill-down
and each page has a breadcrumb trail to the levels above it:

    /kpi                          the scorecard: 24 core KPIs in four pillars, and what
                                  needs attention
    /kpi/p/{pillar}?dim=          one pillar: its core KPIs with every measure, a core KPI
                                  x segment heatmap for one shared dimension, and the
                                  management and diagnostic measures beneath it
    /kpi/k/{number}?dim=&seg=     one core KPI: its measures, trend, a breakdown by any
                                  dimension and the measures that explain it
    /kpi/c/{component}?dim=&seg=  one measure: definition, trend against its baseline band,
                                  the latest value in every segment, and the records
    /kpi/catalog                  all 91 KPIs with their tier, live or waiting for a source

The numbers come from the `kpi_results` and `kpi_catalog` cubes, queried as the viewer's
role, so a role that may not see them sees a problem page rather than the numbers. Which
KPIs are core, and how they group, is set in datalake.explore.scorecard.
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
from datalake.explore.scorecard import (
    BY_KEY,
    CORE,
    GROUPS,
    PILLAR_BLURBS,
    PILLARS,
    CoreKpi,
    core_of,
    tier,
)

RESULTS = "kpi_results"
CATALOG = "kpi_catalog"
HEADLINES = tuple(k.headline for k in CORE if k.headline)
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
DEFAULT_DIM = "Geography"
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
Crumbs = list[tuple[str, str]]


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


# --- Links ----------------------------------------------------------------------------


def _query(**params: str) -> str:
    kept = {k: v for k, v in params.items() if v}
    return f"?{urlencode(kept)}" if kept else ""


def pillar_url(pillar: str, dimension: str = DEFAULT_DIM) -> str:
    return f"/kpi/p/{pillar}" + _query(dim="" if dimension == DEFAULT_DIM else dimension)


def core_url(key: str, dimension: str = "All", segment: str = "All") -> str:
    if dimension == "All" or not segment or segment == "All":
        return f"/kpi/k/{key}" + _query(dim="" if dimension == "All" else dimension)
    return f"/kpi/k/{key}" + _query(dim=dimension, seg=segment)


def component_url(component: str, dimension: str = "All", segment: str = "All") -> str:
    if dimension == "All" or not segment or segment == "All":
        return f"/kpi/c/{component}" + _query(dim="" if dimension == "All" else dimension)
    return f"/kpi/c/{component}" + _query(dim=dimension, seg=segment)


def scope_label(dimension: str, segment: str) -> str:
    return (
        "All members" if dimension == "All" or segment in ("", "All") else f"{dimension}: {segment}"
    )


def core_crumbs(kpi: CoreKpi, dimension: str = "All", segment: str = "All") -> Crumbs:
    """Scorecard, pillar, core KPI, then the segment if one is selected."""
    crumbs = [
        ("Scorecard", "/kpi"),
        (kpi.pillar, pillar_url(kpi.pillar, dimension if dimension != "All" else DEFAULT_DIM)),
        (f"{kpi.number} · {kpi.name}", core_url(kpi.key)),
    ]
    if dimension != "All" and segment not in ("", "All"):
        crumbs.append((scope_label(dimension, segment), core_url(kpi.key, dimension, segment)))
    return crumbs


def component_crumbs(info: Row, dimension: str, segment: str) -> Crumbs:
    component = str(info["component_id"])
    owner = core_of(component)
    if owner is not None:
        crumbs = core_crumbs(owner)
    else:
        crumbs = [("Scorecard", "/kpi"), ("KPI catalog", "/kpi/catalog")]
    crumbs.append((f"{info['kpi_id']} · {info['component_name']}", component_url(component)))
    if dimension != "All" and segment not in ("", "All"):
        crumbs.append(
            (scope_label(dimension, segment), component_url(component, dimension, segment))
        )
    return crumbs


# --- Statuses -------------------------------------------------------------------------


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


# --- The core scorecard ---------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class Measure:
    """One measure of a core KPI: what the register says about it and its latest result
    in the scope being shown (None if it has none there)."""

    component_id: str
    info: Row | None
    result: Row | None

    @property
    def name(self) -> str:
        if self.info is None:
            return self.component_id
        return str(self.info.get("component_name") or self.info.get("kpi_name") or "")

    @property
    def live(self) -> bool:
        return self.info is not None and self.info.get("source_status") == "Live"

    @property
    def status(self) -> str:
        if self.result is not None:
            return str(self.result.get("status") or "No data")
        return "No data" if self.live else "Not connected"


@dataclass(frozen=True, slots=True)
class CoreView:
    kpi: CoreKpi
    measures: tuple[Measure, ...]
    spark: str = ""

    @property
    def headline(self) -> Measure | None:
        return self.measures[0] if self.measures else None

    @property
    def status(self) -> str:
        found = worst(m.status for m in self.measures)
        if found != "No data":
            return found
        return "No data" if any(m.live for m in self.measures) else "Not measured"

    @property
    def css(self) -> str:
        return status_class(self.status)

    @property
    def exceptions(self) -> int:
        return sum(m.status in ("Alert", "Watch") for m in self.measures)

    @property
    def assessed(self) -> int:
        return sum(m.status in ASSESSED for m in self.measures)

    @property
    def url(self) -> str:
        return core_url(self.kpi.key)

    @property
    def missing(self) -> list[str]:
        """The source systems its unconnected measures are waiting for."""
        return sorted(
            {
                str(m.info.get("missing_source"))
                for m in self.measures
                if m.info is not None and not m.live and m.info.get("missing_source")
            }
        )


def core_view(
    kpi: CoreKpi,
    results: Sequence[Row],
    catalog: Mapping[str, Row],
    sparks: Mapping[str, Sequence[Row]] | None = None,
) -> CoreView:
    """One core KPI from the latest results of one scope (one segment, or overall)."""
    latest = {str(r["component_id"]): r for r in results}
    measures = tuple(Measure(c, catalog.get(c), latest.get(c)) for c in kpi.measures)
    spark = spark_svg((sparks or {}).get(kpi.headline, ())) if kpi.headline else ""
    return CoreView(kpi, measures, spark)


def core_views(
    results: Sequence[Row],
    catalog: Mapping[str, Row],
    sparks: Mapping[str, Sequence[Row]] | None = None,
    pillar: str = "",
) -> list[CoreView]:
    return [
        core_view(k, results, catalog, sparks) for k in CORE if not pillar or k.pillar == pillar
    ]


def grouped(views: Sequence[CoreView], pillar: str) -> list[tuple[str, list[CoreView]]]:
    return [
        (g, [v for v in views if v.kpi.pillar == pillar and v.kpi.group == g])
        for g in GROUPS[pillar]
    ]


@dataclass(frozen=True, slots=True)
class PillarSummary:
    pillar: str
    blurb: str
    groups: list[tuple[str, list[CoreView]]]
    status: str
    url: str

    @property
    def css(self) -> str:
        return status_class(self.status)

    @property
    def views(self) -> list[CoreView]:
        return [v for _, vs in self.groups for v in vs]

    @property
    def exceptions(self) -> int:
        return sum(v.status in ("Alert", "Watch") for v in self.views)


def pillar_summaries(
    views: Sequence[CoreView], dimension: str = DEFAULT_DIM
) -> list[PillarSummary]:
    return [
        PillarSummary(
            pillar=p,
            blurb=PILLAR_BLURBS[p],
            groups=grouped(views, p),
            status=worst(v.status for v in views if v.kpi.pillar == p),
            url=pillar_url(p, dimension),
        )
        for p in PILLARS
    ]


def status_counts(views: Sequence[CoreView]) -> dict[str, int]:
    counts = {"Alert": 0, "Watch": 0, "On track": 0, "Not measured": 0, "No data": 0}
    for view in views:
        counts[view.status if view.status in counts else "No data"] += 1
    return counts


@dataclass(frozen=True, slots=True)
class HeatCell:
    status: str
    value: str
    exceptions: int
    url: str

    @property
    def css(self) -> str:
        return status_class(self.status)


def core_heatmap(
    kpis: Sequence[CoreKpi], rows: Sequence[Row], catalog: Mapping[str, Row], dimension: str
) -> tuple[list[str], list[tuple[CoreKpi, list[HeatCell | None]]]]:
    """(segments, one line per core KPI) for the latest results of one dimension. A cell
    takes the most severe status of the KPI's measures in that segment and shows the
    headline's value; None where no measure reports the segment."""
    mine = {c for k in kpis for c in k.measures}
    rows = [r for r in rows if r["component_id"] in mine]
    segments = segments_of(rows)
    lines: list[tuple[CoreKpi, list[HeatCell | None]]] = []
    for kpi in kpis:
        line: list[HeatCell | None] = []
        for segment in segments:
            here = [
                r for r in rows if r["segment"] == segment and r["component_id"] in kpi.measures
            ]
            if not here:
                line.append(None)
                continue
            view = core_view(kpi, here, catalog)
            head = view.headline.result if view.headline else None
            line.append(
                HeatCell(
                    status=worst(m.status for m in view.measures),
                    value=format_value(head["value"], str(head["unit"])) if head else "",
                    exceptions=view.exceptions,
                    url=core_url(kpi.key, dimension, segment),
                )
            )
        if any(line):
            lines.append((kpi, line))
    return segments, lines


@dataclass(frozen=True, slots=True)
class Breakdown:
    """A core KPI by the segments of one dimension: one line per segment with each
    measure's latest value there."""

    dimension: str
    measures: tuple[Measure, ...]
    lines: list[tuple[str, str, list[Row | None]]]  # segment, its worst status, cells


def breakdown(view: CoreView, rows: Sequence[Row], dimension: str) -> Breakdown:
    shown = tuple(m for m in view.measures if m.live)
    mine = [r for r in rows if r["component_id"] in {m.component_id for m in shown}]
    lines: list[tuple[str, str, list[Row | None]]] = []
    for segment in segments_of(mine):
        cells: list[Row | None] = [
            next(
                (
                    r
                    for r in mine
                    if r["segment"] == segment and r["component_id"] == m.component_id
                ),
                None,
            )
            for m in shown
        ]
        lines.append((segment, worst(str(c["status"]) for c in cells if c), cells))
    return Breakdown(dimension, shown, lines)


def histories(rows: Iterable[Row]) -> dict[str, list[Row]]:
    """Overall history by component, oldest period first."""
    found: dict[str, list[Row]] = {}
    for row in rows:
        if row.get("segment") == "All":
            found.setdefault(str(row["component_id"]), []).append(row)
    return {c: sorted(rs, key=lambda r: str(r.get("period_start"))) for c, rs in found.items()}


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


def histories_query(components: Sequence[str], dimension: str) -> dict[str, Any]:
    """Every period of several KPIs in one dimension, in one query: the scorecard's
    sparklines."""
    return {
        "dimensions": [f"{RESULTS}.{c}" for c in _RESULT_COLUMNS],
        "filters": [
            {"member": f"{RESULTS}.component_id", "operator": "equals", "values": list(components)},
            _equals("dimension", dimension),
        ],
        "order": {f"{RESULTS}.period_start": "asc"},
        "ungrouped": True,
        "limit": 50000,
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


def _dimension(dim: str, default: str = DEFAULT_DIM) -> str:
    return dim if dim in DIMENSIONS else default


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

    def render(request: Request, template: str, role: str, **values: Any) -> HTMLResponse:
        return page(
            request,
            template,
            role,
            fmt=format_value,
            period=period_label,
            css=status_class,
            link=component_url,
            core_link=core_url,
            pillar_link=pillar_url,
            scope=scope_label,
            core_of=core_of,
            tier=tier,
            grains=_GRAINS,
            directions=_DIRECTIONS,
            baselines=_BASELINES,
            tolerances=_TOLERANCES,
            **values,
        )

    async def catalog_of(role: str) -> dict[str, Row]:
        return {str(r["component_id"]): r for r in await load(role, catalog_query(), CATALOG)}

    @app.get("/kpi", response_class=HTMLResponse)
    async def scorecard(
        request: Request, dim: str = "", pillar: str = "", seg: str = "", c: str = ""
    ) -> Response:
        # Links to the old single-page monitor go to the page that now shows the same.
        if c:
            return RedirectResponse(component_url(c, _dimension(dim, "All"), seg), status_code=303)
        if pillar in PILLARS:
            return RedirectResponse(pillar_url(pillar, _dimension(dim)), status_code=303)

        async def work(role: str) -> Response:
            overall, catalog, history = await asyncio.gather(
                load(role, latest_query("All"), RESULTS),
                catalog_of(role),
                load(role, histories_query(HEADLINES, "All"), RESULTS),
            )
            views = core_views(overall, catalog, histories(history))
            core_ids = {c for k in CORE for c in k.measures}
            exceptions = ranked_exceptions(overall)
            # The pillar pages and the core KPIs that need attention are the likely next clicks.
            warmer.warm(
                role,
                [latest_query(DEFAULT_DIM)]
                + [history_query(v.kpi.headline, "All") for v in views if v.exceptions],
            )
            return render(
                request,
                "kpi_scorecard.html",
                role,
                nav="scorecard",
                crumbs=[("Scorecard", "/kpi")],
                pillars=pillar_summaries(views),
                counts=status_counts(views),
                core_total=len(CORE),
                kpi_total=len({r["kpi_id"] for r in catalog.values()}),
                attention=[r for r in exceptions if r["component_id"] in core_ids][:12],
                beneath=[r for r in exceptions if r["component_id"] not in core_ids][:8],
                beneath_total=sum(r["component_id"] not in core_ids for r in exceptions),
            )

        return await guarded(request, work)

    @app.get("/kpi/cell")
    async def cell(pillar: str = "", dim: str = DEFAULT_DIM, seg: str = "") -> Response:
        target = pillar_url(pillar, _dimension(dim)) if pillar in PILLARS else "/kpi"
        return RedirectResponse(target, status_code=303)

    @app.get("/kpi/p/{pillar}", response_class=HTMLResponse)
    async def pillar_page(request: Request, pillar: str, dim: str = DEFAULT_DIM) -> Response:
        if pillar not in PILLARS:
            return RedirectResponse("/kpi", status_code=303)
        dimension = _dimension(dim)
        kpis = [k for k in CORE if k.pillar == pillar]

        async def work(role: str) -> Response:
            overall, by_dim, catalog, history = await asyncio.gather(
                load(role, latest_query("All"), RESULTS),
                load(role, latest_query(dimension), RESULTS),
                catalog_of(role),
                load(
                    role, histories_query([k.headline for k in kpis if k.headline], "All"), RESULTS
                ),
            )
            views = core_views(overall, catalog, histories(history), pillar)
            segments, lines = core_heatmap(kpis, by_dim, catalog, dimension)
            core_ids = {c for k in CORE for c in k.measures}
            beneath = sorted(
                (
                    r
                    for r in catalog.values()
                    if r["pillar"] == pillar and r["component_id"] not in core_ids
                ),
                key=_by_severity_catalog,
            )
            warmer.warm(
                role,
                [latest_query(d) for d in DIMENSIONS]
                + [history_query(k.headline, "All") for k in kpis if k.headline],
            )
            return render(
                request,
                "kpi_pillar.html",
                role,
                nav=pillar,
                crumbs=[("Scorecard", "/kpi"), (pillar, pillar_url(pillar, dimension))],
                pillar=pillar,
                summary=pillar_summaries(views, dimension)[PILLARS.index(pillar)],
                dimension=dimension,
                dimensions=DIMENSIONS,
                segments=segments,
                lines=lines,
                beneath=beneath,
                kpi_total=len({r["kpi_id"] for r in catalog.values()}),
            )

        return await guarded(request, work)

    @app.get("/kpi/k/{key}", response_class=HTMLResponse)
    async def core_page(request: Request, key: str, dim: str = "All", seg: str = "") -> Response:
        kpi = BY_KEY.get(key)
        dimension = _dimension(dim, "All")
        segment = seg if dimension != "All" and seg else "All"
        by = dimension if dimension != "All" else DEFAULT_DIM

        async def work(role: str) -> Response:
            if kpi is None:
                return problem(request, role, f"there is no core KPI {key!r}", 404)
            overall, by_dim, catalog, history = await asyncio.gather(
                load(role, latest_query("All"), RESULTS),
                load(role, latest_query(by), RESULTS),
                catalog_of(role),
                load(role, history_query(kpi.headline, by if segment != "All" else "All"), RESULTS)
                if kpi.headline
                else _none(),
            )
            scope_rows = (
                overall if segment == "All" else [r for r in by_dim if r["segment"] == segment]
            )
            view = core_view(kpi, scope_rows, catalog)
            trend = in_segment(history, segment)
            related = [
                Measure(
                    c, catalog.get(c), next((r for r in overall if r["component_id"] == c), None)
                )
                for c in kpi.related
            ]
            warmer.warm(
                role,
                [latest_query(d) for d in DIMENSIONS]
                + [history_query(c, "All") for c in (*kpi.measures, *kpi.related) if c in catalog]
                + [component_latest_query(c) for c in kpi.measures if c in catalog],
            )
            return render(
                request,
                "kpi_core.html",
                role,
                nav=kpi.pillar,
                crumbs=core_crumbs(kpi, by, segment),
                view=view,
                kpi=kpi,
                dimension=by,
                dimensions=DIMENSIONS,
                segment=segment,
                current=trend[-1] if trend else None,
                chart=trend_svg(trend[-53:]),
                table=breakdown(view, by_dim, by),
                related=related,
                explore=_explore(catalog.get(kpi.headline)),
                kpi_total=len({r["kpi_id"] for r in catalog.values()}),
            )

        return await guarded(request, work)

    @app.get("/kpi/catalog", response_class=HTMLResponse)
    async def catalog_page(
        request: Request, pillar: str = "", q: str = "", src: str = ""
    ) -> Response:
        pillar = pillar if pillar in PILLARS else ""
        source = src if src in ("live", "missing") else ""
        wanted_tier = request.query_params.get("tier", "")
        wanted_tier = wanted_tier if wanted_tier in ("Core", "Management", "Diagnostic") else ""
        needle = q.strip().lower()

        def wanted(row: Row) -> bool:
            if pillar and row["pillar"] != pillar:
                return False
            if source and (row["source_status"] == "Live") != (source == "live"):
                return False
            if wanted_tier and tier(str(row["kpi_id"])) != wanted_tier:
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
            tiers = {
                t: len({r["kpi_id"] for r in rows if tier(str(r["kpi_id"])) == t})
                for t in ("Core", "Management", "Diagnostic")
            }
            return render(
                request,
                "kpi_catalog.html",
                role,
                nav="catalog",
                crumbs=[("Scorecard", "/kpi"), ("KPI catalog", "/kpi/catalog")],
                by_pillar=[(p, [r for r in shown if r["pillar"] == p]) for p in PILLARS],
                shown=len({r["kpi_id"] for r in shown}),
                kpis=len({r["kpi_id"] for r in rows}),
                kpi_total=len({r["kpi_id"] for r in rows}),
                live=sum(n for _, _, n in coverage),
                coverage=coverage,
                tiers=tiers,
                pillar=pillar,
                pillars=PILLARS,
                q=q,
                src=source,
                tier_filter=wanted_tier,
            )

        return await guarded(request, work)

    @app.get("/kpi/c/{component}", response_class=HTMLResponse)
    async def component(
        request: Request, component: str, dim: str = "All", seg: str = "All"
    ) -> Response:
        dimension = _dimension(dim, "All")
        segment = seg if dimension != "All" and seg else "All"
        by = dimension if dimension != "All" else DEFAULT_DIM

        async def work(role: str) -> Response:
            about, history, latest = await asyncio.gather(
                load(role, catalog_query(_equals("component_id", component, CATALOG)), CATALOG),
                load(role, history_query(component, dimension), RESULTS),
                load(role, component_latest_query(component), RESULTS),
            )
            if not about:
                return problem(request, role, f"there is no KPI {component!r}", 404)
            info = about[0]
            owner = core_of(component)
            history = in_segment(history, segment)
            segments = sorted(
                (r for r in latest if r["dimension"] == by), key=lambda r: str(r["segment"])
            )
            available = [d for d in DIMENSIONS if any(r["dimension"] == d for r in latest)]
            warmer.warm(role, [history_query(component, d) for d in available])
            return render(
                request,
                "kpi_component.html",
                role,
                nav=owner.pillar if owner else str(info.get("pillar") or ""),
                crumbs=component_crumbs(info, by, segment),
                info=info,
                owner=owner,
                tier_name=tier(str(info["kpi_id"])),
                dimension=by,
                dimensions=available,
                segment=segment,
                segments=segments,
                current=history[-1] if history else None,
                recent=list(reversed(history[-13:])),
                chart=trend_svg(history[-53:]),
                explore=_explore(info),
            )

        return await guarded(request, work)

    return KeepWarm(client, warmer, roles)


def _explore(info: Row | None) -> str:
    drill = str((info or {}).get("drill") or "")
    return f"/cube/{drill}" if drill else ""


def _by_severity_catalog(row: Row) -> tuple[int, tuple[int, int, str]]:
    return (-_RANK.get(str(row.get("latest_status") or ""), 0), _kpi_order(row))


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
        + [histories_query(HEADLINES, "All")]
        + [history_query(str(r["component_id"]), "All") for r in ranked_exceptions(overall)[:12]]
    )


async def _none() -> list[Row]:
    return []
