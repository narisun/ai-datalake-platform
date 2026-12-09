"""KPI monitoring pages: the heatmap, its exceptions and each KPI's trend and breakdowns.

Pages:
    /kpi?dim=                    pillar x segment heatmap for one shared dimension, with
                                 the ranked exceptions of the latest periods
    /kpi/cell?pillar=&dim=&seg=  every KPI of one heatmap cell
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
                    url="/kpi/cell?"
                    + urlencode({"pillar": pillar, "dim": dimension, "seg": segment}),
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
        f'<text x="{x(index):.1f}" y="{height - 8}" text-anchor="middle">'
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


def history_query(component: str, dimension: str, segment: str) -> dict[str, Any]:
    return {
        "dimensions": [f"{RESULTS}.{c}" for c in _RESULT_COLUMNS],
        "filters": [
            _equals("component_id", component),
            _equals("dimension", dimension),
            _equals("segment", segment),
        ],
        "order": {f"{RESULTS}.period_start": "asc"},
        "ungrouped": True,
        "limit": 10000,
    }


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
) -> None:
    async def load(role: str, query: dict[str, Any], cube: str) -> list[Row]:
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
    async def monitor(request: Request, dim: str = "Geography") -> Response:
        dimension = dim if dim in DIMENSIONS or dim == "All" else "Geography"

        async def work(role: str) -> Response:
            rows, overall = await asyncio.gather(
                load(role, latest_query(dimension), RESULTS),
                load(role, latest_query("All"), RESULTS) if dimension != "All" else _none(),
            )
            segments, grid = heatmap(rows, dimension)
            summary = overall or rows
            return page(
                request,
                "kpi_monitor.html",
                role,
                dimension=dimension,
                dimensions=("All", *DIMENSIONS),
                segments=segments,
                grid=grid,
                exceptions=ranked_exceptions(rows)[:50],
                overall=_counts(summary),
                fmt=format_value,
                period=period_label,
                css=status_class,
                link=component_url,
            )

        return await guarded(request, work)

    @app.get("/kpi/cell", response_class=HTMLResponse)
    async def cell(request: Request, pillar: str, dim: str, seg: str) -> Response:
        async def work(role: str) -> Response:
            rows = await load(
                role,
                latest_query(dim, _equals("pillar", pillar), _equals("segment", seg)),
                RESULTS,
            )
            rows.sort(key=lambda r: (-_RANK.get(str(r["status"]), 0), _kpi_order(r)))
            return page(
                request,
                "kpi_cell.html",
                role,
                pillar=pillar,
                dimension=dim,
                segment=seg,
                rows=rows,
                fmt=format_value,
                period=period_label,
                css=status_class,
                link=component_url,
            )

        return await guarded(request, work)

    @app.get("/kpi/catalog", response_class=HTMLResponse)
    async def catalog(request: Request) -> Response:
        async def work(role: str) -> Response:
            rows = sorted(await load(role, catalog_query(), CATALOG), key=_kpi_order)
            by_pillar = [(p, [r for r in rows if r["pillar"] == p]) for p in PILLARS]
            live = {r["kpi_id"] for r in rows if r["source_status"] == "Live"}
            return page(
                request,
                "kpi_catalog.html",
                role,
                by_pillar=by_pillar,
                kpis=len({r["kpi_id"] for r in rows}),
                live=len(live),
                fmt=format_value,
                css=status_class,
                link=component_url,
            )

        return await guarded(request, work)

    @app.get("/kpi/c/{component}", response_class=HTMLResponse)
    async def component(
        request: Request, component: str, dim: str = "All", seg: str = "All"
    ) -> Response:
        async def work(role: str) -> Response:
            about, history, latest = await asyncio.gather(
                load(role, catalog_query(_equals("component_id", component, CATALOG)), CATALOG),
                load(role, history_query(component, dim, seg), RESULTS),
                load(
                    role,
                    {
                        "dimensions": [f"{RESULTS}.{c}" for c in _RESULT_COLUMNS],
                        "filters": [_equals("is_latest", "1"), _equals("component_id", component)],
                        "ungrouped": True,
                        "limit": 10000,
                    },
                    RESULTS,
                ),
            )
            if not about:
                return problem(request, role, f"there is no KPI {component!r}", 404)
            info = about[0]
            history.sort(key=lambda r: str(r.get("period_start")))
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
            return page(
                request,
                "kpi_component.html",
                role,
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
            )

        return await guarded(request, work)


async def _none() -> list[Row]:
    return []


def _counts(rows: Sequence[Row]) -> dict[str, int]:
    counts = {"Alert": 0, "Watch": 0, "On track": 0, "Other": 0}
    for row in rows:
        status = str(row["status"])
        counts[status if status in counts else "Other"] += 1
    return counts
