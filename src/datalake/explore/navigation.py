"""Views of a cube, their URLs, and the Cube queries behind them. No I/O here.

A view is a cube, the dimension shown as rows (`by`), the cuts (values fixed so far,
in the order the user chose them) and the measures. All of it is in the URL:

    /cube/fct_orders?by=ordered_at:month&cut=ordered_at:2026|country:GB&m=revenue

- `by` is a dimension, with a granularity for a time dimension. A dimension of a cube
  this one joins to is named `<cube>.<dimension>`, such as `dim_member.state`: a fact
  can be grouped and cut by its dimensions' attributes.
- `cut` is a `|`-separated list of `dimension:value`. A time value is a period:
  `2026`, `2026-Q4`, `2026-11` or `2026-11-05`. `~` means "no value" (null).
  A literal `|`, `\\` or leading `~` in a value is escaped with `\\`.
- `m` lists measures; empty means all.

Drilling down adds the clicked value as a cut and moves `by` one level down: year,
quarter, month, day for time; the next level of a hierarchy otherwise. Every cut stays
in the URL, so breadcrumbs can roll up one step at a time. Several cuts on the same
time dimension narrow each other; the last, most specific one applies.
"""

# Cube's JSON is untyped.
# pyright: reportUnknownMemberType=false, reportUnknownArgumentType=false
# pyright: reportUnknownVariableType=false

from __future__ import annotations

import calendar
import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field, replace
from datetime import date
from typing import Any
from urllib.parse import urlencode

TIME_LEVELS = ("year", "quarter", "month", "day")
NULL = "~"
_PERIOD = re.compile(r"(\d{4})(?:-Q([1-4])|-(\d{2})(?:-(\d{2}))?)?")


class NavigationError(ValueError):
    """A URL that does not describe a valid view."""


# --- the cube's shape, from Cube's /meta ---------------------------------------------


@dataclass(frozen=True, slots=True)
class Member:
    name: str  # short name, without the cube prefix
    title: str
    type: str
    links_to: str = ""  # the cube whose entity page this value identifies
    format: str = ""
    cube: str = ""  # for a joined cube's dimension, that cube; "" for the cube's own


@dataclass(frozen=True, slots=True)
class CubeInfo:
    name: str
    title: str
    description: str
    dimensions: Mapping[str, Member]
    measures: Mapping[str, Member]
    hierarchies: tuple[tuple[str, ...], ...]
    time_dimension: str
    primary_key: str
    label: str = ""  # the dimension that names one row, such as a member's name
    joined: Mapping[str, str] = field(default_factory=dict[str, str])  # cube -> its title
    # A key dimension -> the dimension that names its values (customer_id -> its name),
    # when the role may see the name.
    names: Mapping[str, str] = field(default_factory=dict[str, str])

    def member(self, key: str) -> str:
        """Cube's full name for a dimension or measure key."""
        return key if "." in key else f"{self.name}.{key}"

    def own_dimensions(self) -> dict[str, Member]:
        return {key: d for key, d in self.dimensions.items() if not d.cube}

    def next_level(self, by: str) -> str:
        """The level below `by`, or "" at the bottom."""
        dimension, _, granularity = by.partition(":")
        if dimension == self.time_dimension:
            index = TIME_LEVELS.index(granularity or "year")
            return f"{dimension}:{TIME_LEVELS[index + 1]}" if index + 1 < len(TIME_LEVELS) else ""
        for levels in self.hierarchies:
            if dimension in levels and levels.index(dimension) + 1 < len(levels):
                return levels[levels.index(dimension) + 1]
        return ""

    def default_by(self) -> str:
        if self.time_dimension:
            return f"{self.time_dimension}:year"
        if self.hierarchies:
            return self.hierarchies[0][0]
        return ""


def _format_alias(raw: object) -> str:
    """Cube reports a named format as {"alias": "number_2", ...}; older versions as text."""
    if isinstance(raw, dict):
        return str(raw.get("alias") or "")
    return str(raw or "")


def cubes_from_meta(meta: Mapping[str, Any]) -> dict[str, CubeInfo]:
    """The cubes a role may see. A fact also gets the dimensions of each cube its keys
    join to (`dim_member.state`), when the role may see that cube."""
    own: dict[str, tuple[Mapping[str, Any], dict[str, Member], dict[str, Member]]] = {}
    for raw in meta.get("cubes") or []:
        name = str(raw["name"])
        info = raw.get("meta") or {}
        links: Mapping[str, str] = info.get("links") or {}

        def short(member: str, cube: str = name) -> str:
            return member.removeprefix(f"{cube}.")

        dimensions = {
            short(d["name"]): Member(
                name=short(d["name"]),
                title=str(d.get("shortTitle") or d.get("title") or short(d["name"])),
                type=str(d.get("type") or "string"),
                links_to=str(links.get(short(d["name"])) or ""),
            )
            for d in raw.get("dimensions") or []
        }
        measures = {
            short(m["name"]): Member(
                name=short(m["name"]),
                title=str(m.get("shortTitle") or m.get("title") or short(m["name"])),
                type="number",
                format=_format_alias(m.get("format")),
            )
            for m in raw.get("measures") or []
        }
        own[name] = (raw, dimensions, measures)

    cubes: dict[str, CubeInfo] = {}
    for name, (raw, dimensions, measures) in own.items():
        info = raw.get("meta") or {}
        primary_key = str(info.get("primary_key") or "")
        every = dict(dimensions)
        joined: dict[str, str] = {}
        names: dict[str, str] = {}
        own_label = str(info.get("label") or "")
        if own_label in dimensions and primary_key in dimensions:
            names[primary_key] = own_label
        for column, target in (info.get("links") or {}).items():
            if target == name or target not in own or column not in dimensions:
                continue
            target_info = own[target][0].get("meta") or {}
            for key, dimension in own[target][1].items():
                # Its key is the fact's own column; its dates are not this cube's time.
                if key == target_info.get("primary_key") or dimension.type == "time":
                    continue
                every[f"{target}.{key}"] = replace(dimension, name=f"{target}.{key}", cube=target)
            joined[target] = str(own[target][0].get("title") or target)
            if f"{target}.{target_info.get('label')}" in every:
                names[column] = f"{target}.{target_info.get('label')}"
        hierarchies = tuple(
            levels
            for h in info.get("hierarchies") or []
            if len(levels := tuple(str(lv) for lv in h.get("levels") or [] if str(lv) in every)) > 1
        )
        time_dimension = str(info.get("time_dimension") or "")
        label = str(info.get("label") or "")
        cubes[name] = CubeInfo(
            name=name,
            title=str(raw.get("title") or name),
            description=str(raw.get("description") or ""),
            dimensions=every,
            measures=measures,
            hierarchies=hierarchies,
            time_dimension=time_dimension if time_dimension in dimensions else "",
            primary_key=primary_key,
            label=label if label in dimensions else "",
            joined=joined,
            names=names,
        )
    return cubes


# --- time periods -------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class Period:
    granularity: str
    start: date
    end: date
    label: str


def parse_period(text: str) -> Period:
    match = _PERIOD.fullmatch(text)
    if match is None:
        raise NavigationError(f"{text!r} is not a period such as 2026, 2026-Q4, 2026-11")
    year = int(match.group(1))
    quarter, month, day = match.group(2), match.group(3), match.group(4)
    try:
        if quarter:
            first = (int(quarter) - 1) * 3 + 1
            last = first + 2
            return Period(
                "quarter",
                date(year, first, 1),
                date(year, last, calendar.monthrange(year, last)[1]),
                text,
            )
        if day:
            point = date(year, int(month), int(day))
            return Period("day", point, point, text)
        if month:
            m = int(month)
            return Period(
                "month", date(year, m, 1), date(year, m, calendar.monthrange(year, m)[1]), text
            )
    except ValueError as exc:
        raise NavigationError(f"{text!r} is not a real date") from exc
    return Period("year", date(year, 1, 1), date(year, 12, 31), text)


def period_label(value: str, granularity: str) -> str:
    """Cube returns the start of the period as a timestamp; turn it into a cut value."""
    point = date.fromisoformat(value[:10])
    if granularity == "year":
        return f"{point.year}"
    if granularity == "quarter":
        return f"{point.year}-Q{(point.month - 1) // 3 + 1}"
    if granularity == "month":
        return f"{point.year}-{point.month:02d}"
    return point.isoformat()


# --- views and their URLs ------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class Cut:
    dimension: str
    value: str | None  # None is "no value"


def _escape(value: str | None) -> str:
    if value is None:
        return NULL
    escaped = value.replace("\\", "\\\\").replace("|", "\\|")
    return "\\" + escaped if escaped.startswith(NULL) else escaped


def parse_cuts(text: str) -> tuple[Cut, ...]:
    parts: list[str] = []
    current: list[str] = []
    escaped = False
    for char in text:
        if escaped:
            current.append(char)
            escaped = False
        elif char == "\\":
            current.append(char)
            escaped = True
        elif char == "|":
            parts.append("".join(current))
            current = []
        else:
            current.append(char)
    if current or parts:
        parts.append("".join(current))

    cuts: list[Cut] = []
    for part in parts:
        dimension, colon, raw = part.partition(":")
        if not colon or not dimension:
            raise NavigationError(f"cut {part!r} should be dimension:value")
        value = None if raw == NULL else re.sub(r"\\(.)", r"\1", raw)
        cuts.append(Cut(dimension, value))
    return tuple(cuts)


def format_cuts(cuts: Sequence[Cut]) -> str:
    return "|".join(f"{cut.dimension}:{_escape(cut.value)}" for cut in cuts)


@dataclass(frozen=True, slots=True)
class View:
    cube: str
    by: str = ""
    cuts: tuple[Cut, ...] = ()
    measures: tuple[str, ...] = field(default=())

    def url(self) -> str:
        params: dict[str, str] = {}
        if self.by:
            params["by"] = self.by
        if self.cuts:
            params["cut"] = format_cuts(self.cuts)
        if self.measures:
            params["m"] = ",".join(self.measures)
        query = urlencode(params, safe=":|,~")
        return f"/cube/{self.cube}" + (f"?{query}" if query else "")

    def rows_url(self) -> str:
        params = {"cut": format_cuts(self.cuts)} if self.cuts else {}
        query = urlencode(params, safe=":|,~")
        return f"/cube/{self.cube}/rows" + (f"?{query}" if query else "")

    def drill(self, value: str | None, cube: CubeInfo) -> View | None:
        """The view one level down from a value of `by`, or None at the bottom."""
        dimension = self.by.partition(":")[0]
        below = cube.next_level(self.by)
        if not below:
            return None
        return replace(self, by=below, cuts=(*self.cuts, Cut(dimension, value)))

    def crumbs(self, cube: CubeInfo) -> list[tuple[str, str]]:
        """(label, url) from the top of the cube down to this view."""
        trail = [("All", replace(self, cuts=(), by=self._by_at(0, cube)).url())]
        for index, cut in enumerate(self.cuts):
            member = cube.dimensions.get(cut.dimension)
            title = member.title if member else cut.dimension
            shown = cut.value if cut.value is not None else "(none)"
            narrowed = replace(self, cuts=self.cuts[: index + 1], by=self._by_at(index + 1, cube))
            trail.append((f"{title}: {shown}", narrowed.url()))
        return trail

    def _by_at(self, index: int, cube: CubeInfo) -> str:
        """What `by` was when the view had only the first `index` cuts."""
        if index < len(self.cuts):
            cut = self.cuts[index]
            if cut.dimension == cube.time_dimension and cut.value is not None:
                level = parse_period(cut.value).granularity
                return f"{cut.dimension}:{level}"
            return cut.dimension
        return self.by


def parse_view(cube: CubeInfo, by: str | None, cut: str | None, m: str | None) -> View:
    cuts = parse_cuts(cut or "")
    for item in cuts:
        if item.dimension not in cube.dimensions:
            raise NavigationError(f"{cube.name} has no dimension {item.dimension!r}")
        if item.dimension == cube.time_dimension and item.value is not None:
            parse_period(item.value)
    measures = tuple(name for name in (m or "").split(",") if name)
    unknown = [name for name in measures if name not in cube.measures]
    if unknown:
        raise NavigationError(f"{cube.name} has no measure {unknown[0]!r}")
    chosen = by if by is not None else cube.default_by()
    if chosen:
        dimension, _, granularity = chosen.partition(":")
        if dimension not in cube.dimensions:
            raise NavigationError(f"{cube.name} has no dimension {dimension!r}")
        if dimension == cube.time_dimension and granularity not in TIME_LEVELS:
            raise NavigationError(f"time granularity must be one of {', '.join(TIME_LEVELS)}")
        if dimension != cube.time_dimension and granularity:
            raise NavigationError(f"{dimension} is not a time dimension")
    return View(cube.name, chosen, cuts, measures)


# --- Cube queries ---------------------------------------------------------------------


def _filters(view: View, cube: CubeInfo) -> tuple[list[dict[str, Any]], Period | None]:
    filters: list[dict[str, Any]] = []
    period: Period | None = None
    for cut in view.cuts:
        member = cube.member(cut.dimension)
        if cut.dimension == cube.time_dimension:
            if cut.value is None:
                filters.append({"member": member, "operator": "notSet"})
            else:
                period = parse_period(cut.value)  # the last one is the narrowest
        elif cut.value is None:
            filters.append({"member": member, "operator": "notSet"})
        else:
            filters.append({"member": member, "operator": "equals", "values": [cut.value]})
    return filters, period


def grouped_query(view: View, cube: CubeInfo, limit: int = 500) -> dict[str, Any]:
    measures = [f"{cube.name}.{m}" for m in (view.measures or tuple(cube.measures))]
    filters, period = _filters(view, cube)
    query: dict[str, Any] = {"measures": measures, "filters": filters, "limit": limit}
    dimension, _, granularity = view.by.partition(":")
    time: dict[str, Any] | None = None
    if cube.time_dimension and (period or dimension == cube.time_dimension):
        time = {"dimension": f"{cube.name}.{cube.time_dimension}"}
        if period:
            time["dateRange"] = [period.start.isoformat(), period.end.isoformat()]
        if dimension == cube.time_dimension:
            time["granularity"] = granularity
        query["timeDimensions"] = [time]
    if dimension == cube.time_dimension:
        query["order"] = [[f"{cube.name}.{dimension}", "asc"]]
    elif dimension:
        query["dimensions"] = [cube.member(dimension)]
        if dimension in cube.names:
            query["dimensions"].append(cube.member(cube.names[dimension]))
        query["order"] = [[measures[0], "desc"]]
    return query


def rows_query(view: View, cube: CubeInfo, limit: int = 200) -> dict[str, Any]:
    filters, period = _filters(view, cube)
    query: dict[str, Any] = {
        "dimensions": [cube.member(d) for d in cube.own_dimensions()],
        "filters": filters,
        "ungrouped": True,
        "limit": limit,
    }
    if cube.time_dimension:
        member = f"{cube.name}.{cube.time_dimension}"
        if period:
            query["timeDimensions"] = [
                {
                    "dimension": member,
                    "dateRange": [period.start.isoformat(), period.end.isoformat()],
                }
            ]
        query["order"] = [[member, "desc"]]
    return query


def row_value(row: Mapping[str, Any], view: View, cube: CubeInfo) -> str | None:
    """The value of `by` in one result row, as a cut value."""
    dimension, _, granularity = view.by.partition(":")
    if dimension == cube.time_dimension:
        raw = row.get(f"{cube.name}.{dimension}.{granularity}")
        return None if raw is None else period_label(str(raw), granularity)
    raw = row.get(cube.member(dimension))
    return None if raw is None else str(raw)


def row_name(row: Mapping[str, Any], view: View, cube: CubeInfo) -> str:
    """The name of the value of `by` in one row, such as a member's name; "" if none."""
    dimension = view.by.partition(":")[0]
    if dimension not in cube.names:
        return ""
    raw = row.get(cube.member(cube.names[dimension]))
    return "" if raw is None else str(raw)


def format_measure(value: object, member: Member) -> str:
    if value is None:
        return ""
    try:
        number = float(str(value))
    except ValueError:
        return str(value)
    if member.format == "percent":  # the average of a 0/1 flag
        return f"{number * 100:.1f}%"
    match = re.search(r"_(\d)$", member.format)
    if match:
        return f"{number:,.{int(match.group(1))}f}"
    return f"{number:,.0f}" if number.is_integer() else f"{number:,.2f}"
