"""The explorer web app: server-rendered HTML, every view a link.

Pages:
    /                         the cubes this role may see
    /cube/{cube}?by=&cut=&m=  measures grouped by one dimension; values drill down
    /cube/{cube}/rows?cut=    the rows behind a view (drill-through)
    /entity/{cube}/{key}      one member, such as a customer, and the facts about it
    /role                     choose a role (dev only, until Entra sign-in)
    /kpi...                   KPI monitoring (see datalake.explore.kpi)

Everything is queried through Cube as the viewer's role, so Trino's rules apply.
"""

# Cube's JSON is untyped.
# pyright: reportUnknownMemberType=false, reportUnknownArgumentType=false
# pyright: reportUnknownVariableType=false

from __future__ import annotations

import asyncio
from collections.abc import AsyncGenerator, Sequence
from contextlib import asynccontextmanager, suppress
from dataclasses import replace
from pathlib import Path
from typing import Any, cast

from fastapi import FastAPI, Form, Request
from fastapi.responses import HTMLResponse, RedirectResponse, Response
from fastapi.staticfiles import StaticFiles
from fastapi.templating import Jinja2Templates

from datalake.explore import kpi
from datalake.explore.cube_client import CubeClient, CubeError
from datalake.explore.navigation import (
    TIME_LEVELS,
    CubeInfo,
    Cut,
    NavigationError,
    View,
    cubes_from_meta,
    format_measure,
    grouped_query,
    parse_view,
    row_name,
    row_value,
    rows_query,
)

ROLE_COOKIE = "datalake_role"
_TEMPLATES = Jinja2Templates(directory=str(Path(__file__).parent / "templates"))
_STATIC = Path(__file__).parent / "static"
# The page shell links to the KPI monitor from every page.
cast(dict[str, Any], _TEMPLATES.env.globals)["monitor_url"] = kpi.monitor_url


def create_app(client: CubeClient, roles: Sequence[str], keep_warm: bool = True) -> FastAPI:
    """The app. With keep_warm, it keeps Cube's cache warm for the KPI pages while it
    serves (see kpi.KeepWarm)."""

    @asynccontextmanager
    async def lifespan(_: FastAPI) -> AsyncGenerator[None]:
        task = asyncio.create_task(warm.run()) if keep_warm else None
        try:
            yield
        finally:
            if task is not None:
                task.cancel()
                with suppress(asyncio.CancelledError):
                    await task

    app = FastAPI(
        title="Data explorer", docs_url=None, redoc_url=None, openapi_url=None, lifespan=lifespan
    )
    app.mount("/static", StaticFiles(directory=_STATIC), name="static")
    known_roles = tuple(sorted(roles))

    def role_of(request: Request) -> str | None:
        role = request.cookies.get(ROLE_COOKIE)
        return role if role in known_roles else None

    def page(
        request: Request, template: str, role: str, status: int = 200, **values: Any
    ) -> HTMLResponse:
        return _TEMPLATES.TemplateResponse(
            request, template, {"role": role, **values}, status_code=status
        )

    def problem(request: Request, role: str, message: str, status: int = 400) -> HTMLResponse:
        return page(request, "problem.html", role, status=status, message=message)

    warm = kpi.register(app, client, role_of, page, problem, known_roles)

    async def cubes_for(role: str) -> dict[str, CubeInfo]:
        return cubes_from_meta(await client.meta(role))

    @app.get("/role", response_class=HTMLResponse)
    async def choose_role(request: Request) -> Response:
        return page(request, "role.html", role_of(request) or "", roles=known_roles)

    @app.post("/role")
    async def set_role(role: str = Form(...)) -> Response:
        response = RedirectResponse("/", status_code=303)
        if role in known_roles:
            response.set_cookie(ROLE_COOKIE, role, httponly=True, samesite="lax")
        return response

    @app.get("/", response_class=HTMLResponse)
    async def home(request: Request) -> Response:
        role = role_of(request)
        if role is None:
            return RedirectResponse("/role", status_code=303)
        try:
            cubes = await cubes_for(role)
        except CubeError as exc:
            return problem(request, role, str(exc), 502)
        return page(
            request,
            "home.html",
            role,
            nav="data",
            cubes=sorted(cubes.values(), key=lambda c: c.title),
        )

    @app.get("/cube/{name}", response_class=HTMLResponse)
    async def cube_view(
        request: Request,
        name: str,
        by: str | None = None,
        cut: str | None = None,
        m: str | None = None,
    ) -> Response:
        role = role_of(request)
        if role is None:
            return RedirectResponse("/role", status_code=303)
        try:
            cubes = await cubes_for(role)
            if name not in cubes:
                return problem(request, role, f"there is no cube {name!r} you may see", 404)
            cube = cubes[name]
            view = parse_view(cube, by, cut, m)
            rows = await client.load(role, grouped_query(view, cube))
        except NavigationError as exc:
            return problem(request, role, str(exc))
        except CubeError as exc:
            return problem(request, role, str(exc), 502)
        measures = [cube.measures[n] for n in (view.measures or tuple(cube.measures))]
        by_dimension = view.by.partition(":")[0]
        member = cube.dimensions.get(by_dimension)
        first = measures[0] if measures else None
        values = [_number(row.get(f"{cube.name}.{first.name}")) if first else None for row in rows]
        largest = max((abs(v) for v in values if v is not None), default=0.0)
        table = []
        for row, amount in zip(rows, values, strict=True):
            value = row_value(row, view, cube) if view.by else None
            below = view.drill(value, cube) if view.by else None
            narrowed = (
                replace(view, cuts=(*view.cuts, Cut(by_dimension, value))) if view.by else view
            )
            table.append(
                {
                    "value": value,
                    "name": row_name(row, view, cube) if view.by else "",
                    "drill": below.url() if below else "",
                    "entity": _entity_url(member.links_to, value)
                    if member and member.links_to
                    else "",
                    "rows": narrowed.rows_url(),
                    "cells": [
                        format_measure(row.get(f"{cube.name}.{m.name}"), m) for m in measures
                    ],
                    "share": round(100 * abs(amount) / largest, 1)
                    if view.by and amount is not None and largest
                    else None,
                }
            )
        below = cube.next_level(view.by) if view.by else ""
        return page(
            request,
            "cube.html",
            role,
            nav="data",
            nav_cube=cube,
            cube=cube,
            view=view,
            filters=_filter_links(view, cube),
            path=_drill_path(view, cube),
            drillable=bool(below),
            next_title=_by_title(replace(view, by=below), cube) if below else "",
            by_title=_by_title(view, cube),
            measures=measures,
            table=table,
            crumbs=view.crumbs(cube),
            regroup=_regroup_links(view, cube),
            measure_links=_measure_links(view, cube),
        )

    @app.get("/cube/{name}/rows", response_class=HTMLResponse)
    async def cube_rows(request: Request, name: str, cut: str | None = None) -> Response:
        role = role_of(request)
        if role is None:
            return RedirectResponse("/role", status_code=303)
        try:
            cubes = await cubes_for(role)
            if name not in cubes:
                return problem(request, role, f"there is no cube {name!r} you may see", 404)
            cube = cubes[name]
            view = parse_view(cube, "", cut, None)
            rows = await client.load(role, rows_query(view, cube))
        except NavigationError as exc:
            return problem(request, role, str(exc))
        except CubeError as exc:
            return problem(request, role, str(exc), 502)
        columns = list(cube.own_dimensions().values())
        table = [
            [
                {
                    "text": "" if (raw := row.get(f"{cube.name}.{c.name}")) is None else str(raw),
                    "link": _entity_url(c.links_to, None if raw is None else str(raw))
                    if c.links_to
                    else "",
                }
                for c in columns
            ]
            for row in rows
        ]
        return page(
            request,
            "rows.html",
            role,
            nav="data",
            nav_cube=cube,
            cube=cube,
            view=view,
            columns=columns,
            table=table,
            crumbs=view.crumbs(cube),
            back=replace(view, by=cube.default_by()).url(),
        )

    @app.get("/entity/{name}/{key}", response_class=HTMLResponse)
    async def entity(request: Request, name: str, key: str) -> Response:
        role = role_of(request)
        if role is None:
            return RedirectResponse("/role", status_code=303)
        try:
            cubes = await cubes_for(role)
            if name not in cubes or not cubes[name].primary_key:
                return problem(request, role, f"there is no cube {name!r} you may see", 404)
            cube = cubes[name]
            links = [
                (other, dimension)
                for other in sorted(cubes.values(), key=lambda c: c.title)
                for dimension in other.own_dimensions().values()
                if dimension.links_to == name
                and not (other.name == name and dimension.name == cube.primary_key)
            ]
            # The entity and each related fact's totals are independent: ask at once.
            found, *all_totals = await asyncio.gather(
                client.load(
                    role,
                    {
                        "dimensions": [f"{name}.{d}" for d in cube.own_dimensions()],
                        "filters": [
                            {
                                "member": f"{name}.{cube.primary_key}",
                                "operator": "equals",
                                "values": [key],
                            }
                        ],
                        "ungrouped": True,
                        "limit": 1,
                    },
                ),
                *(
                    client.load(
                        role,
                        {
                            "measures": [f"{other.name}.{m}" for m in other.measures],
                            "filters": [
                                {
                                    "member": f"{other.name}.{dimension.name}",
                                    "operator": "equals",
                                    "values": [key],
                                }
                            ],
                        },
                    )
                    for other, dimension in links
                ),
            )
            related = []
            for (other, dimension), totals in zip(links, all_totals, strict=True):
                base = View(other.name, cuts=(Cut(dimension.name, key),))
                first = totals[0] if totals else {}
                related.append(
                    {
                        "cube": other,
                        "via": dimension,
                        "totals": [
                            (m.title, format_measure(first.get(f"{other.name}.{m.name}"), m))
                            for m in other.measures.values()
                        ],
                        "explore": replace(base, by=other.default_by()).url(),
                        "rows": base.rows_url(),
                    }
                )
        except CubeError as exc:
            return problem(request, role, str(exc), 502)
        if not found:
            return problem(request, role, f"no {cube.title.lower()} {key!r}", 404)
        attributes = [
            (
                d.title,
                ""
                if found[0].get(f"{name}.{d.name}") is None
                else str(found[0][f"{name}.{d.name}"]),
            )
            for d in cube.own_dimensions().values()
        ]
        named = found[0].get(f"{name}.{cube.label}") if cube.label else None
        return page(
            request,
            "entity.html",
            role,
            nav="data",
            nav_cube=cube,
            cube=cube,
            key=key,
            heading=str(named) if named else f"{cube.title} {key}",
            attributes=attributes,
            related=related,
        )

    return app


def _entity_url(cube: str, value: str | None) -> str:
    from urllib.parse import quote

    return "" if value is None else f"/entity/{cube}/{quote(value, safe='')}"


def _by_title(view: View, cube: CubeInfo) -> str:
    dimension, _, granularity = view.by.partition(":")
    if not dimension:
        return ""
    title = cube.dimensions[dimension].title
    return f"{title} ({granularity})" if granularity else title


def _number(value: object) -> float | None:
    try:
        return None if value is None or value == "" else float(str(value))
    except ValueError:
        return None


def _filter_links(view: View, cube: CubeInfo) -> list[tuple[str, str]]:
    """Each filter of the view as (label, the view without it)."""
    links: list[tuple[str, str]] = []
    for index, cut in enumerate(view.cuts):
        member = cube.dimensions.get(cut.dimension)
        title = member.title if member else cut.dimension
        shown = cut.value if cut.value is not None else "(none)"
        rest = view.cuts[:index] + view.cuts[index + 1 :]
        links.append((f"{title}: {shown}", replace(view, cuts=rest).url()))
    return links


def _drill_path(view: View, cube: CubeInfo) -> list[tuple[str, bool]]:
    """The levels of the drill path the view is on, as (title, is_current)."""
    dimension, _, granularity = view.by.partition(":")
    if not dimension:
        return []
    if dimension == cube.time_dimension:
        current = granularity or "year"
        return [(level.capitalize(), level == current) for level in TIME_LEVELS]
    for levels in cube.hierarchies:
        if dimension in levels:
            return [
                (
                    cube.dimensions[level].title if level in cube.dimensions else level,
                    level == dimension,
                )
                for level in levels
            ]
    return []


def _regroup_links(view: View, cube: CubeInfo) -> list[tuple[str, list[tuple[str, str, bool]]]]:
    """Other ways to group the same cut, by the cube they come from:
    [(group title, [(label, url, is_current)])]."""
    groups: dict[str, list[str]] = {}
    if cube.time_dimension:
        groups["When"] = [f"{cube.time_dimension}:{level}" for level in TIME_LEVELS]
    for key, d in cube.dimensions.items():
        if d.type in ("time", "number") or key == cube.primary_key:
            continue
        groups.setdefault(d.cube or cube.title, []).append(key)
    result: list[tuple[str, list[tuple[str, str, bool]]]] = []
    for group, options in groups.items():
        links: list[tuple[str, str, bool]] = []
        for option in options:
            dimension, _, granularity = option.partition(":")
            label = granularity or cube.dimensions[dimension].title
            links.append((label, replace(view, by=option).url(), option == view.by))
        result.append((cube.joined.get(group, group), links))
    return result


def _measure_links(view: View, cube: CubeInfo) -> list[tuple[str, str, bool]]:
    chosen = set(view.measures or cube.measures)
    links = []
    for name, member in cube.measures.items():
        toggled = tuple(m for m in cube.measures if (m in chosen) != (m == name))
        links.append(
            (member.title, replace(view, measures=toggled if toggled else ()).url(), name in chosen)
        )
    return links
