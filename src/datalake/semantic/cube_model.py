"""Builds Cube's data model from the dbt manifest and the access policy.

dbt stays the one home for definitions. A model becomes a cube when its YAML has a
`meta.cube` block:

    config:
      meta:
        cube:
          title: Orders
          primary_key: order_id
          measures:
            - {name: revenue, type: sum, sql: amount, format: currency_2}
            - {name: orders, type: count}
          joins:
            - {to: dim_customer, relationship: many_to_one, column: customer_id}
          hierarchies:
            - {name: geography, levels: [dim_customer.region, country, customer_id]}
          label: customer_name   # optional: the column that names one row
          refresh_every: 1 hour  # optional: how long Cube may reuse a result

Every column becomes a dimension. A hierarchy is a drill path; a level may name a
column of a joined cube as `<cube>.<column>`. Hierarchies and the label go in the
cube's `meta`, which is where the explorer reads them.

A cube whose data changes only when the pipeline builds it may set `refresh_every`. Cube
then reuses a result for that long, and its refresh key carries the dbt build's time, so
a new build replaces the cached results as soon as the model is regenerated.

Who may see each cube and member comes from access.yml, the same source as Trino's
rules, so Cube's metadata leaves out what Trino would refuse. Trino still enforces it:
Cube queries as the caller's role.
"""

# The manifest is untyped JSON.
# pyright: reportUnknownMemberType=false, reportUnknownArgumentType=false
# pyright: reportUnknownVariableType=false

from __future__ import annotations

import re
from collections.abc import Mapping, Sequence
from typing import Any

from datalake.core.catalog import Dataset
from datalake.core.errors import DatalakeError
from datalake.core.security import Classification
from datalake.policy.model import AccessRules
from datalake.transform.dbt_manifest import parse_manifest

MEASURE_TYPES = {"count", "count_distinct", "sum", "avg", "min", "max"}
RELATIONSHIPS = {"many_to_one", "one_to_many", "one_to_one"}
_NAME = re.compile(r"[a-z_][a-z0-9_]*")
_EVERY = re.compile(r"[1-9][0-9]* (second|minute|hour|day)s?")
_BUILT = re.compile(r"[0-9A-Za-z:.+-]*")


class CubeModelError(DatalakeError):
    """A model's `meta.cube` block is invalid."""


def dimension_type(data_type: str) -> str:
    kind = data_type.strip().lower()
    if kind.startswith(("timestamp", "date")):
        return "time"
    if kind.startswith(
        ("decimal", "numeric", "int", "bigint", "smallint", "tinyint", "double", "real", "float")
    ):
        return "number"
    if kind.startswith("boolean"):
        return "boolean"
    return "string"


def _meta(node: Mapping[str, Any]) -> Mapping[str, Any]:
    return (node.get("config") or {}).get("meta") or node.get("meta") or {}


def _name(value: object, where: str) -> str:
    text = str(value or "")
    if not _NAME.fullmatch(text):
        raise CubeModelError(f"{where}: {text!r} is not a valid name")
    return text


def build_cube_model(manifest: Mapping[str, Any], rules: AccessRules) -> dict[str, Any]:
    """The `cubes:` document for Cube, as a plain dict ready to dump as YAML."""
    datasets = {dataset.urn: dataset for dataset in parse_manifest(manifest).datasets}
    nodes = manifest.get("nodes") or {}
    built = str((manifest.get("metadata") or {}).get("generated_at") or "")
    if not _BUILT.fullmatch(built):
        raise CubeModelError(f"manifest generated_at {built!r} is not a timestamp")
    specs: dict[str, tuple[Mapping[str, Any], Mapping[str, Any], Dataset]] = {}
    for unique_id in sorted(nodes):
        node = nodes[unique_id]
        spec = _meta(node).get("cube")
        if node.get("resource_type") != "model" or not spec:
            continue
        dataset = datasets[unique_id]
        if dataset.schema in rules.hidden_schemas:
            continue
        specs[dataset.name] = (node, spec, dataset)

    cubes = [
        cube
        for name in sorted(specs)
        if (cube := _cube(name, *specs[name], specs=specs, rules=rules, built=built)) is not None
    ]
    return {"cubes": cubes}


def _cube(
    name: str,
    node: Mapping[str, Any],
    spec: Mapping[str, Any],
    dataset: Dataset,
    *,
    specs: Mapping[str, tuple[Mapping[str, Any], Mapping[str, Any], Dataset]],
    rules: AccessRules,
    built: str = "",
) -> dict[str, Any] | None:
    where = f"{name}: meta.cube"
    columns = {column.name: column for column in dataset.columns}
    primary_key = _name(spec.get("primary_key"), f"{where}.primary_key")
    if primary_key not in columns:
        raise CubeModelError(f"{where}.primary_key: no column {primary_key!r}")

    # Which cube a dimension's values identify: its own key, or a joined cube's key.
    links: dict[str, str] = {primary_key: name}
    joins: list[dict[str, Any]] = []
    for join in spec.get("joins") or []:
        target = _name(join.get("to"), f"{where}.joins.to")
        column = _name(join.get("column"), f"{where}.joins.column")
        relationship = str(join.get("relationship") or "many_to_one")
        if target not in specs:
            raise CubeModelError(f"{where}.joins: {target!r} is not a cube")
        if column not in columns:
            raise CubeModelError(f"{where}.joins: no column {column!r}")
        if relationship not in RELATIONSHIPS:
            raise CubeModelError(f"{where}.joins: unknown relationship {relationship!r}")
        target_key = specs[target][1].get("primary_key")
        joins.append(
            {
                "name": target,
                "relationship": relationship,
                "sql": f"{{CUBE}}.{column} = {{{target}}}.{target_key}",
            }
        )
        if relationship == "many_to_one":
            links[column] = target

    levels: dict[str, Classification] = {}
    dimensions: list[dict[str, Any]] = []
    time_dimension = ""
    for column in dataset.columns:
        kind = dimension_type(column.data_type)
        if kind == "time" and not time_dimension:
            time_dimension = column.name
        dimension: dict[str, Any] = {
            "name": column.name,
            "sql": column.name,
            "type": kind,
            "public": True,
            "meta": {"classification": column.classification.name.lower()},
        }
        if column.description:
            dimension["description"] = column.description
        if column.name == primary_key:
            dimension["primary_key"] = True
        if column.name in links:
            dimension["meta"]["links_to"] = links[column.name]
        dimensions.append(dimension)
        levels[column.name] = column.classification

    measures: list[dict[str, Any]] = []
    for measure in spec.get("measures") or []:
        measure_name = _name(measure.get("name"), f"{where}.measures.name")
        kind = str(measure.get("type") or "")
        if measure_name in columns or measure_name in levels:
            # Cube refuses the whole model, for every role, over one clash.
            raise CubeModelError(f"{where}.measures.{measure_name}: name is already used")
        if kind not in MEASURE_TYPES:
            raise CubeModelError(f"{where}.measures.{measure_name}: unknown type {kind!r}")
        entry: dict[str, Any] = {"name": measure_name, "type": kind}
        source = measure.get("sql")
        if source is not None:
            source = _name(source, f"{where}.measures.{measure_name}.sql")
            if source not in columns:
                raise CubeModelError(f"{where}.measures.{measure_name}: no column {source!r}")
            entry["sql"] = source
        elif kind != "count":
            raise CubeModelError(f"{where}.measures.{measure_name}: needs a column in sql")
        for key in ("title", "description", "format"):
            if measure.get(key):
                entry[key] = str(measure[key])
        # A measure is as sensitive as the column it reads; a count, as the table.
        levels[measure_name] = columns[source].classification if source else dataset.classification
        measures.append(entry)
    if not measures:
        raise CubeModelError(f"{where}: needs at least one measure")

    joined = {join["name"] for join in joins}
    hierarchies: list[dict[str, Any]] = []
    for hierarchy in spec.get("hierarchies") or []:
        hierarchy_name = _name(hierarchy.get("name"), f"{where}.hierarchies.name")
        members = [str(level) for level in hierarchy.get("levels") or []]
        bad = [level for level in members if not _is_level(level, columns, joined, specs)]
        if bad or len(members) < 2:
            raise CubeModelError(f"{where}.hierarchies.{hierarchy_name}: bad levels {members}")
        entry = {"name": hierarchy_name, "levels": members}
        if hierarchy.get("title"):
            entry["title"] = str(hierarchy["title"])
        hierarchies.append(entry)

    label = spec.get("label")
    if label is not None and _name(label, f"{where}.label") not in columns:
        raise CubeModelError(f"{where}.label: no column {label!r}")

    policies = _policies(dataset, levels, rules)
    if not policies:
        return None  # no role may see it, so it is not offered at all

    cube: dict[str, Any] = {
        "name": name,
        "sql_table": str(node.get("relation_name") or f"{dataset.schema}.{name}"),
        "title": str(spec.get("title") or name),
        "meta": {
            "primary_key": primary_key,
            "time_dimension": time_dimension,
            "links": links,
            "domain": dataset.domain,
            "classification": dataset.classification.name.lower(),
            "hierarchies": hierarchies,
            "label": str(label or ""),
        },
    }
    if dataset.description:
        cube["description"] = dataset.description
    every = spec.get("refresh_every")
    if every is not None:
        if not _EVERY.fullmatch(str(every)):
            raise CubeModelError(f"{where}.refresh_every: {every!r} is not like '1 hour'")
        cube["refresh_key"] = {"every": str(every), "sql": f"SELECT '{built}'"}
    if joins:
        cube["joins"] = joins
    cube["dimensions"] = dimensions
    cube["measures"] = measures
    cube["access_policy"] = policies
    return cube


def _is_level(
    level: str,
    columns: Mapping[str, Any],
    joined: set[str],
    specs: Mapping[str, tuple[Mapping[str, Any], Mapping[str, Any], Dataset]],
) -> bool:
    """A column of this cube, or `<cube>.<column>` of a cube this one joins to."""
    target, dot, column = level.partition(".")
    if not dot:
        return bool(_NAME.fullmatch(level)) and level in columns
    if target not in joined or not _NAME.fullmatch(column):
        return False
    return any(c.name == column for c in specs[target][2].columns)


def _policies(
    dataset: Dataset, levels: Mapping[str, Classification], rules: AccessRules
) -> list[dict[str, Any]]:
    """One policy per role that may see the table, listing the members it may see.

    Cube denies every group without a policy, so a role not listed sees nothing.
    """
    policies: list[dict[str, Any]] = []
    for role_name in sorted(rules.roles):
        role = rules.roles[role_name]
        if dataset.domain not in role.domains or dataset.classification > role.max_classification:
            continue
        allowed: Sequence[str] = sorted(
            member for member, level in levels.items() if level <= role.max_classification
        )
        policies.append({"group": role_name, "member_level": {"includes": list(allowed)}})
    return policies
