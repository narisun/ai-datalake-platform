"""Runs real dbt-core against the reference project. No warehouse is needed to parse."""

from __future__ import annotations

import asyncio
import json
from pathlib import Path

import pytest

from datalake.cli import main
from datalake.core.security import Classification
from datalake.transform.dbt_core_runner import DbtCoreRunner
from datalake.transform.dbt_manifest import read_manifest

PROJECT = Path(__file__).parents[2] / "dbt"


@pytest.fixture(scope="module")
def manifest_path(tmp_path_factory: pytest.TempPathFactory) -> Path:
    work = tmp_path_factory.mktemp("dbt")
    runner = DbtCoreRunner(
        project_dir=PROJECT,
        profiles_dir=PROJECT,
        target_dir=work / "target",
        log_dir=work / "logs",
    )
    result = asyncio.run(runner.parse())
    assert result.success
    return Path(result.artifacts_dir) / "manifest.json"


async def test_reference_project_parses_and_every_model_is_tagged(manifest_path: Path) -> None:
    manifest = read_manifest(manifest_path)
    models = {d.name: d for d in manifest.datasets if d.urn.startswith("model.")}

    sales = {
        "stg_orders",
        "stg_customers",
        "rejected_rows",
        "customer",
        "sales_order",
        "dim_customer",
        "fct_orders",
        "agg_daily_revenue",
    }
    salesforce = {"accounts", "products", "campaigns", "opportunities"}
    salesforce |= {"opportunity_line_items", "memberships", "cases", "campaign_members"}
    salesforce |= {"partners", "payment_attempts"}
    membership = {f"stg_sf_{name}" for name in salesforce} | {
        "member",
        "product",
        "campaign",
        "member_order",
        "member_order_line",
        "donation",
        "membership",
        "service_case",
        "campaign_response",
        "dim_member",
        "dim_product",
        "dim_campaign",
        "fct_order_lines",
        "fct_memberships",
        "fct_donations",
        "fct_cases",
        "fct_campaign_responses",
        "partner",
        "partner_opportunity",
        "planned_gift_referral",
        "payment_attempt",
        "dim_partner",
        "fct_member_orders",
        "fct_payment_attempts",
        "fct_partner_opportunities",
        "fct_planned_gift_referrals",
    }
    kpi = {"kpi_member_context", "kpi_member_terms", "kpi_member_months", "kpi_values"}
    kpi |= {f"kpi_values_{pillar}" for pillar in ("grow", "retain", "serve", "donations")}
    kpi |= {"kpi_values_grow_members", "kpi_values_grow_products", "kpi_values_grow_forecast"}
    kpi |= {"kpi_values_retain_base"}
    kpi |= {"kpi_results", "kpi_catalog"}
    membership |= kpi
    assert set(models) == sales | membership
    assert all(models[name].domain == "sales" for name in sales)
    assert all(models[name].domain == "membership" for name in membership)
    condition = next(c for c in models["dim_member"].columns if c.name == "primary_condition")
    assert condition.classification is Classification.RESTRICTED
    assert models["stg_customers"].classification is Classification.CONFIDENTIAL
    email = next(c for c in models["dim_customer"].columns if c.name == "email")
    assert email.classification is Classification.CONFIDENTIAL


async def test_lineage_runs_from_sources_to_marts(manifest_path: Path) -> None:
    edges = {(e.upstream_urn, e.downstream_urn) for e in read_manifest(manifest_path).lineage}

    assert ("source.datalake.raw.orders", "model.datalake.stg_orders") in edges
    assert ("model.datalake.stg_orders", "model.datalake.sales_order") in edges
    assert ("model.datalake.sales_order", "model.datalake.fct_orders") in edges
    assert ("model.datalake.customer", "model.datalake.fct_orders") in edges
    assert ("model.datalake.fct_orders", "model.datalake.agg_daily_revenue") in edges


async def test_cli_generates_trino_rules_for_the_reference_project(
    manifest_path: Path, tmp_path: Path
) -> None:
    out = tmp_path / "rules.json"

    code = main(
        [
            "policy",
            "trino-rules",
            "--policy",
            str(PROJECT / "access.yml"),
            "--manifest",
            str(manifest_path),
            "--out",
            str(out),
        ]
    )

    assert code == 0
    tables = json.loads(out.read_text(encoding="utf-8"))["tables"]
    analyst = {r["table"]: r for r in tables if r.get("user") == "role_analyst_sales"}
    # Staging is a hidden schema; email and name are hidden in the mart.
    assert set(analyst) == {
        "customer",
        "sales_order",
        "dim_customer",
        "fct_orders",
        "agg_daily_revenue",
    }
    assert analyst["dim_customer"]["columns"] == [
        {"name": "full_name", "allow": False},
        {"name": "email", "allow": False},
    ]

    def hidden(role: str, table: str) -> set[str]:
        rule = next(r for r in tables if r.get("user") == role and r["table"] == table)
        return {c["name"] for c in rule.get("columns", []) if not c.get("allow", True)}

    # Health data is for the clinical role only; personal data not for the analyst.
    assert {"full_name", "email", "phone", "primary_condition"} <= hidden(
        "role_analyst_membership", "dim_member"
    )
    assert hidden("role_service_membership", "dim_member") == {"primary_condition"}
    assert hidden("role_clinical_membership", "dim_member") == set()


async def test_reference_project_passes_the_tag_check(
    manifest_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    assert main(["check-tags", "--manifest", str(manifest_path)]) == 0
    assert "58 model(s) checked, all tagged correctly" in capsys.readouterr().out
