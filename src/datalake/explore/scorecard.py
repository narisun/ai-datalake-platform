"""The core scorecard: the 24 KPIs leadership reads, in four pillars, and the tier of
every other KPI in the register.

The 24 come from the KPI review (samples/ProjectDocs/MAF_KPI_Core_Review_v1.md). Each
core KPI is made of measures from the register (component IDs; an ID with no dot is a
KPI whose source is not connected yet) and lists the management or diagnostic measures
that explain it, so the monitor can drill from the scorecard to its drivers.
"""

from __future__ import annotations

from dataclasses import dataclass

PILLARS = ("Grow", "Retain", "Serve", "Donations")
PILLAR_BLURBS = {
    "Grow": "New members, plan attach, product sales and marketing efficiency",
    "Retain": "Renewal and win-back, churn, recurring revenue, payments and finance",
    "Serve": "The protection promise: readiness, emergency response and member service",
    "Donations": "Gifts by type including bequests, donors, recurring and planned giving",
}


@dataclass(frozen=True, slots=True)
class CoreKpi:
    number: int
    pillar: str
    group: str
    name: str
    why: str
    measures: tuple[str, ...]
    """Register component IDs; the first is the headline the scorecard shows."""
    related: tuple[str, ...] = ()
    """Management or diagnostic measures that explain this KPI."""
    planned: tuple[str, ...] = ()
    """Measures the review adds that the register does not calculate yet."""

    @property
    def headline(self) -> str:
        return self.measures[0] if self.measures else ""

    @property
    def key(self) -> str:
        return str(self.number)


CORE: tuple[CoreKpi, ...] = (
    # --- Grow ---
    CoreKpi(
        6,
        "Grow",
        "Growth",
        "New protected members",
        "Reach growth by route, direct and partner, without double counting.",
        ("G1.new_members", "G21.new_members"),
        related=("G22.lead_conversion", "G23.win_rate"),
    ),
    CoreKpi(
        7,
        "Grow",
        "Growth",
        "Plan attach",
        "How often an ID sale becomes a protected member.",
        ("G13.attach_rate", "G14.conversion"),
        related=("G15.attach_at_renewal", "G29.plan_holder_share"),
    ),
    CoreKpi(
        9,
        "Grow",
        "Growth",
        "Product net sales and margin",
        "Products fund operations.",
        ("G24.net_sales", "G24.net_units", "G31.gross_margin"),
        related=("G12.product_aov", "G16.price_realization", "G25.top5_share", "G26.yoy_growth"),
    ),
    CoreKpi(
        8,
        "Grow",
        "Marketing",
        "Marketing efficiency",
        "Whether marketing spend and growth pay for themselves.",
        ("G3.roas", "G17.cac", "G19.ltv_to_cac", "G18.clv"),
        related=("G2.cpa", "G20.payback_months", "G5.click_rate", "G38.promotional_share"),
    ),
    # --- Retain ---
    CoreKpi(
        10,
        "Retain",
        "Retention",
        "Renewal and win-back",
        "Acts before coverage lapses, and brings lapsed members back.",
        ("R2.renewal_rate", "R7.automatic_share", "R8.reactivation_rate"),
        related=("R9.newly_inactive", "R14.msa_recovery_rate"),
        planned=("60-day renewal readiness",),
    ),
    CoreKpi(
        11,
        "Retain",
        "Retention",
        "Retention and churn",
        "Durability of the membership base.",
        ("R3.retention_rate", "R3.churn_rate"),
        related=("R4.cancellation_rate", "R4.death_rate"),
    ),
    CoreKpi(
        12,
        "Retain",
        "Retention",
        "Recurring revenue",
        "Recurring revenue health.",
        ("R6.nrr", "R5.mrr", "R5.arr"),
        planned=("Gross revenue retention",),
    ),
    CoreKpi(
        13,
        "Retain",
        "Retention",
        "Renewal payments and recovery",
        "The largest controllable cause of involuntary churn.",
        ("R13.recovery_rate", "R13.recovered_amount"),
        related=(
            "R12.decline_rate",
            "R12.declines",
            "R10.first_attempt_rate",
            "R11.approval_rate",
            "R14.cost_per_recovery",
        ),
    ),
    CoreKpi(
        14,
        "Retain",
        "Retention",
        "Partner coverage continuity",
        "Lost authorizations mean lost coverage for vulnerable members.",
        ("R17.continuity_rate", "R17.partner_renewals"),
    ),
    CoreKpi(
        17,
        "Retain",
        "Financial",
        "Contribution margin",
        "Whether earned revenue covers its costs.",
        ("R18.contribution_margin",),
    ),
    CoreKpi(
        18,
        "Retain",
        "Financial",
        "Cash runway",
        "Board-level solvency measure.",
        ("R19",),
    ),
    # --- Serve ---
    CoreKpi(
        1,
        "Serve",
        "Mission",
        "Protected people",
        "The mission measure: how many people MAF protects today.",
        ("R1.active_members",),
        related=("R9.newly_inactive", "R4.cancellation_rate"),
        planned=("Net-growth bridge: new, reactivated, lapsed, deceased, cancelled",),
    ),
    CoreKpi(
        2,
        "Serve",
        "Mission",
        "Protection readiness",
        "An incomplete profile means an emergency call cannot help.",
        ("S17", "S20"),
    ),
    CoreKpi(
        3,
        "Serve",
        "Mission",
        "Emergency call answer",
        "The core promise to first responders.",
        ("S1.service_level", "S2.answer_p95", "S3.abandonment_rate"),
    ),
    CoreKpi(
        4,
        "Serve",
        "Mission",
        "Verified information handoff",
        "Whether the right information reached the responder in time.",
        ("S4.handoff_rate",),
    ),
    CoreKpi(
        5,
        "Serve",
        "Mission",
        "Emergency defects and uptime",
        "Safety and availability of the 24/7 service.",
        ("S5.critical_defect_rate", "S6"),
    ),
    CoreKpi(
        15,
        "Serve",
        "Member service",
        "Satisfaction and resolution",
        "Service quality as members experience it.",
        ("S8.csat", "S7.fcr"),
        related=("S9.qa_score", "S10.aht", "S11.inbound_contacts"),
    ),
    CoreKpi(
        16,
        "Serve",
        "Member service",
        "On-time delivery",
        "A member is not protected until the ID arrives.",
        ("S13.otif", "S13.cycle_days"),
        related=("S14.engraving_hold_rate",),
    ),
    # --- Donations ---
    CoreKpi(
        19,
        "Donations",
        "Philanthropy",
        "Contributed revenue by gift type",
        "The full mix of giving, including bequests.",
        ("D1.amount", "D1.gifts", "D1.average_gift"),
        related=("D3.solicitation_rate", "D4.attachment_rate"),
        planned=("Split by gift type: bequests, grants, tributes, events and others",),
    ),
    CoreKpi(
        20,
        "Donations",
        "Philanthropy",
        "Donors and donor retention",
        "The basic fundraising health measure; missing today.",
        (),
        planned=("Active donors, rolling 12 months", "Donor retention rate"),
    ),
    CoreKpi(
        21,
        "Donations",
        "Philanthropy",
        "Recurring giving",
        "Predictable unrestricted income.",
        ("D2.recurring_amount", "D2.new_recurring_donors"),
        planned=("Recurring gift collection rate",),
    ),
    CoreKpi(
        22,
        "Donations",
        "Philanthropy",
        "Planned giving and bequests",
        "Long-term income; today only referrals are counted.",
        ("D5.referrals",),
        planned=("Bequest pipeline by stage", "Realized bequest income"),
    ),
    CoreKpi(
        23,
        "Donations",
        "Philanthropy",
        "Cost to raise a dollar",
        "Fundraising efficiency, which donors and boards expect.",
        (),
        planned=("Fundraising cost / contributed revenue",),
    ),
    CoreKpi(
        24,
        "Donations",
        "Philanthropy",
        "Sponsored reach",
        "People protected through donor funding.",
        ("D6.sponsored_members", "D6.sponsored_activity"),
        planned=("Funded coverage against commitments",),
    ),
)

BY_KEY = {k.key: k for k in CORE}
GROUPS = {p: tuple(dict.fromkeys(k.group for k in CORE if k.pillar == p)) for p in PILLARS}


# Every register KPI that is not core is either watched by its owner (management) or kept
# as a drill-down of another KPI (diagnostic).
def _ids(text: str) -> frozenset[str]:
    return frozenset(text.split())


MANAGEMENT = _ids(
    "G10 G11 G12 G15 G16 G20 G22 G23 G27 G29 G30 G32 G33 G36 G37 G38 "
    "R4 R9 R10 R12 R14 S9 S10 S11 S14 S15 S16 S19 S21 S22 S25 S26 S27 D3 D4"
)
DIAGNOSTIC = _ids("G2 G4 G5 G6 G7 G8 G9 G25 G26 G28 G34 G35 R11 R15 R16 S12 S18 S23 S24 S28")


def _kpi_of(component: str) -> str:
    return component.split(".")[0]


CORE_KPI_IDS = frozenset(_kpi_of(m) for k in CORE for m in k.measures)


def core_of(component: str) -> CoreKpi | None:
    """The core KPI a measure belongs to, else the first one it explains."""
    for k in CORE:
        if component in k.measures:
            return k
    kpi = _kpi_of(component)
    for k in CORE:
        if any(_kpi_of(m) == kpi for m in k.measures):
            return k
    for k in CORE:
        if component in k.related:
            return k
    return None


def tier(kpi_id: str) -> str:
    if kpi_id in CORE_KPI_IDS:
        return "Core"
    if kpi_id in MANAGEMENT:
        return "Management"
    if kpi_id in DIAGNOSTIC:
        return "Diagnostic"
    return "Management"
