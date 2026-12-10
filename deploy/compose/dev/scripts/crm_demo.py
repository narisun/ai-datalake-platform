"""A large, made-up Salesforce CRM export for a B2C medical-ID nonprofit, to show what
the semantic layer can do. Run with the platform's Python:

    /opt/datalake/venv/bin/python /opt/datalake/dev/crm_demo.py            # upload
    /opt/datalake/venv/bin/python /opt/datalake/dev/crm_demo.py --out DIR  # files only
    options: --members N (default 60000)  --seed N (default 7)

The business: people living with a medical condition buy a medical ID (a bracelet or
necklace engraved with their key health facts) and an annual membership. Members get a
24/7 emergency service: a first responder calls the number on the ID and reaches
someone who can read out the member's health record. Members renew yearly; the
nonprofit also raises donations through appeals.

Most members enrol directly. Some come through partner organizations (Regional Centers,
county CLTS programs, hospitals and clinics) that fund their plans, or through a
sponsor such as a police department's LEAP program. Some people buy an ID without a
plan, and a few of them take one up later. Renewals are paid by card: automatic
renewals retry declined cards, and member service agents (MSAs) call members whose
payment failed. Orders are shipped, sometimes held for an engraving review, and
sometimes returned. Calls carry the call-centre facts the service KPIs need.

A few things go wrong on purpose in the autumn of 2026, so the KPI monitoring has
something to find: a card processor fault in November, slow emergency answering in the
South, a carrier delay in the West, fewer donation asks in the Midwest, weaker renewals
in the Northeast and a run of titanium bracelet returns.

One CSV per Salesforce object, as a weekly Data Export would produce them, landed under
salesforce/<Object>/<Object>_<date>.csv. Ids are real-format 18-character Salesforce
ids; picklists and field names are Salesforce's (custom ones end in __c, and person
account fields in __pc). Names, emails and phone numbers are fictional: emails use the
reserved example.* domains and phones the 555-01xx range.

A few rows are deliberately broken (a price that is not a number, a missing name), so
the pipeline's rejected_rows has something to show.

Everything is generated from the seed, so the same arguments give the same files.
"""

from __future__ import annotations

import argparse
import bisect
import calendar
import csv
import io
import math
import random
import sys
from collections.abc import Iterator, Sequence
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta
from pathlib import Path

AS_OF = date(2026, 12, 8)  # the export date; nothing happens after it
FIRST_DAY = date(2021, 1, 1)

# --- ids ---------------------------------------------------------------------------------

_BASE62 = "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz"
_SUFFIX = "ABCDEFGHIJKLMNOPQRSTUVWXYZ012345"


def sfid(prefix: str, number: int) -> str:
    """An 18-character Salesforce id: key prefix, pod, counter, case-safe suffix."""
    digits = ""
    while True:
        number, rest = divmod(number, 62)
        digits = _BASE62[rest] + digits
        if number == 0:
            break
    base = prefix + "Hs" + digits.rjust(10, "0")
    suffix = ""
    for chunk in range(3):
        bits = sum(1 << i for i, c in enumerate(base[chunk * 5 : chunk * 5 + 5]) if c.isupper())
        suffix += _SUFFIX[bits]
    return base + suffix


class Ids:
    def __init__(self, prefix: str) -> None:
        self.prefix = prefix
        self.count = 0

    def next(self) -> str:
        self.count += 1
        return sfid(self.prefix, self.count)


# --- reference data ----------------------------------------------------------------------


def _words(text: str) -> list[str]:
    return text.split()


# code, region, population weight (millions), zip prefix, cities
STATES: list[tuple[str, str, float, str, tuple[str, ...]]] = [
    ("AL", "South", 5.1, "35", ("Birmingham", "Huntsville", "Montgomery")),
    ("AK", "West", 0.7, "99", ("Anchorage", "Fairbanks")),
    ("AZ", "West", 7.4, "85", ("Phoenix", "Tucson", "Mesa", "Scottsdale")),
    ("AR", "South", 3.1, "72", ("Little Rock", "Fayetteville")),
    ("CA", "West", 39.0, "9", ("Los Angeles", "San Diego", "San Jose", "Sacramento", "Fresno")),
    ("CO", "West", 5.9, "80", ("Denver", "Colorado Springs", "Aurora")),
    ("CT", "Northeast", 3.6, "06", ("Hartford", "New Haven", "Stamford")),
    ("DE", "South", 1.0, "19", ("Wilmington", "Dover")),
    ("DC", "South", 0.7, "20", ("Washington",)),
    ("FL", "South", 22.6, "3", ("Miami", "Tampa", "Orlando", "Jacksonville", "Sarasota")),
    ("GA", "South", 11.0, "30", ("Atlanta", "Savannah", "Augusta")),
    ("HI", "West", 1.4, "96", ("Honolulu", "Hilo")),
    ("ID", "West", 2.0, "83", ("Boise", "Meridian")),
    ("IL", "Midwest", 12.5, "60", ("Chicago", "Springfield", "Naperville")),
    ("IN", "Midwest", 6.9, "46", ("Indianapolis", "Fort Wayne")),
    ("IA", "Midwest", 3.2, "50", ("Des Moines", "Cedar Rapids")),
    ("KS", "Midwest", 2.9, "66", ("Wichita", "Overland Park")),
    ("KY", "South", 4.5, "40", ("Louisville", "Lexington")),
    ("LA", "South", 4.6, "70", ("New Orleans", "Baton Rouge")),
    ("ME", "Northeast", 1.4, "04", ("Portland", "Bangor")),
    ("MD", "South", 6.2, "21", ("Baltimore", "Columbia", "Silver Spring")),
    ("MA", "Northeast", 7.0, "02", ("Boston", "Worcester", "Springfield")),
    ("MI", "Midwest", 10.0, "48", ("Detroit", "Grand Rapids", "Ann Arbor")),
    ("MN", "Midwest", 5.7, "55", ("Minneapolis", "Saint Paul", "Rochester")),
    ("MS", "South", 2.9, "39", ("Jackson", "Gulfport")),
    ("MO", "Midwest", 6.2, "63", ("Kansas City", "St. Louis", "Springfield")),
    ("MT", "West", 1.1, "59", ("Billings", "Missoula")),
    ("NE", "Midwest", 2.0, "68", ("Omaha", "Lincoln")),
    ("NV", "West", 3.2, "89", ("Las Vegas", "Reno", "Henderson")),
    ("NH", "Northeast", 1.4, "03", ("Manchester", "Nashua")),
    ("NJ", "Northeast", 9.3, "07", ("Newark", "Jersey City", "Princeton")),
    ("NM", "West", 2.1, "87", ("Albuquerque", "Santa Fe")),
    ("NY", "Northeast", 19.6, "1", ("New York", "Buffalo", "Rochester", "Albany")),
    ("NC", "South", 10.8, "27", ("Charlotte", "Raleigh", "Greensboro")),
    ("ND", "Midwest", 0.8, "58", ("Fargo", "Bismarck")),
    ("OH", "Midwest", 11.8, "43", ("Columbus", "Cleveland", "Cincinnati")),
    ("OK", "South", 4.0, "73", ("Oklahoma City", "Tulsa")),
    ("OR", "West", 4.2, "97", ("Portland", "Eugene", "Salem")),
    ("PA", "Northeast", 13.0, "1", ("Philadelphia", "Pittsburgh", "Allentown")),
    ("RI", "Northeast", 1.1, "02", ("Providence", "Warwick")),
    ("SC", "South", 5.4, "29", ("Charleston", "Columbia", "Greenville")),
    ("SD", "Midwest", 0.9, "57", ("Sioux Falls", "Rapid City")),
    ("TN", "South", 7.1, "37", ("Nashville", "Memphis", "Knoxville")),
    ("TX", "South", 30.5, "7", ("Houston", "Dallas", "Austin", "San Antonio", "El Paso")),
    ("UT", "West", 3.4, "84", ("Salt Lake City", "Provo")),
    ("VT", "Northeast", 0.6, "05", ("Burlington", "Montpelier")),
    ("VA", "South", 8.7, "22", ("Virginia Beach", "Richmond", "Arlington")),
    ("WA", "West", 7.8, "98", ("Seattle", "Spokane", "Tacoma")),
    ("WV", "South", 1.8, "25", ("Charleston", "Huntington")),
    ("WI", "Midwest", 5.9, "53", ("Milwaukee", "Madison", "Green Bay")),
    ("WY", "West", 0.6, "82", ("Cheyenne", "Casper")),
]

FEMALE = _words(
    "Mary Patricia Jennifer Linda Elizabeth Barbara Susan Jessica Sarah Karen Lisa Nancy "
    "Betty Sandra Margaret Ashley Kimberly Emily Donna Michelle Carol Amanda Melissa Deborah "
    "Stephanie Dorothy Rebecca Sharon Laura Cynthia Amy Kathleen Angela Shirley Helen Anna "
    "Brenda Pamela Emma Nicole Samantha Katherine Christine Debra Rachel Carolyn Janet Maria "
    "Olivia Sophia Ava Isabella Mia Harper Evelyn Abigail Ella Grace Chloe Lily Zoe Aria"
)
MALE = _words(
    "James Robert John Michael David William Richard Joseph Thomas Charles Christopher Daniel "
    "Matthew Anthony Mark Donald Steven Andrew Paul Joshua Kenneth Kevin Brian George Timothy "
    "Ronald Jason Edward Jeffrey Ryan Jacob Gary Nicholas Eric Jonathan Stephen Larry Justin "
    "Scott Brandon Benjamin Samuel Gregory Alexander Patrick Frank Raymond Jack Dennis Jerry "
    "Liam Noah Oliver Elijah Lucas Mason Logan Ethan Aiden Henry Owen Wyatt Caleb Isaac Leo"
)
LAST = _words(
    "Smith Johnson Williams Brown Jones Garcia Miller Davis Rodriguez Martinez Hernandez Lopez "
    "Gonzalez Wilson Anderson Thomas Taylor Moore Jackson Martin Lee Perez Thompson White "
    "Harris Sanchez Clark Ramirez Lewis Robinson Walker Young Allen King Wright Scott Torres "
    "Nguyen Hill Flores Green Adams Nelson Baker Hall Rivera Campbell Mitchell Carter Roberts "
    "Gomez Phillips Evans Turner Diaz Parker Cruz Edwards Collins Reyes Stewart Morris Morales "
    "Murphy Cook Rogers Gutierrez Ortiz Morgan Cooper Peterson Bailey Reed Kelly Howard Ramos "
    "Kim Cox Ward Richardson Watson Brooks Chavez Wood James Bennett Gray Mendoza Ruiz Hughes "
    "Price Alvarez Castillo Sanders Patel Myers Long Ross Foster Jimenez Powell Jenkins Perry "
    "Russell Sullivan Bell Coleman Butler Henderson Barnes Gonzales Fisher Vasquez Simmons "
    "O'Brien Graham McDonald Kowalski Novak Schmidt Muller Rossi Silva Okafor Haddad Cohen"
)

# segment: weight, ages, conditions with weights
SEGMENTS: dict[str, tuple[float, tuple[int, int], dict[str, float]]] = {
    "Senior": (
        40,
        (65, 96),
        {
            "Heart condition": 22,
            "Type 2 diabetes": 20,
            "Anticoagulant therapy": 18,
            "Hypertension": 12,
            "COPD": 8,
            "Pacemaker": 8,
            "Drug allergy": 12,
        },
    ),
    "Adult": (
        33,
        (18, 65),
        {
            "Type 1 diabetes": 18,
            "Epilepsy": 15,
            "Drug allergy": 15,
            "Food allergy (anaphylaxis)": 14,
            "Asthma": 10,
            "Adrenal insufficiency": 6,
            "Implanted device": 6,
            "Kidney disease": 6,
            "Mental health condition": 6,
            "Bariatric surgery": 4,
        },
    ),
    "Child": (
        15,
        (2, 18),
        {
            "Food allergy (anaphylaxis)": 35,
            "Type 1 diabetes": 20,
            "Autism": 20,
            "Epilepsy": 15,
            "Asthma": 10,
        },
    ),
    "Memory care": (12, (60, 96), {"Alzheimer's or dementia": 100}),
}

# (name, code, family, category, material, list price)
PRODUCTS: list[tuple[str, str, str, str, str, float]] = [
    ("Classic Stainless Bracelet", "ID-BR-SS", "Medical IDs", "Bracelet", "Stainless steel", 39.99),
    ("Sport Silicone Band", "ID-BR-SIL", "Medical IDs", "Bracelet", "Silicone", 29.99),
    ("Kids Sport Band", "ID-BR-KID", "Medical IDs", "Bracelet", "Silicone", 24.99),
    ("Titanium Link Bracelet", "ID-BR-TI", "Medical IDs", "Bracelet", "Titanium", 89.99),
    ("Sterling Silver Cuff", "ID-BR-AG", "Medical IDs", "Bracelet", "Sterling silver", 129.99),
    ("Beaded Bracelet", "ID-BR-BEAD", "Medical IDs", "Bracelet", "Glass beads", 54.99),
    ("Leather Wrap Bracelet", "ID-BR-LTH", "Medical IDs", "Bracelet", "Leather", 49.99),
    ("Stainless Dog Tag Necklace", "ID-NK-SS", "Medical IDs", "Necklace", "Stainless steel", 34.99),
    ("Sterling Silver Pendant", "ID-NK-AG", "Medical IDs", "Necklace", "Sterling silver", 99.99),
    ("14K Gold Pendant", "ID-NK-AU", "Medical IDs", "Necklace", "Gold", 349.99),
    ("Watch Band ID Tag", "ID-WB-SS", "Medical IDs", "Watch band", "Stainless steel", 44.99),
    ("Smartwatch Band ID", "ID-WB-SIL", "Medical IDs", "Watch band", "Silicone", 39.99),
    ("Shoe Tag ID", "ID-TG-SHOE", "Medical IDs", "Tag", "Stainless steel", 19.99),
    ("Wallet Card ID", "ID-CD-WAL", "Medical IDs", "Card", "PVC", 9.99),
    ("Basic Membership", "MEM-BASIC", "Memberships", "Annual plan", "", 39.99),
    ("Advantage Membership", "MEM-ADV", "Memberships", "Annual plan", "", 59.99),
    ("Advantage Plus Membership", "MEM-PLUS", "Memberships", "Annual plan", "", 79.99),
    ("Wandering Support Add-on", "MEM-WS", "Memberships", "Add-on", "", 35.00),
    ("Custom Engraving", "SVC-ENG", "Services", "Engraving", "", 10.00),
    ("Re-engraving", "SVC-REENG", "Services", "Engraving", "", 15.00),
    ("Expedited Shipping", "SVC-SHIP", "Services", "Shipping", "", 14.95),
    ("Replacement Clasp", "ACC-CLASP", "Accessories", "Parts", "Stainless steel", 7.99),
    ("Extra Silicone Band", "ACC-BAND", "Accessories", "Parts", "Silicone", 12.99),
    ("Gift Box", "ACC-GIFT", "Accessories", "Packaging", "", 4.99),
]
ID_PRODUCTS = [p for p in PRODUCTS if p[2] == "Medical IDs"]
PLANS = {"Basic": "MEM-BASIC", "Advantage": "MEM-ADV", "Advantage Plus": "MEM-PLUS"}
PLAN_RENEWAL = {"Basic": 0.58, "Advantage": 0.70, "Advantage Plus": 0.80}

# Seasonality of new members by month (January resolutions, back to school, holidays).
SEASON = (1.25, 1.0, 1.0, 0.95, 1.0, 0.9, 0.9, 1.15, 1.0, 1.0, 1.2, 1.35)

CHANNELS = ("Web", "Phone", "Pharmacy partner", "Physician referral", "Retail kiosk")

# Partner organizations: (name, partner type, program, state). Programs other than LEAP
# fund their members' plans; LEAP enrolments are paid from a sponsor fund.
PARTNERS: list[tuple[str, str, str, str]] = [
    ("Golden Gate Regional Center", "Regional Center", "Regional Center", "CA"),
    ("Harbor Regional Center", "Regional Center", "Regional Center", "CA"),
    ("Inland Regional Center", "Regional Center", "Regional Center", "CA"),
    ("Valley Mountain Regional Center", "Regional Center", "Regional Center", "CA"),
    ("San Diego Regional Center", "Regional Center", "Regional Center", "CA"),
    ("Far Northern Regional Center", "Regional Center", "Regional Center", "CA"),
    ("Dane County CLTS Program", "County agency", "CLTS", "WI"),
    ("Milwaukee County CLTS Program", "County agency", "CLTS", "WI"),
    ("Brown County CLTS Program", "County agency", "CLTS", "WI"),
    ("Phoenix Police Department", "Law enforcement", "LEAP", "AZ"),
    ("Houston Police Department", "Law enforcement", "LEAP", "TX"),
    ("Miami-Dade Sheriff's Office", "Law enforcement", "LEAP", "FL"),
    ("Columbus Division of Police", "Law enforcement", "LEAP", "OH"),
    ("Lakeside Children's Hospital", "Hospital", "Affiliate", "IL"),
    ("Riverside Health System", "Hospital", "Affiliate", "NY"),
    ("Summit Diabetes Center", "Clinic", "Affiliate", "CO"),
    ("Bayview Epilepsy Clinic", "Clinic", "Affiliate", "MA"),
    ("Pinecrest Senior Living", "Senior living", "Affiliate", "FL"),
    ("Magnolia Memory Care", "Senior living", "Affiliate", "GA"),
    ("Cascade Allergy Partners", "Clinic", "Affiliate", "WA"),
    ("Lone Star Autism Network", "Nonprofit", "Affiliate", "TX"),
    ("Keystone Home Health", "Home health", "Affiliate", "PA"),
]
# Organizations that were pitched and did not sign: (name suffix, partner type, program)
PROSPECT_KINDS = (
    ("Police Department", "Law enforcement", "LEAP"),
    ("Senior Living", "Senior living", "Affiliate"),
    ("Pediatric Clinic", "Clinic", "Affiliate"),
    ("Home Health", "Home health", "Affiliate"),
    ("Medical Center", "Hospital", "Affiliate"),
)
PROGRAM_WEIGHT = {"Regional Center": 3.0, "CLTS": 1.5, "LEAP": 1.2, "Affiliate": 1.0}

# Unit cost of goods, as a share of list price, by product family; fixed costs for some.
COST_SHARE = {"Medical IDs": 0.32, "Accessories": 0.35}
FIXED_COST = {"14K Gold Pendant": 190.0, "Custom Engraving": 1.5, "Re-engraving": 2.0}
FIXED_COST["Expedited Shipping"] = 9.0

ENGRAVING_REVIEWS = {
    "Medical terminology check": 40,
    "Exceeds character limit": 25,
    "Unclear abbreviation": 20,
    "Medication spelling": 15,
}
DECLINES = {
    "Insufficient funds": 38,
    "Expired card": 22,
    "Do not honor": 20,
    "Card reported lost or stolen": 8,
    "Invalid account": 6,
    "Processor error": 6,
}


def incident(name: str, on: date, region: str = "") -> bool:
    """The deliberate autumn 2026 problems (see the module docstring)."""
    window, regions = {
        "processor": ((date(2026, 11, 9), date(2026, 11, 29)), ""),
        "answering": ((date(2026, 10, 12), AS_OF), "South"),
        "carrier": ((date(2026, 11, 2), AS_OF), "West"),
        "solicitation": ((date(2026, 9, 7), AS_OF), "Midwest"),
        "renewals": ((date(2026, 7, 1), AS_OF), "Northeast"),
        "titanium": ((date(2026, 9, 1), AS_OF), ""),
    }[name]
    return window[0] <= on <= window[1] and (not regions or region == regions)


# (type, origin weights, priority, median hours, csat bias)
CASE_TYPES: dict[str, tuple[dict[str, float], str, float, float]] = {
    "Emergency call": ({"Phone": 1}, "Critical", 0.4, 0.4),
    "Wandering incident": ({"Phone": 1}, "Critical", 2.5, 0.5),
    "Health record update": ({"Web": 50, "Phone": 38, "Email": 12}, "Medium", 6, 0.3),
    "Caregiver contact update": ({"Web": 45, "Phone": 45, "Email": 10}, "Medium", 10, 0.2),
    "Billing question": ({"Phone": 55, "Email": 25, "Chat": 20}, "Medium", 20, -0.3),
    "Shipping issue": ({"Phone": 40, "Email": 30, "Chat": 30}, "High", 30, -0.5),
    "Membership cancellation": ({"Phone": 70, "Email": 30}, "Low", 4, -0.2),
    "Order inquiry": ({"Phone": 1}, "Low", 0.3, 0.4),
    "Renewal outreach": ({"Phone": 1}, "Low", 0.2, 0.1),
}
EMERGENCY_TYPES = ("Emergency call", "Wandering incident")


@dataclass(frozen=True, slots=True)
class CampaignTemplate:
    name: str
    type: str  # Salesforce Campaign.Type
    goal: str  # custom Goal__c
    months: tuple[int, ...]  # the months it starts in each year
    days: int  # how long it runs
    budget: float
    target_share: float  # share of current members put on the list (0: responders only)


CAMPAIGN_TEMPLATES = (
    CampaignTemplate(
        "New Year Health Resolution", "Paid Social", "Acquisition", (1,), 31, 42000, 0
    ),
    CampaignTemplate("Epilepsy Awareness", "Email", "Awareness", (3,), 31, 4000, 0.05),
    CampaignTemplate("Spring Allergy Awareness", "Paid Search", "Acquisition", (4,), 45, 30000, 0),
    CampaignTemplate("Spring Donor Appeal", "Direct Mail", "Fundraising", (4,), 45, 26000, 0.06),
    CampaignTemplate("Summer Travel Safety", "Email", "Acquisition", (6,), 45, 5000, 0.05),
    CampaignTemplate("Back-to-School Kids IDs", "Email", "Acquisition", (8,), 31, 6000, 0.04),
    CampaignTemplate("Back-to-School Social", "Paid Social", "Acquisition", (8,), 31, 38000, 0),
    CampaignTemplate("Diabetes Awareness Month", "Paid Social", "Awareness", (11,), 30, 24000, 0),
    CampaignTemplate("Holiday Gift Guide", "Direct Mail", "Acquisition", (11,), 45, 52000, 0.04),
    CampaignTemplate("Black Friday Cyber Monday", "Email", "Acquisition", (11,), 7, 6000, 0.07),
    CampaignTemplate("Giving Tuesday", "Email", "Fundraising", (12,), 7, 5000, 0.08),
    CampaignTemplate("Year-End Appeal", "Direct Mail", "Fundraising", (12,), 31, 48000, 0.06),
    CampaignTemplate("Renewal Reminders", "Email", "Retention", (1, 4, 7, 10), 91, 3000, -1),
    CampaignTemplate("Win-Back Lapsed Members", "Direct Mail", "Retention", (3, 9), 60, 18000, -2),
    CampaignTemplate("Caregiver Webinar", "Webinar", "Awareness", (5, 10), 14, 9000, 0.01),
    CampaignTemplate("Pharmacy Partner Program", "Partners", "Acquisition", (1,), 365, 90000, 0),
    CampaignTemplate(
        "Physician Referral Program", "Referral Program", "Acquisition", (1,), 365, 60000, 0
    ),
    CampaignTemplate("Search - Brand", "Paid Search", "Acquisition", (1,), 365, 120000, 0),
    # The published offer: a free medical ID with a new protection plan.
    CampaignTemplate("Free ID With Plan Offer", "Email", "Acquisition", (2, 9), 21, 7000, 0.03),
)


# --- the simulation ---------------------------------------------------------------------


@dataclass(slots=True)
class Campaign:
    id: str
    name: str
    template: CampaignTemplate
    start: date
    end: date
    budget: float
    created: datetime


@dataclass(slots=True)
class Member:
    id: str
    contact_id: str
    joined: datetime
    segment: str
    condition: str
    state: tuple[str, str, float, str, tuple[str, ...]]
    channel: str
    route: str = "Direct"  # Direct, Partner or Product only
    partner: Partner | None = None
    funding: str = "Self-paid"  # Self-paid, Partner-funded, Sponsored or Free
    payment_method: str = "Card"
    plan_start: date | None = None  # when the first plan began; None: never had one
    lapsed_on: date | None = None
    orders: list[str] = field(default_factory=list)


@dataclass(slots=True)
class Partner:
    id: str
    name: str
    type: str
    program: str
    state: str
    contracted: date | None  # None: a prospect that never signed


class Export:
    """Rows of one Salesforce object, written as a Data Export CSV."""

    def __init__(self, name: str, columns: Sequence[str]) -> None:
        self.name = name
        self.columns = list(columns)
        self.rows: list[list[str]] = []

    def add(self, **values: object) -> None:
        self.rows.append([_text(values.get(c)) for c in self.columns])

    def csv_bytes(self) -> bytes:
        out = io.StringIO()
        writer = csv.writer(out, lineterminator="\n")
        writer.writerow(self.columns)
        writer.writerows(self.rows)
        return out.getvalue().encode("utf-8")


def _text(value: object) -> str:
    if value is None:
        return ""
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, datetime):
        return value.strftime("%Y-%m-%dT%H:%M:%S.000Z")
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, float):
        return f"{value:.2f}"
    return str(value)


class Generator:
    def __init__(self, members: int, seed: int) -> None:
        self.r = random.Random(seed)
        self.target_members = members
        self.ids = {
            name: Ids(prefix)
            for name, prefix in {
                "account": "001",
                "contact": "003",
                "opportunity": "006",
                "line": "00k",
                "product": "01t",
                "campaign": "701",
                "campaign_member": "00v",
                "case": "500",
                "membership": "a0M",
                "payment": "a0P",
            }.items()
        }
        self.account = Export(
            "Account",
            [
                "Id",
                "IsPersonAccount",
                "RecordType.Name",
                "Name",
                "Salutation",
                "FirstName",
                "LastName",
                "PersonEmail",
                "PersonMobilePhone",
                "PersonBirthdate",
                "PersonContactId",
                "Gender__pc",
                "BillingCity",
                "BillingState",
                "BillingPostalCode",
                "BillingCountry",
                "Member_Segment__c",
                "Primary_Condition__pc",
                "Preferred_Channel__c",
                "Partner_Type__c",
                "Partner_Program__c",
                "CreatedDate",
                "IsDeleted",
            ],
        )
        self.product = Export(
            "Product2",
            [
                "Id",
                "Name",
                "ProductCode",
                "Family",
                "Category__c",
                "Material__c",
                "List_Price__c",
                "Standard_Cost__c",
                "IsActive",
                "CreatedDate",
            ],
        )
        self.campaign = Export(
            "Campaign",
            [
                "Id",
                "Name",
                "Type",
                "Goal__c",
                "Status",
                "StartDate",
                "EndDate",
                "BudgetedCost",
                "ActualCost",
                "IsActive",
                "CreatedDate",
            ],
        )
        self.opportunity = Export(
            "Opportunity",
            [
                "Id",
                "AccountId",
                "RecordType.Name",
                "Name",
                "Type",
                "StageName",
                "IsWon",
                "CloseDate",
                "Amount",
                "CampaignId",
                "LeadSource",
                "Sales_Channel__c",
                "Gift_Type__c",
                "Promised_Date__c",
                "Shipped_Date__c",
                "Delivered_Date__c",
                "Backordered__c",
                "Engraving_Review_Reason__c",
                "CreatedDate",
            ],
        )
        self.line = Export(
            "OpportunityLineItem",
            [
                "Id",
                "OpportunityId",
                "Product2Id",
                "Quantity",
                "UnitPrice",
                "Discount",
                "TotalPrice",
                "Returned_Quantity__c",
                "Return_Type__c",
                "Return_Reason__c",
                "Refunded_Amount__c",
                "CreatedDate",
            ],
        )
        self.membership = Export(
            "Membership__c",
            [
                "Id",
                "Name",
                "Account__c",
                "Plan__c",
                "Start_Date__c",
                "End_Date__c",
                "Annual_Fee__c",
                "Status__c",
                "Auto_Renew__c",
                "Previous_Membership__c",
                "Cancellation_Reason__c",
                "Cancelled_Date__c",
                "Enrollment_Channel__c",
                "Partner_Account__c",
                "Funding_Source__c",
                "Sponsor_Program__c",
                "Renewal_Route__c",
                "CreatedDate",
            ],
        )
        self.case = Export(
            "Case",
            [
                "Id",
                "CaseNumber",
                "AccountId",
                "Type",
                "Origin",
                "Priority",
                "Status",
                "IsEscalated",
                "CreatedDate",
                "ClosedDate",
                "CSAT_Score__c",
                "Direction__c",
                "Answer_Seconds__c",
                "Abandoned__c",
                "Handle_Minutes__c",
                "First_Contact_Resolution__c",
                "QA_Score__c",
                "Info_Handoff_Seconds__c",
                "QA_Reviewed__c",
                "Critical_Defect__c",
                "Solicitation_Eligible__c",
                "Donation_Solicited__c",
                "Related_Membership__c",
            ],
        )
        self.payment = Export(
            "Payment_Attempt__c",
            [
                "Id",
                "Name",
                "Membership__c",
                "Account__c",
                "Attempt_Number__c",
                "Attempt_Date__c",
                "Amount__c",
                "Payment_Method__c",
                "Route__c",
                "Result__c",
                "Decline_Reason__c",
                "CreatedDate",
            ],
        )
        self.campaign_member = Export(
            "CampaignMember",
            [
                "Id",
                "CampaignId",
                "ContactId",
                "Status",
                "HasResponded",
                "FirstRespondedDate",
                "CreatedDate",
            ],
        )
        self.product_ids: dict[str, str] = {}
        self.prices: dict[str, float] = {}
        self.campaigns: list[Campaign] = []
        self.partners: list[Partner] = []
        self.members: list[Member] = []
        self.responses: dict[tuple[str, str], date] = {}  # (campaign, contact) -> first response
        self.joined_days: list[date] = []

    # --- helpers ---------------------------------------------------------------------

    def pick(self, weights: dict[str, float]) -> str:
        return self.r.choices(list(weights), weights=list(weights.values()))[0]

    def moment(self, day: date) -> datetime:
        hour = self.r.choices(
            range(24),
            weights=[1, 1, 1, 1, 1, 2, 4, 7, 9, 10, 10, 10, 9, 9, 9, 9, 9, 8, 8, 9, 8, 6, 4, 2],
        )[0]
        return datetime(
            day.year, day.month, day.day, hour, self.r.randrange(60), self.r.randrange(60)
        )

    def price(self, code: str, on: date) -> float:
        """List prices rise 6% on 1 January 2024."""
        base = self.prices[code]
        return round(base * 1.06, 2) if on >= date(2024, 1, 1) else base

    def active_campaign(self, on: date, goals: tuple[str, ...], channel: str) -> Campaign | None:
        options = [c for c in self.campaigns if c.start <= on <= c.end and c.template.goal in goals]
        if channel == "Pharmacy partner":
            options = [c for c in options if c.template.type == "Partners"] or options
        elif channel == "Physician referral":
            options = [c for c in options if c.template.type == "Referral Program"] or options
        if not options:
            return None
        # Short, focused campaigns win attribution over always-on programs.
        return self.r.choices(options, weights=[400 / (c.end - c.start).days for c in options])[0]

    def respond(self, campaign: Campaign | None, member: Member, on: date) -> None:
        if campaign is not None:
            self.responses.setdefault((campaign.id, member.contact_id), on)

    # --- reference data ------------------------------------------------------------------

    def make_products(self) -> None:
        launched = datetime(2020, 11, 2, 9, 0)
        for name, code, family, category, material, price in PRODUCTS:
            product_id = self.ids["product"].next()
            self.product_ids[code] = product_id
            self.prices[code] = price
            cost = FIXED_COST.get(name)
            if cost is None and family in COST_SHARE:
                cost = round(price * COST_SHARE[family], 2)
            self.product.add(
                Id=product_id,
                Name=name,
                ProductCode=code,
                Family=family,
                Category__c=category,
                Material__c=material,
                List_Price__c=price,
                Standard_Cost__c=cost,
                IsActive=True,
                CreatedDate=launched,
            )

    def make_campaigns(self) -> None:
        for year in range(FIRST_DAY.year, AS_OF.year + 1):
            for template in CAMPAIGN_TEMPLATES:
                for month in template.months:
                    start = date(year, month, 1) + timedelta(days=self.r.randrange(0, 5))
                    if start > AS_OF + timedelta(days=20):
                        continue
                    end = start + timedelta(days=template.days - 1)
                    budget = round(template.budget * (1.07 ** (year - FIRST_DAY.year)), -2)
                    status = (
                        "Planned"
                        if start > AS_OF
                        else "In Progress"
                        if end >= AS_OF
                        else "Completed"
                    )
                    spent = 0.0 if status == "Planned" else budget * self.r.uniform(0.85, 1.12)
                    if status == "In Progress":
                        spent *= (AS_OF - start).days / max(1, template.days)
                    label = f"{year} {template.name}" + (
                        f" Q{(month - 1) // 3 + 1}"
                        if len(template.months) == 4
                        else f" {calendar.month_abbr[month]}"
                        if len(template.months) > 1
                        else ""
                    )
                    campaign = Campaign(
                        self.ids["campaign"].next(),
                        label,
                        template,
                        start,
                        end,
                        budget,
                        self.moment(start - timedelta(days=self.r.randrange(10, 40))),
                    )
                    self.campaigns.append(campaign)
                    self.campaign.add(
                        Id=campaign.id,
                        Name=label,
                        Type=template.type,
                        Goal__c=template.goal,
                        Status=status,
                        StartDate=start,
                        EndDate=end,
                        BudgetedCost=float(budget),
                        ActualCost=round(spent, 2),
                        IsActive=status != "Completed",
                        CreatedDate=campaign.created,
                    )

    # --- partners --------------------------------------------------------------------

    def make_partners(self) -> None:
        """Partner organizations, and the partnership pipeline that signed them."""
        for number, (name, kind, program, state) in enumerate(PARTNERS):
            if number % 3 == 0:  # signed before the data begins
                contracted = date(2019, 3, 1) + timedelta(days=self.r.randrange(600))
            else:
                span = (AS_OF - FIRST_DAY).days - 120
                contracted = FIRST_DAY + timedelta(days=self.r.randrange(span))
            self.add_partner(name, kind, program, state, contracted)
        cities = sorted({(s[0], c) for s in STATES for c in s[4]})
        named = {p[0] for p in PARTNERS}
        while len(self.partners) < len(PARTNERS) + 150:  # pitched, never signed
            state, city = self.r.choice(cities)
            suffix, kind, program = self.r.choice(PROSPECT_KINDS)
            name = f"{city} {suffix}"
            if name not in named:
                named.add(name)
                self.add_partner(name, kind, program, state, None)

    def add_partner(
        self, name: str, kind: str, program: str, state: str, contracted: date | None
    ) -> None:
        partner = Partner(self.ids["account"].next(), name, kind, program, state, contracted)
        self.partners.append(partner)
        if contracted is not None:
            qualified = contracted - timedelta(days=self.r.randrange(30, 160))
            stage, won, close = "Closed Won", True, contracted
        else:
            qualified = FIRST_DAY + timedelta(days=self.r.randrange((AS_OF - FIRST_DAY).days))
            close = qualified + timedelta(days=self.r.randrange(25, 220))
            stage, won = "Closed Lost", False
            if close > AS_OF:  # still being worked: the expected close date
                stage = self.r.choice(("Proposal", "Negotiation"))
        self.account.add(
            Id=partner.id,
            IsPersonAccount=False,
            **{"RecordType.Name": "Partner Organization"},
            Name=name,
            BillingCity=next(s[4][0] for s in STATES if s[0] == state),
            BillingState=state,
            BillingCountry="United States",
            Partner_Type__c=kind,
            Partner_Program__c=program,
            CreatedDate=self.moment(qualified),
            IsDeleted=False,
        )
        self.opportunity.add(
            Id=self.ids["opportunity"].next(),
            AccountId=partner.id,
            **{"RecordType.Name": "Partnership"},
            Name=f"{name} - partnership",
            Type="New Partner",
            StageName=stage,
            IsWon=won,
            CloseDate=close,
            Amount=float(self.r.randrange(15, 120) * 1000),
            LeadSource=self.pick({"Conference": 35, "Referral": 30, "Outbound": 35}),
            Sales_Channel__c="Partnerships",
            CreatedDate=self.moment(qualified),
        )

    def partner_person(self, partner: Partner) -> tuple[str, str]:
        """The segment and condition of someone a partner enrols."""
        if partner.program == "LEAP":
            if self.r.random() < 0.65:
                return "Memory care", "Alzheimer's or dementia"
            return "Child", "Autism"
        if partner.program in ("Regional Center", "CLTS"):
            segment = "Child" if partner.program == "CLTS" or self.r.random() < 0.6 else "Adult"
            return segment, self.pick({"Autism": 55, "Epilepsy": 30, "Type 1 diabetes": 15})
        if partner.type == "Senior living":
            if self.r.random() < 0.5:
                return "Memory care", "Alzheimer's or dementia"
            return "Senior", self.pick(SEGMENTS["Senior"][2])
        segment = self.pick({name: spec[0] for name, spec in SEGMENTS.items()})
        return segment, self.pick(SEGMENTS[segment][2])

    # --- members ---------------------------------------------------------------------

    def join_days(self) -> list[date]:
        """When members join: growing about 9% a year, with seasonal peaks."""
        days: list[date] = []
        weights: list[float] = []
        day = FIRST_DAY
        while day <= AS_OF:
            years = (day - FIRST_DAY).days / 365.25
            weekday = 0.8 if day.weekday() >= 5 else 1.05
            days.append(day)
            weights.append(1.09**years * SEASON[day.month - 1] * weekday)
            day += timedelta(days=1)
        return sorted(self.r.choices(days, weights=weights, k=self.target_members))

    def make_members(self) -> None:
        state_weights = [s[2] for s in STATES]
        for number, day in enumerate(self.join_days()):
            # How they come to us: directly, through a partner, or buying an ID only.
            route = self.pick({"Direct": 76, "Partner": 12, "Product only": 12})
            partner = None
            if route == "Partner":
                signed = [p for p in self.partners if p.contracted and p.contracted <= day]
                weights = [PROGRAM_WEIGHT[p.program] for p in signed]
                partner = self.r.choices(signed, weights=weights)[0] if signed else None
                route = "Partner" if partner else "Direct"
            if partner is not None:
                segment, condition = self.partner_person(partner)
            else:
                segment = self.pick({name: spec[0] for name, spec in SEGMENTS.items()})
                condition = self.pick(SEGMENTS[segment][2])
            age = self.r.randrange(*SEGMENTS[segment][1])
            birth = date(day.year - age, 1, 1) + timedelta(days=self.r.randrange(365))
            gender = self.r.choices(("Female", "Male", "Non-binary"), weights=(55, 44, 1))[0]
            first = self.r.choice(
                FEMALE if gender == "Female" else MALE if gender == "Male" else FEMALE + MALE
            )
            last = self.r.choice(LAST)
            state = self.r.choices(STATES, weights=state_weights)[0]
            if partner is not None:
                state = next(s for s in STATES if s[0] == partner.state)
            city = self.r.choices(state[4], weights=[2**-i for i in range(len(state[4]))])[0]
            postal = (state[3] + "".join(str(self.r.randrange(10)) for _ in range(5)))[:5]
            web_trend = (day - FIRST_DAY).days / 365.25
            channel = self.pick(
                {
                    "Web": (50 if segment in ("Child", "Adult") else 28) + 3 * web_trend,
                    "Phone": 12 if segment in ("Child", "Adult") else 32,
                    "Pharmacy partner": 16,
                    "Physician referral": 18 if segment in ("Child", "Memory care") else 9,
                    "Retail kiosk": 5,
                }
            )
            if partner is not None:
                channel = "Partner program"
                funding = "Sponsored" if partner.program == "LEAP" else "Partner-funded"
            elif route == "Direct":
                funding = self.pick({"Self-paid": 95.5, "Free": 2, "Sponsored": 2.5})
            else:
                funding = "Self-paid"
            member = Member(
                id=self.ids["account"].next(),
                contact_id=self.ids["contact"].next(),
                joined=self.moment(day),
                segment=segment,
                condition=condition,
                state=state,
                channel=channel,
                route=route,
                partner=partner,
                funding=funding,
                payment_method=self.pick({"Card": 82, "ACH": 10, "PayPal": 8}),
            )
            self.members.append(member)
            domain = self.r.choice(("example.com", "example.net", "example.org"))
            email = f"{first}.{last}{number % 997}@{domain}".lower().replace("'", "")
            self.account.add(
                Id=member.id,
                IsPersonAccount=True,
                **{"RecordType.Name": "Person Account"},
                Name=f"{first} {last}",
                Salutation={"Female": "Ms.", "Male": "Mr."}.get(gender, ""),
                FirstName=first,
                LastName="" if number % 9973 == 17 else last,  # a few broken records
                PersonEmail=email,
                PersonMobilePhone=f"+1 {self.r.randrange(201, 990)}-555-01{self.r.randrange(100):02d}",
                PersonBirthdate=birth,
                PersonContactId=member.contact_id,
                Gender__pc=gender,
                BillingCity=city,
                BillingState=state[0],
                BillingPostalCode=postal,
                BillingCountry="United States",
                Member_Segment__c=segment,
                Primary_Condition__pc=condition,
                Preferred_Channel__c=channel,
                CreatedDate=member.joined,
                IsDeleted=False,
            )

    # --- orders, memberships, donations, cases ----------------------------------------

    def order(
        self,
        member: Member,
        when: datetime,
        kind: str,
        lines: list[tuple[str, int, float]],
        campaign: Campaign | None,
        channel: str,
    ) -> str:
        """An Opportunity of record type Order, with its line items. Lines: code, qty, discount."""
        opportunity_id = self.ids["opportunity"].next()
        won = self.r.random() > (0.025 if channel == "Web" else 0.005)
        day = when.date()
        total = 0.0
        broken = self.r.random() < 0.00004
        for code, quantity, discount in lines:
            unit = self.price(code, day)
            line_total = round(quantity * unit * (1 - discount / 100), 2)
            total += line_total
            returned = self.line_return(code, discount, line_total, day) if won else None
            kind_, reason, refunded = returned or ("", "", None)
            self.line.add(
                Id=self.ids["line"].next(),
                OpportunityId=opportunity_id,
                Product2Id=self.product_ids[code],
                Quantity=quantity,
                UnitPrice="N/A" if broken else unit,
                Discount=discount or "",
                TotalPrice=line_total,
                Returned_Quantity__c=quantity if kind_ in ("Return", "Replacement") else "",
                Return_Type__c=kind_,
                Return_Reason__c=reason,
                Refunded_Amount__c=refunded,
                CreatedDate=when,
            )
        shipping = self.fulfil(member, day, lines) if won else {}
        self.opportunity.add(
            Id=opportunity_id,
            AccountId=member.id,
            **{"RecordType.Name": "Order"},
            Name=f"{kind} - {when:%Y-%m-%d}",
            Type=kind,
            StageName="Closed Won" if won else "Closed Lost",
            IsWon=won,
            CloseDate=day,
            Amount=round(total, 2),
            CampaignId=campaign.id if campaign else "",
            LeadSource=channel if kind in ("New Member", "Product Only") else "",
            Sales_Channel__c=channel,
            CreatedDate=when,
            **shipping,
        )
        if channel == "Phone":
            self.case_for(member, "Order inquiry", when)  # the sales call
        if won:
            self.respond(campaign, member, day)
            member.orders.append(opportunity_id)
            if channel == "Phone" and self.r.random() < 0.06:  # a gift added on the call
                amount = float(self.r.choice((5, 10, 10, 20, 25, 50)))
                self.donation(member, when, amount, "One-time", None, "Phone")
        return opportunity_id

    def line_return(
        self, code: str, discount: float, line_total: float, day: date
    ) -> tuple[str, str, float | None] | None:
        """Whether an ID came back: returned for a refund, replaced, or refunded only."""
        if not code.startswith("ID-") or discount >= 100 or day > AS_OF - timedelta(days=10):
            return None
        titanium = code == "ID-BR-TI" and incident("titanium", day)
        odds = 0.035 * (5 if titanium else 1)
        draw = self.r.random()
        if draw < odds:
            reason = "Wrong size" if titanium and self.r.random() < 0.8 else None
            reason = reason or self.pick(
                {"Wrong size": 50, "Changed mind": 30, "Arrived damaged": 12, "Material allergy": 8}
            )
            return "Return", reason, line_total
        if draw < odds + 0.015:
            reason = self.pick(
                {"Engraving error": 55, "Clasp defect": 30, "Damaged in transit": 15}
            )
            return "Replacement", reason, None
        if draw < odds + 0.023:
            reason = self.pick({"Late delivery": 60, "Price adjustment": 40})
            return "Refund", reason, round(line_total * 0.5, 2)
        return None

    def fulfil(
        self, member: Member, day: date, lines: list[tuple[str, int, float]]
    ) -> dict[str, object]:
        """Promise, engraving review, shipment and delivery of the physical items."""
        if not any(code.startswith(("ID-", "ACC-")) for code, _, _ in lines):
            return {}
        expedited = any(code == "SVC-SHIP" for code, _, _ in lines)
        promised = day + timedelta(days=4 if expedited else 9)
        release = day
        review = ""
        if any(code.startswith("ID-") for code, _, _ in lines) and self.r.random() < 0.035:
            review = self.pick(ENGRAVING_REVIEWS)
            release += timedelta(days=self.r.randrange(1, 4))
        ship = release + timedelta(days=round(self.r.lognormvariate(0.3, 0.6)))
        backordered = self.r.random() < 0.01
        if backordered:
            ship += timedelta(days=self.r.randrange(5, 15))
        transit = 2 if expedited else self.r.randrange(3, 6)
        if incident("carrier", ship, member.state[1]):
            transit += self.r.randrange(2, 7)
        delivered = ship + timedelta(days=transit)
        return {
            "Promised_Date__c": promised,
            "Shipped_Date__c": ship if ship <= AS_OF else None,
            "Delivered_Date__c": delivered if delivered <= AS_OF else None,
            "Backordered__c": backordered,
            "Engraving_Review_Reason__c": review,
        }

    def pick_id(self, member: Member) -> tuple[str, str, str, str, str, float]:
        if member.segment == "Child":
            weights = [3, 10, 40, 1, 1, 6, 2, 6, 1, 0.2, 3, 5, 8, 4]
        else:
            weights = [30, 18, 0.5, 12, 7, 6, 6, 9, 6, 1.5, 9, 9, 2, 5]
        return self.r.choices(ID_PRODUCTS, weights=weights)[0]

    def first_order(self, member: Member, plan: str) -> None:
        when = member.joined
        campaign = (
            self.active_campaign(when.date(), ("Acquisition", "Awareness"), member.channel)
            if member.partner is None and self.r.random() < 0.55
            else None
        )
        discount = self.r.choice((10, 15, 20)) if campaign and self.r.random() < 0.6 else 0
        if campaign and campaign.template.name == "Free ID With Plan Offer":
            discount = 100  # the published offer: the ID is free with a new plan
        lines = [
            (self.pick_id(member)[1], 1, discount),
            (PLANS[plan], 1, 100 if member.funding == "Free" else 0),
            ("SVC-ENG", 1, 0),
        ]
        if member.segment == "Memory care" and self.r.random() < 0.6:
            lines.append(("MEM-WS", 1, 0))
        if self.r.random() < 0.12:
            lines.append(("SVC-SHIP", 1, 0))
        if when.month == 12 and self.r.random() < 0.35:
            lines.append(("ACC-GIFT", 1, 100 if self.r.random() < 0.5 else 0))
        if self.r.random() < 0.08:
            lines.append(("ACC-BAND", self.r.choice((1, 2)), discount % 100))
        self.order(member, when, "New Member", lines, campaign, member.channel)

    def product_only_order(self, member: Member) -> None:
        when = member.joined
        campaign = (
            self.active_campaign(when.date(), ("Acquisition",), member.channel)
            if self.r.random() < 0.4
            else None
        )
        discount = self.r.choice((10, 15, 20)) if campaign and self.r.random() < 0.6 else 0
        lines = [(self.pick_id(member)[1], 1, discount), ("SVC-ENG", 1, 0)]
        if self.r.random() < 0.1:
            lines.append(("SVC-SHIP", 1, 0))
        self.order(member, when, "Product Only", lines, campaign, member.channel)

    def memberships(self, member: Member) -> None:
        plan = self.r.choices(list(PLANS), weights=(40, 42, 18))[0]
        if member.partner is not None:
            plan = "Advantage"
        start = member.joined.date()
        created = member.joined
        if member.route == "Product only":
            self.product_only_order(member)
            if self.r.random() >= 0.16:  # most stay product buyers
                return
            start += timedelta(days=self.r.randrange(20, 365))
            if start > AS_OF:
                return
            created = self.moment(start)
            campaign = (
                self.active_campaign(start, ("Acquisition", "Retention"), "Web")
                if self.r.random() < 0.4
                else None
            )
            channel = self.r.choice(("Web", "Web", "Phone"))
            self.order(member, created, "New Member", [(PLANS[plan], 1, 0)], campaign, channel)
        else:
            self.first_order(member, plan)
        member.plan_start = start
        self_paid = member.funding == "Self-paid"
        auto_renew = self_paid and self.r.random() < (0.55 if member.channel == "Web" else 0.4)
        previous = ""
        route = ""  # how this term came about, when it is a renewal
        term = 0
        while True:
            term += 1
            end = start + timedelta(days=365)
            membership_id = self.ids["membership"].next()
            # Will this term be renewed when it ends?
            chance = PLAN_RENEWAL[plan] + (0.12 if auto_renew else 0) + 0.03 * min(term - 1, 3)
            chance += {"Memory care": 0.08, "Child": 0.05, "Senior": 0.0, "Adult": -0.04}[
                member.segment
            ]
            if start >= date(2024, 6, 1):
                chance += 0.03  # the renewal reminder programme got better
            if member.funding in ("Partner-funded", "Sponsored"):
                chance = 0.86
            elif member.funding == "Free":
                chance = 0.7
            if incident("renewals", end, member.state[1]):
                chance -= 0.1
            cancelled = self.r.random() < 0.03
            cancel_day = start + timedelta(days=self.r.randrange(20, 340)) if cancelled else None
            if cancel_day and cancel_day > AS_OF:
                cancelled, cancel_day = False, None
            renews = not cancelled and self.r.random() < min(chance, 0.95)
            if end > AS_OF:
                status = "Active" if not cancelled else "Cancelled"
            elif cancelled:
                status = "Cancelled"
            else:
                status = "Renewed" if renews else "Expired"
            reason = (
                self.pick(
                    {
                        "Cost": 30,
                        "No longer needed": 20,
                        "Member deceased": 18,
                        "Moved to another service": 14,
                        "Unhappy with service": 8,
                        "Other": 10,
                    }
                )
                if cancelled
                else ""
            )
            fee = 0.0 if member.funding == "Free" else self.price(PLANS[plan], start)
            partner = member.partner
            sponsor = ""
            if member.funding == "Sponsored":
                sponsor = partner.program if partner else "Member Assistance Fund"
            self.membership.add(
                Id=membership_id,
                Name=f"M-{self.ids['membership'].count:07d}",
                Account__c=member.id,
                Plan__c=plan,
                Start_Date__c=start,
                End_Date__c=end,
                Annual_Fee__c=fee,
                Status__c=status,
                Auto_Renew__c=auto_renew,
                Previous_Membership__c=previous,
                Cancellation_Reason__c=reason,
                Cancelled_Date__c=cancel_day,
                Enrollment_Channel__c="Partner" if partner else "Direct",
                Partner_Account__c=partner.id if partner else "",
                Funding_Source__c=member.funding,
                Sponsor_Program__c=sponsor,
                Renewal_Route__c=route,
                CreatedDate=created,
            )
            if cancelled:
                self.case_for(member, "Membership cancellation", self.moment(cancel_day))  # type: ignore[arg-type]
                member.lapsed_on = cancel_day
                break
            if end > AS_OF:
                break
            # Renewal: an upgrade or downgrade sometimes, and an order for the new term.
            next_plan = plan
            if renews and plan == "Basic" and self.r.random() < 0.08:
                next_plan = "Advantage"
            elif renews and plan == "Advantage" and self.r.random() < 0.05:
                next_plan = "Advantage Plus"
            elif renews and plan == "Advantage Plus" and self.r.random() < 0.03:
                next_plan = "Advantage"
            paid: datetime | None = None
            next_start = end
            if self_paid:
                amount = self.price(PLANS[next_plan], end)
                route, paid = self.renewal_payments(
                    member, membership_id, amount, end, auto_renew, renews
                )
            elif member.funding == "Free":
                route = "Automatic"
            else:
                route = "Partner authorization" if partner else "Sponsor renewal"
                if renews and self.r.random() < 0.12:  # the authorization came late
                    next_start = end + timedelta(days=self.r.randrange(5, 60))
            if not renews:
                member.lapsed_on = end
                # Some lapsed members come back after a win-back mailing.
                if self.r.random() < 0.10:
                    back = end + timedelta(days=self.r.randrange(90, 400))
                    if back < AS_OF:
                        member.lapsed_on = None
                        campaign = self.active_campaign(back, ("Retention",), "Web")
                        created = self.moment(back)
                        lines = [(PLANS[plan], 1, 0)]
                        self.order(member, created, "Reactivation", lines, campaign, "Phone")
                        start, previous, route = back, membership_id, ""
                        continue
                break
            if next_start > AS_OF:
                break
            plan = next_plan
            due = min(end - timedelta(days=self.r.randrange(0, 21)), AS_OF)
            created = paid or self.moment(due)
            campaign = (
                self.active_campaign(created.date(), ("Retention",), "Web")
                if self.r.random() < 0.6
                else None
            )
            if partner:
                channel = "Partner program"
            elif route == "MSA-assisted":
                channel = "Phone"
            elif route == "Automatic":
                channel = "Web"
            else:
                channel = self.r.choice(("Web", "Phone", "Phone"))
            lines = [(PLANS[plan], 1, 100 if member.funding == "Free" else 0)]
            if member.segment == "Memory care" and self.r.random() < 0.5:
                lines.append(("MEM-WS", 1, 0))
            if self.r.random() < 0.09:  # a new ID with the renewal
                lines += [(self.pick_id(member)[1], 1, 0), ("SVC-ENG", 1, 0)]
            self.order(member, created, "Renewal", lines, campaign, channel)
            start, previous = next_start, membership_id

    def renewal_payments(
        self,
        member: Member,
        membership_id: str,
        amount: float,
        due: date,
        auto: bool,
        renews: bool,
    ) -> tuple[str, datetime | None]:
        """The payment attempts for one renewal obligation. Returns how the renewal was
        made (empty if it was not) and when it was paid."""
        number = 0

        def attempt(day: date, route: str, ok: bool) -> datetime | None:
            nonlocal number
            if day > AS_OF:
                return None
            number += 1
            when = self.moment(day)
            reason = ""
            if not ok:
                processor = incident("processor", day) and self.r.random() < 0.6
                reason = "Processor error" if processor else self.pick(DECLINES)
            self.payment.add(
                Id=self.ids["payment"].next(),
                Name=f"PAY-{self.ids['payment'].count:08d}",
                Membership__c=membership_id,
                Account__c=member.id,
                Attempt_Number__c=number,
                Attempt_Date__c=when,
                Amount__c=amount,
                Payment_Method__c=member.payment_method,
                Route__c=route,
                Result__c="Approved" if ok else "Declined",
                Decline_Reason__c=reason,
                CreatedDate=when,
            )
            return when

        def call(day: date) -> date:
            if day <= AS_OF:
                self.case_for(member, "Renewal outreach", self.moment(day), membership_id)
            return day

        retries = (3, 7, 14)
        if auto:
            if renews and self.r.random() < (0.66 if incident("processor", due) else 0.87):
                return "Automatic", attempt(due, "Automatic", True)
            attempt(due, "Automatic", False)
            if renews and self.r.random() < 0.64:  # a retry goes through
                tries = self.r.choices((0, 1, 2), weights=(55, 30, 15))[0]
                for days in retries[:tries]:
                    attempt(due + timedelta(days=days), "Automatic retry", False)
                last = due + timedelta(days=retries[tries])
                return "Automatic", attempt(last, "Automatic retry", True)
            for days in retries:
                attempt(due + timedelta(days=days), "Automatic retry", False)
            if renews:  # an agent calls and takes a new card
                day = call(due + timedelta(days=self.r.randrange(15, 28)))
                return "MSA-assisted", attempt(day, "MSA-assisted", True)
            if self.r.random() < 0.5:
                day = call(due + timedelta(days=self.r.randrange(15, 28)))
                if self.r.random() < 0.3:
                    attempt(day, "MSA-assisted", False)
            return "", None
        if renews:
            if self.r.random() < 0.22:
                day = call(due + timedelta(days=self.r.randrange(-10, 20)))
                return "MSA-assisted", attempt(day, "MSA-assisted", True)
            day = due - timedelta(days=self.r.randrange(0, 21))
            if self.r.random() < 0.05:
                attempt(day, "Member-initiated", False)
                day += timedelta(days=1)
            return "Member-initiated", attempt(day, "Member-initiated", True)
        if self.r.random() < 0.35:
            call(due + timedelta(days=self.r.randrange(5, 30)))
        return "", None

    def extra_orders(self, member: Member) -> None:
        """Replacement and additional IDs while the member is active."""
        until = member.lapsed_on or AS_OF
        rate = 0.33 if member.plan_start else 0.18
        day = member.joined.date()
        while True:
            day += timedelta(days=int(self.r.expovariate(rate / 365)) + 30)
            if day >= until:
                return
            kind = self.r.choices(("Additional ID", "Replacement"), weights=(55, 45))[0]
            when = self.moment(day)
            campaign = (
                self.active_campaign(day, ("Acquisition",), "Web")
                if self.r.random() < 0.4
                else None
            )
            discount = self.r.choice((10, 15, 20, 25)) if campaign and self.r.random() < 0.7 else 0
            if kind == "Replacement":
                lines = [(self.r.choice(("ACC-CLASP", "ACC-BAND", "SVC-REENG")), 1, 0)]
                if self.r.random() < 0.5:
                    lines = [(self.r.choice(ID_PRODUCTS)[1], 1, discount), ("SVC-ENG", 1, 0)]
            else:
                lines = [
                    (self.r.choice(ID_PRODUCTS)[1], self.r.choice((1, 1, 1, 2)), discount),
                    ("SVC-ENG", 1, 0),
                ]
                if when.month in (11, 12) and self.r.random() < 0.4:
                    lines.append(("ACC-GIFT", 1, 0))
            channel = self.r.choices(CHANNELS, weights=(62, 22, 8, 2, 6))[0]
            self.order(member, when, kind, lines, campaign, channel)
            if self.r.random() < 0.04 and member.plan_start:
                self.case_for(
                    member,
                    "Shipping issue",
                    self.moment(day + timedelta(days=self.r.randrange(3, 15))),
                )

    def donations(self, member: Member) -> None:
        until = member.lapsed_on or AS_OF
        joined = member.joined.date()
        if member.segment in ("Senior", "Memory care"):  # legacy gifts, routed onward
            for year in range(joined.year, until.year + 1):
                day = date(year, 1, 1) + timedelta(days=self.r.randrange(365))
                if joined <= day < until and self.r.random() < 0.004:
                    self.planned_gift_referral(member, self.moment(day))
        if self.r.random() < 0.025:  # a monthly donor
            day = joined + timedelta(days=self.r.randrange(30, 400))
            amount = float(self.r.choice((5, 10, 10, 15, 20, 25)))
            months = 0
            while day < until and months < 48:
                self.donation(member, self.moment(day), amount, "Monthly", None)
                day = (day.replace(day=1) + timedelta(days=32)).replace(day=min(day.day, 28))
                months += 1
                if self.r.random() < 0.02:
                    break
            return
        for year in range(joined.year, until.year + 1):
            if self.r.random() > 0.11:
                continue
            # Most gifts answer an appeal: Giving Tuesday, year end, spring.
            month = self.r.choices((12, 11, 4, 5, 6, 9), weights=(45, 15, 18, 6, 4, 4))[0]
            day = date(year, month, 1) + timedelta(days=self.r.randrange(28))
            if not (joined <= day < until):
                continue
            campaign = (
                self.active_campaign(day, ("Fundraising",), "Web")
                if self.r.random() < 0.75
                else None
            )
            amount = float(
                self.r.choices(
                    (10, 15, 20, 25, 35, 50, 75, 100, 150, 250, 500, 1000),
                    weights=(6, 5, 12, 16, 9, 18, 7, 12, 4, 4, 2, 1),
                )[0]
            )
            gift = "Tribute" if self.r.random() < 0.05 else "One-time"
            self.donation(member, self.moment(day), amount, gift, campaign)

    def donation(
        self,
        member: Member,
        when: datetime,
        amount: float,
        gift: str,
        campaign: Campaign | None,
        channel: str = "Web",
    ) -> None:
        if when.date() > AS_OF:
            return
        self.opportunity.add(
            Id=self.ids["opportunity"].next(),
            AccountId=member.id,
            **{"RecordType.Name": "Donation"},
            Name=f"{gift} gift - {when:%Y-%m-%d}",
            Type="",
            StageName="Closed Won",
            IsWon=True,
            CloseDate=when.date(),
            Amount=amount,
            CampaignId=campaign.id if campaign else "",
            LeadSource="",
            Sales_Channel__c=channel,
            Gift_Type__c=gift,
            CreatedDate=when,
        )
        self.respond(campaign, member, when.date())

    def planned_gift_referral(self, member: Member, when: datetime) -> None:
        """A member who mentions a legacy gift, referred to the philanthropy team."""
        self.opportunity.add(
            Id=self.ids["opportunity"].next(),
            AccountId=member.id,
            **{"RecordType.Name": "Planned Gift"},
            Name=f"Planned gift referral - {when:%Y-%m-%d}",
            Type="Referral",
            StageName="Referred",
            IsWon=False,
            CloseDate=when.date(),
            Amount=0.0,
            LeadSource=self.pick(
                {"Member service call": 45, "Mailing": 25, "Event": 15, "Website": 15}
            ),
            Sales_Channel__c="Philanthropy",
            Gift_Type__c=self.pick({"Bequest": 70, "Beneficiary designation": 30}),
            CreatedDate=when,
        )

    def case_for(self, member: Member, kind: str, when: datetime, membership_id: str = "") -> None:
        if when.date() > AS_OF:
            return
        origins, priority, median, bias = CASE_TYPES[kind]
        if kind == "Billing question" and self.r.random() < 0.3:
            priority = "High"
        origin = self.pick(origins)
        day = when.date()
        region = member.state[1]
        emergency = kind in EMERGENCY_TYPES
        outbound = kind == "Renewal outreach"
        live_call = origin == "Phone" and not outbound
        # How long the caller waited, and whether they hung up first.
        answer: int | None = None
        abandoned = False
        if live_call:
            slow = 2.4 if emergency and incident("answering", day, region) else 1.0
            typical = (8 if emergency else 50) * slow
            answer = max(1, round(typical * math.exp(self.r.gauss(0, 0.65))))
            abandoned = self.r.random() < (0.012 if emergency else 0.045) * slow**1.6
        hours = median * math.exp(self.r.gauss(0, 0.9))
        closed = when + timedelta(hours=hours)
        escalated = not abandoned and self.r.random() < (
            0.10 if kind in ("Billing question", "Shipping issue") else 0.02
        )
        if escalated:
            closed += timedelta(hours=self.r.uniform(12, 96))
        if abandoned:
            closed = when + timedelta(seconds=answer or 1)
        is_closed = closed.date() < AS_OF
        status = (
            "Closed"
            if is_closed
            else self.r.choice(("New", "Working", "Escalated" if escalated else "Working"))
        )
        csat = ""
        if is_closed and not abandoned and not outbound and self.r.random() < 0.35:
            slow_close = math.log(max((closed - when).total_seconds() / 3600, 0.1) / median)
            score = 4.2 + bias - 0.35 * slow_close - (0.8 if escalated else 0)
            csat = str(max(1, min(5, round(score + self.r.gauss(0, 0.7)))))
        handled = origin == "Phone" and not abandoned
        handle = None
        if handled:
            typical_minutes = {"Emergency call": 7, "Wandering incident": 22, "Renewal outreach": 5}
            handle = round(typical_minutes.get(kind, 9) * math.exp(self.r.gauss(0, 0.45)), 1)
        fcr = None
        if not emergency and not outbound and not abandoned:
            odds = {"Billing question": 0.62, "Shipping issue": 0.55}.get(kind, 0.8)
            fcr = not escalated and self.r.random() < odds
        qa = None
        if handled and not emergency and self.r.random() < 0.12:
            qa = max(40, min(100, round(self.r.gauss(86, 7))))
        handoff = None
        reviewed = defect = False
        if emergency and not abandoned:
            slow = 1.6 if incident("answering", day, region) else 1.0
            handoff = round(70 * slow * math.exp(self.r.gauss(0, 0.5)))
            reviewed = self.r.random() < 0.3
            defect = reviewed and self.r.random() < 0.006
        eligible = (
            live_call
            and not emergency
            and not abandoned
            and kind not in ("Membership cancellation", "Billing question")
            and self.r.random() < 0.65
        )
        asks = 0.48 + 0.025 * (day.year - FIRST_DAY.year)
        if incident("solicitation", day, region):
            asks = 0.28
        case_id = self.ids["case"].next()
        self.case.add(
            Id=case_id,
            CaseNumber=f"{self.ids['case'].count:08d}",
            AccountId=member.id,
            Type=kind,
            Origin=origin,
            Priority=priority,
            Status=status,
            IsEscalated=escalated,
            CreatedDate=when,
            ClosedDate=closed if is_closed else None,
            CSAT_Score__c=csat,
            Direction__c="Outbound" if outbound else "Inbound",
            Answer_Seconds__c=answer,
            Abandoned__c=abandoned,
            Handle_Minutes__c=handle,
            First_Contact_Resolution__c=fcr,
            QA_Score__c=qa,
            Info_Handoff_Seconds__c=handoff,
            QA_Reviewed__c=reviewed,
            Critical_Defect__c=defect,
            Solicitation_Eligible__c=eligible,
            Donation_Solicited__c=eligible and self.r.random() < asks,
            Related_Membership__c=membership_id,
        )

    def cases(self, member: Member) -> None:
        if member.plan_start is None:
            return  # service is for plan holders
        until = member.lapsed_on or AS_OF
        emergency = {"Senior": 0.05, "Adult": 0.02, "Child": 0.03, "Memory care": 0.14}[
            member.segment
        ]
        yearly = {
            "Emergency call": emergency,
            "Health record update": 0.35,
            "Billing question": 0.08,
        }
        if member.segment == "Memory care":
            yearly["Wandering incident"] = 0.18
        if member.segment in ("Memory care", "Child"):
            yearly["Caregiver contact update"] = 0.2
        start = member.plan_start
        for kind, rate in yearly.items():
            day = start
            while True:
                day += timedelta(days=int(self.r.expovariate(rate / 365)) + 1)
                if day >= until:
                    break
                self.case_for(member, kind, self.moment(day))

    # --- campaign lists ----------------------------------------------------------------

    def campaign_list(self, campaign: Campaign, responses: dict[str, date]) -> None:
        """Who one campaign reached. Responses (contact -> day) come from orders and gifts."""
        share = campaign.template.target_share
        known = bisect.bisect_right(self.joined_days, campaign.start)
        current = [
            m for m in self.members[:known] if not m.lapsed_on or m.lapsed_on > campaign.start
        ]
        reached: list[Member] = []
        if share > 0:
            reached = self.r.sample(current, int(len(current) * share))
        elif share == -1:  # renewal reminders: members whose term ends this quarter
            reached = [m for m in current if self.r.random() < 0.25]
        elif share == -2:  # win-back: members who lapsed before the mailing
            lapsed = [
                m for m in self.members[:known] if m.lapsed_on and m.lapsed_on < campaign.start
            ]
            reached = self.r.sample(lapsed, min(len(lapsed), 6000))
        email = campaign.template.type == "Email"
        runs = max(1, (min(campaign.end, AS_OF) - campaign.start).days)
        for member in reached:
            responded = responses.pop(member.contact_id, None)
            if responded is None and self.r.random() < 0.006:
                responded = campaign.start + timedelta(days=self.r.randrange(runs))
            if responded:
                status = "Responded"
            elif email:
                status = self.r.choices(
                    ("Sent", "Opened", "Clicked", "Unsubscribed"), weights=(57.6, 34, 8, 0.4)
                )[0]
            else:
                status = "Sent"
            self.add_campaign_member(campaign, member.contact_id, status, responded)
        # Responders the list did not include: ads, partners, referrals.
        for contact_id, day in sorted(responses.items()):
            self.add_campaign_member(campaign, contact_id, "Responded", day)

    def add_campaign_member(
        self, campaign: Campaign, contact_id: str, status: str, responded: date | None
    ) -> None:
        created = self.moment(min(campaign.start, responded or campaign.start))
        self.campaign_member.add(
            Id=self.ids["campaign_member"].next(),
            CampaignId=campaign.id,
            ContactId=contact_id,
            Status=status,
            HasResponded=responded is not None,
            FirstRespondedDate=responded,
            CreatedDate=created,
        )

    # --- everything ----------------------------------------------------------------------

    def run(self) -> list[Export]:
        self.make_products()
        self.make_campaigns()
        self.make_partners()
        self.make_members()
        for member in self.members:
            self.memberships(member)
            self.extra_orders(member)
            self.donations(member)
            self.cases(member)
        by_campaign: dict[str, dict[str, date]] = {}
        for (campaign_id, contact_id), day in self.responses.items():
            by_campaign.setdefault(campaign_id, {})[contact_id] = day
        self.joined_days = [m.joined.date() for m in self.members]
        for campaign in self.campaigns:
            if campaign.start <= AS_OF:
                self.campaign_list(campaign, by_campaign.get(campaign.id, {}))
        return [
            self.account,
            self.product,
            self.campaign,
            self.opportunity,
            self.line,
            self.membership,
            self.case,
            self.campaign_member,
            self.payment,
        ]


def files(exports: Sequence[Export]) -> Iterator[tuple[str, bytes]]:
    for export in exports:
        yield f"salesforce/{export.name}/{export.name}_{AS_OF.isoformat()}.csv", export.csv_bytes()


def main(argv: list[str]) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--members", type=int, default=60_000)
    parser.add_argument("--seed", type=int, default=7)
    parser.add_argument("--out", type=Path, help="write the files here instead of uploading")
    args = parser.parse_args(argv)

    exports = Generator(args.members, args.seed).run()
    total = 0
    for export in exports:
        total += len(export.rows)
        print(f"{export.name:<22}{len(export.rows):>10,} rows")
    print(f"{'total':<22}{total:>10,} rows")
    for path, data in files(exports):
        if args.out:
            target = args.out / path
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_bytes(data)
            print(f"wrote {target} ({len(data):,} bytes)")
        else:
            import landing  # the dev stack's landing helper, next to this script

            landing.put(data, path)
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
