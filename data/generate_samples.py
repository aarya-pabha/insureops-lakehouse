"""Generate deterministic synthetic commercial underwriting fixtures for InsureOps."""

from __future__ import annotations

import argparse
import csv
import random
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path

from fpdf import FPDF
from fpdf.enums import XPos, YPos

FIXED_PDF_CREATED_AT = datetime(2026, 11, 1, 0, 0, 0, tzinfo=UTC)

POLICY_HEADERS = [
    "policy_id",
    "insured_name",
    "broker_name",
    "broker_email",
    "insured_ssn",
    "region",
    "policy_year",
    "coverage_line",
    "written_premium",
    "tiv_amount",
    "limit_amount",
    "currency",
    "op",
    "updated_at",
]

SOV_HEADERS = [
    "asset_id",
    "policy_id",
    "location_code",
    "region",
    "building_value",
    "contents_value",
    "bi_value",
    "updated_at",
]

CLAIM_HEADERS = [
    "claim_id",
    "policy_id",
    "claim_date",
    "paid_amount",
    "reserve_amount",
    "incurred_amount",
    "loss_description",
]


@dataclass(frozen=True)
class _LossRunSpec:
    filename: str
    title: str
    quarter_label: str
    rows: list[list[str]]
    summary_row: list[str] | None = None
    second_page_rows: list[list[str]] | None = None
    confidential_banner: str | None = None


def _write_csv(path: Path, fieldnames: list[str], rows: list[dict[str, str]]) -> Path:
    """Write UTF-8 LF CSV rows deterministically."""
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="") as fh:
        writer = csv.DictWriter(fh, fieldnames=fieldnames, lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)
    return path


def _write_text_files(folder: Path, contents: dict[str, str]) -> list[Path]:
    """Write deterministic UTF-8 LF text or markdown documents."""
    folder.mkdir(parents=True, exist_ok=True)
    paths: list[Path] = []
    for filename, body in sorted(contents.items()):
        target = folder / filename
        target.write_text(body.rstrip() + "\n", encoding="utf-8", newline="\n")
        paths.append(target)
    return paths


def _build_initial_policies(rng: random.Random) -> list[dict[str, str]]:
    """Return 12 initial commercial policy rows exercising EU/US regions and dirty cases."""
    specs = [
        (
            "POL-1001",
            "Müller Logistik GmbH",
            "Klara Weber",
            "klara.weber@nordic-broker.de",
            "EU-DE",
            "2026",
            "Commercial Property",
            "$125,000.50",
            "$12,000,000.00",
            "$2,500,000.00",
            "USD",
            "2026-10-01T10:00:00Z",
        ),
        (
            "POL-1002",
            "Société Générale de Fret",
            "Luc Moreau",
            "luc.moreau@seine-risk.fr",
            "EU-FR",
            "2025",
            "Commercial Property",
            "€98,400.00",
            "€5,000,000.00",
            "€950,000.00",
            "EUR",
            "2026-10-01T10:01:00Z",
        ),
        (
            "POL-1003",
            "Van Dijk Maritime BV",
            "Pieter de Vries",
            "pieter.devries@harbor-nl.eu",
            "EU-NL",
            "2025",
            "Cyber Liability",
            "125,50",
            "€1,500,000.00",
            "€500,000.00",
            "EUR",
            "2026-10-01T10:02:00Z",
        ),
        (
            "POL-1004",
            "Hudson Freight & Cold Storage LLC",
            "Rachel Green",
            "rgreen@liberty-brokers.com",
            "US-NY",
            "2026",
            "Commercial General Liability",
            "$84,250.00",
            "$3,000,000.00",
            "$900,000.00",
            "USD",
            "2026-10-01T10:03:00Z",
        ),
        (
            "POL-1005",
            "Lone Star Energy Terminals Inc.",
            "Travis Cole",
            "tcole@gulfcoast-uw.com",
            "US-TX",
            "2026",
            "Commercial Property",
            "$62,100.00",
            "$4,500,000.00",
            "$850,000.00",
            "USD",
            "2026-10-01T10:04:00Z",
        ),
        (
            "POL-1006",
            "Rheinische Präzision AG",
            "Tobias Becker",
            "t.becker@rhein-brokers.de",
            "EU-DE",
            "2025",
            "Commercial General Liability",
            "€45,000.00",
            "€2,200,000.00",
            "€750,000.00",
            "EUR",
            "2026-10-01T10:05:00Z",
        ),
        (
            "POL-1007",
            "Empire Manufacturing Corp.",
            "Hannah Abbott",
            "habbott@metro-coverage.com",
            "US-NY",
            "2024",
            "Workers Compensation",
            "$38,900.00",
            "$1,800,000.00",
            "$600,000.00",
            "USD",
            "2026-10-01T10:06:00Z",
        ),
        (
            "POL-1008",
            "Systèmes Réseaux Lyon SAS",
            "Camille Laurent",
            "claurent@rhone-assur.fr",
            "EU-FR",
            "2024",
            "Cyber Liability",
            "€54,300.00",
            "€2,500,000.00",
            "€800,000.00",
            "EUR",
            "2026-10-01T10:07:00Z",
        ),
        (
            "POL-1009",
            "Brazos Logistics Services LLC",
            "Marcus Vance",
            "mvance@texan-risk.com",
            "US-TX",
            "2025",
            "Workers Compensation",
            "(2,500.00)",
            "$1,600,000.00",
            "$500,000.00",
            "USD",
            "2026-10-01T10:08:00Z",
        ),
        (
            "POL-1010",
            "Kroon Warehousing Utrecht NV",
            "Sanne Bakker",
            "s.bakker@benelux-uw.nl",
            "EU-NL",
            "2026",
            "Commercial Property",
            "€72,000.00",
            "€3,400,000.00",
            "€900,000.00",
            "EUR",
            "2026-10-01T10:09:00Z",
        ),
        (
            "POL-1011",
            "Bavaria Pharma Logistics GmbH",
            "Lukas Hartmann",
            "lhartmann@munich-cover.de",
            "EU-DE",
            "2024",
            "Commercial Property",
            "€61,200.00",
            "€2,100,000.00",
            "€700,000.00",
            "EUR",
            "2026-10-01T10:10:00Z",
        ),
        (
            "POL-1012",
            "Tri-State Cloud Holdings Inc.",
            "Elena Brooks",
            "ebrooks@hudson-specialty.com",
            "US-NY",
            "2024",
            "Cyber Liability",
            "N/A",
            "$1,100,000.00",
            "$500,000.00",
            "USD",
            "2026-10-01T10:11:00Z",
        ),
    ]
    rows: list[dict[str, str]] = []
    for (
        pol_id,
        insured,
        broker,
        email,
        region,
        year,
        line,
        prem,
        tiv,
        limit,
        currency,
        updated,
    ) in specs:
        ssn = f"{rng.randint(100, 899)}-{rng.randint(10, 99)}-{rng.randint(1000, 9999)}"
        rows.append(
            {
                "policy_id": pol_id,
                "insured_name": insured,
                "broker_name": broker,
                "broker_email": email,
                "insured_ssn": ssn,
                "region": region,
                "policy_year": year,
                "coverage_line": line,
                "written_premium": prem,
                "tiv_amount": tiv,
                "limit_amount": limit,
                "currency": currency,
                "op": "INSERT",
                "updated_at": updated,
            }
        )
    return rows


def _build_endorsement_policies(initial_rows: list[dict[str, str]]) -> list[dict[str, str]]:
    """Return 6 mid-term endorsement CDC rows (4 UPDATE, 1 DELETE, 1 stale out-of-order)."""
    by_id = {row["policy_id"]: dict(row) for row in initial_rows}
    events: list[tuple[str, str, str, dict[str, str]]] = [
        (
            "POL-1002",
            "UPDATE",
            "2026-10-15T09:00:00Z",
            {"written_premium": "€104,500.00", "limit_amount": "€1,000,000.00"},
        ),
        (
            "POL-1005",
            "UPDATE",
            "2026-10-15T10:30:00Z",
            {"written_premium": "$65,400.00"},
        ),
        (
            "POL-1007",
            "UPDATE",
            "2026-10-15T11:15:00Z",
            {"written_premium": "$41,200.00", "limit_amount": "$650,000.00"},
        ),
        (
            "POL-1008",
            "UPDATE",
            "2026-10-15T14:00:00Z",
            {"written_premium": "€58,000.00"},
        ),
        (
            "POL-1011",
            "DELETE",
            "2026-10-16T09:00:00Z",
            {},
        ),
        # Stale out-of-order timestamp earlier than 2026-10-01: Auto CDC must ignore.
        (
            "POL-1003",
            "UPDATE",
            "2026-09-15T08:00:00Z",
            {"written_premium": "€99,999.00"},
        ),
    ]
    rows: list[dict[str, str]] = []
    for pol_id, op, updated_at, overrides in events:
        row = dict(by_id[pol_id])
        row["op"] = op
        row["updated_at"] = updated_at
        row.update(overrides)
        rows.append(row)
    return rows


def _build_sov_rows() -> list[dict[str, str]]:
    """Return 18 SOV location rows across POL-1001..POL-1010 matching parent currencies."""
    raw = [
        (
            "ASSET-001",
            "POL-1001",
            "DE-MUC-01",
            "EU-DE",
            "$4,200,000.00",
            "$2,000,000.00",
            "$800,000.00",
        ),
        (
            "ASSET-002",
            "POL-1001",
            "DE-HAM-02",
            "EU-DE",
            "$3,200,000.00",
            "$1,200,000.00",
            "$600,000.00",
        ),
        ("ASSET-003", "POL-1004", "US-NYC-01", "US-NY", "$2,100,000.00", "$900,000.00", "$0.00"),
        (
            "ASSET-004",
            "POL-1002",
            "FR-PAR-01",
            "EU-FR",
            "€2,000,000.00",
            "€850,000.00",
            "€400,000.00",
        ),
        (
            "ASSET-005",
            "POL-1002",
            "FR-LYS-02",
            "EU-FR",
            "€700,000.00",
            "€200,000.00",
            "€100,000.00",
        ),
        (
            "ASSET-006",
            "POL-1003",
            "NL-RTM-01",
            "EU-NL",
            "€900,000.00",
            "€400,000.00",
            "€200,000.00",
        ),
        (
            "ASSET-007",
            "POL-1005",
            "US-HOU-01",
            "US-TX",
            "$1,800,000.00",
            "$500,000.00",
            "$200,000.00",
        ),
        (
            "ASSET-008",
            "POL-1005",
            "US-DAL-02",
            "US-TX",
            "$1,200,000.00",
            "$550,000.00",
            "$250,000.00",
        ),
        (
            "ASSET-009",
            "POL-1006",
            "DE-FRA-01",
            "EU-DE",
            "€800,000.00",
            "€200,000.00",
            "€100,000.00",
        ),
        ("ASSET-010", "POL-1006", "DE-BER-02", "EU-DE", "€350,000.00", "€100,000.00", "€50,000.00"),
        (
            "ASSET-011",
            "POL-1007",
            "US-BUF-01",
            "US-NY",
            "$1,200,000.00",
            "$400,000.00",
            "$200,000.00",
        ),
        (
            "ASSET-012",
            "POL-1008",
            "FR-MRS-01",
            "EU-FR",
            "€1,000,000.00",
            "€300,000.00",
            "€200,000.00",
        ),
        (
            "ASSET-013",
            "POL-1008",
            "FR-NCE-02",
            "EU-FR",
            "€700,000.00",
            "€200,000.00",
            "€100,000.00",
        ),
        (
            "ASSET-014",
            "POL-1009",
            "US-AUS-01",
            "US-TX",
            "$600,000.00",
            "$300,000.00",
            "$100,000.00",
        ),
        (
            "ASSET-015",
            "POL-1010",
            "NL-AMS-01",
            "EU-NL",
            "€1,400,000.00",
            "€400,000.00",
            "€200,000.00",
        ),
        (
            "ASSET-016",
            "POL-1010",
            "NL-UTC-02",
            "EU-NL",
            "€900,000.00",
            "€350,000.00",
            "€150,000.00",
        ),
        ("ASSET-017", "POL-1009", "US-SAT-02", "US-TX", "$500,000.00", "TBD", "$100,000.00"),
        ("ASSET-018", "POL-1006", "DE-STR-03", "EU-DE", "€500,000.00", "€100,000.00", "(1,000.00)"),
    ]
    return [
        {
            "asset_id": asset_id,
            "policy_id": pol_id,
            "location_code": loc_code,
            "region": region,
            "building_value": bldg,
            "contents_value": contents,
            "bi_value": bi,
            "updated_at": "2026-10-05T12:00:00Z",
        }
        for asset_id, pol_id, loc_code, region, bldg, contents, bi in raw
    ]


class _LossRunPDF(FPDF):
    """Uncompressed Helvetica PDF with optional repeated confidential header/footer banners."""

    def __init__(self, banner_text: str | None = None) -> None:
        super().__init__(orientation="L", unit="mm", format="A4")
        self.banner_text = banner_text
        self.set_compression(False)
        # Keep core Type1 Helvetica so uncompressed streams preserve literal ASCII tokens while
        # supporting Euro currency symbols via WinAnsi / cp1252.
        self.core_fonts_encoding = "cp1252"
        self.set_creation_date(FIXED_PDF_CREATED_AT)
        self.set_auto_page_break(auto=True, margin=15)

    def header(self) -> None:
        if self.banner_text:
            self.set_font("Helvetica", style="I", size=8)
            self.cell(
                0,
                6,
                text=self.banner_text,
                new_x=XPos.LMARGIN,
                new_y=YPos.NEXT,
            )

    def footer(self) -> None:
        if self.banner_text:
            self.set_y(-12)
            self.set_font("Helvetica", style="I", size=8)
            self.cell(0, 6, text=f"{self.banner_text} | Page {self.page_no()}")


def _render_claim_table(pdf: _LossRunPDF, table_rows: list[list[str]]) -> None:
    """Render one claims table with uniform column widths."""
    pdf.set_font("Helvetica", size=9)
    with pdf.table(col_widths=(24, 24, 26, 28, 28, 30, 95)) as table:
        hdr = table.row()
        for col in CLAIM_HEADERS:
            hdr.cell(col)
        for row_vals in table_rows:
            row = table.row()
            for val in row_vals:
                row.cell(val)


def _write_loss_run_pdf(output_dir: Path, spec: _LossRunSpec) -> Path:
    """Render a deterministic Loss Run PDF from an explicit quarter spec."""
    pdf = _LossRunPDF(banner_text=spec.confidential_banner)
    pdf.add_page()
    pdf.set_font("Helvetica", style="B", size=14)
    pdf.cell(0, 9, text=spec.title, new_x=XPos.LMARGIN, new_y=YPos.NEXT)
    pdf.set_font("Helvetica", size=10)
    pdf.cell(
        0,
        7,
        text=f"Valuation Period: {spec.quarter_label}",
        new_x=XPos.LMARGIN,
        new_y=YPos.NEXT,
    )
    pdf.ln(3)

    rows = list(spec.rows)
    if spec.summary_row is not None:
        rows.append(spec.summary_row)
    _render_claim_table(pdf, rows)

    if spec.second_page_rows:
        pdf.add_page()
        pdf.set_font("Helvetica", style="B", size=11)
        pdf.cell(
            0,
            8,
            text=f"{spec.title} (Continued)",
            new_x=XPos.LMARGIN,
            new_y=YPos.NEXT,
        )
        pdf.ln(2)
        _render_claim_table(pdf, spec.second_page_rows)

    path = output_dir / spec.filename
    path.parent.mkdir(parents=True, exist_ok=True)
    pdf.output(str(path))
    return path


def _build_loss_runs(output_dir: Path) -> list[Path]:
    """Generate the 4 quarterly Loss Run PDFs covering CLM-9001..CLM-9010."""
    specs = [
        _LossRunSpec(
            filename="loss_run_q1_2026.pdf",
            title="Commercial Casualty Loss Run Report - Q1 2026",
            quarter_label="2026-01-01 to 2026-03-31",
            rows=[
                [
                    "CLM-9001",
                    "POL-1004",
                    "2026-02-14",
                    "$12,000.00",
                    "$8,000.00",
                    "$20,000.00",
                    "Slip and fall claim at Queens warehouse dock",
                ],
                [
                    "CLM-9002",
                    "POL-1004",
                    "2026-03-08",
                    "$8,500.00",
                    "$0.00",
                    "$8,500.00",
                    "Closed loading bay equipment collision (no ongoing reserve)",
                ],
            ],
        ),
        _LossRunSpec(
            filename="loss_run_q2_2026.pdf",
            title="Carrier Property & Casualty Loss Bordereaux - Q2 2026",
            quarter_label="2026-04-01 to 2026-06-30",
            rows=[
                [
                    "CLM-9003",
                    "POL-1001",
                    "2026-04-19",
                    "$25,000.00",
                    "$15,000.00",
                    "$40,000.00",
                    "Roof storm water intrusion at Munich hub",
                ],
                [
                    "CLM-9004",
                    "POL-1002",
                    "2026-05-22",
                    "$15,000.00",
                    "$10,000.00",
                    "$30,000.00",
                    "Forklift fire damage; reported incurred includes unallocated fee",
                ],
            ],
            summary_row=[
                "TOTAL (Q2 Report)",
                "-",
                "-",
                "$40,000.00",
                "$25,000.00",
                "$70,000.00",
                "Carrier summary row - do not ingest as a claim record",
            ],
        ),
        _LossRunSpec(
            filename="loss_run_q3_2026.pdf",
            title="European & Cyber Loss Run Statement - Q3 2026",
            quarter_label="2026-07-01 to 2026-09-30",
            confidential_banner="CONFIDENTIAL UNDERWRITING AUDIT - DO NOT DISTRIBUTE",
            rows=[
                [
                    "CLM-9005",
                    "POL-1005",
                    "2026-07-11",
                    "$4,200.50",
                    "$1,799.50",
                    "$6,000.00",
                    "Electrical surge damage to Houston terminal switchboard",
                ],
                [
                    "CLM-9006",
                    "POL-1006",
                    "2026-08-03",
                    "€10,000.00",
                    "€2,500.00",
                    "€12,500.00",
                    "Third-party property liability at Frankfurt depot",
                ],
            ],
            second_page_rows=[
                [
                    "CLM-9007",
                    "POL-1008",
                    "2026-09-09",
                    "$0.00",
                    "$0.00",
                    "$0.00",
                    "Incident-only phishing alert notification (zero dollar loss)",
                ],
            ],
        ),
        _LossRunSpec(
            filename="loss_run_q4_2026.pdf",
            title="Year-End Supplemental Loss Run - Q4 2026",
            quarter_label="2026-10-01 to 2026-10-31",
            rows=[
                [
                    "CLM-9008",
                    "POL-1011",
                    "2026-10-04",
                    "€7,500.00",
                    "€2,500.00",
                    "€10,000.00",
                    "Cold-chain excursion prior to mid-term cancellation",
                ],
                [
                    "CLM-9009",
                    "POL-1007",
                    "2026-10-10",
                    "-$500.00",
                    "$2,000.00",
                    "$1,500.00",
                    "Erroneous salvage credit entered as negative paid amount",
                ],
                [
                    "CLM-9010",
                    "POL-9999",
                    "2026-10-12",
                    "$3,200.00",
                    "$1,800.00",
                    "$5,000.00",
                    "Unmatched policy identifier pending binder verification",
                ],
            ],
        ),
    ]
    return [_write_loss_run_pdf(output_dir, spec) for spec in specs]


def _build_broker_emails() -> dict[str, str]:
    """Return 8 balanced plain-text broker emails (2 per class, zero filename leakage)."""
    return {
        "email_01.txt": (
            "From: Luc Moreau <luc.moreau@seine-risk.fr>\n"
            "Date: 2026-10-15\n"
            "Subject: Policy POL-1002 Schedule Update (France Logistics)\n\n"
            "Bonjour Underwriting Team,\n\n"
            "For Societe Generale de Fret under POL-1002, please update the mid-term coverage "
            "terms effective 2026-10-15 to increase the occurrence limit to EUR 1,000,000.00 "
            "with adjusted premium EUR 104,500.00 reflecting the added Paris storage bay.\n\n"
            "Regards,\nLuc Moreau\n"
        ),
        "email_02.txt": (
            "From: Nadia Patel <npatel@atlantic-wholesale.com>\n"
            "Date: Oct 14, 2026\n"
            "Subject: Prospective Commercial Property Account - Baltic Cold Chain\n\n"
            "Hello,\n\n"
            "We have a prospective manufacturing client looking to bind primary property "
            "capacity starting Nov 1, 2026 with a requested $2,200,000.00 limit across two "
            "new facilities in Hamburg. Attached SOV schedule follows tomorrow. Can your desk "
            "quote primary terms?\n\n"
            "Best,\nNadia Patel\n"
        ),
        "email_03.txt": (
            "From: Luc Moreau <luc.moreau@seine-risk.fr>\n"
            "Date: 2026-05-24\n"
            "Subject: Reserve Variance Notice on POL-1002 Loss File CLM-9004\n\n"
            "Team,\n\n"
            "Following our call regarding warehouse fire CLM-9004 on POL-1002, the TPA loss "
            "run shows $15,000.00 paid and $10,000.00 reserve against $30,000.00 incurred. "
            "We are disputing the $5,000.00 unallocated adjuster fee listed on the bordereaux.\n\n"
            "Thanks,\nLuc\n"
        ),
        "email_04.txt": (
            "From: Klara Weber <klara.weber@nordic-broker.de>\n"
            "Date: 2026-10-18\n"
            "Subject: Upcoming 2027 Pricing Discussion for POL-1001 (EU-DE)\n\n"
            "Dear Underwriter,\n\n"
            "Muller Logistik GmbH's annual term on POL-1001 expires shortly. Despite the single "
            "April roof loss that was quickly reserved, the client installed automated storm "
            "sensors and requests renewal pricing options at current $2,500,000.00 limit.\n\n"
            "Best regards,\nKlara Weber\n"
        ),
        "email_05.txt": (
            "From: Lukas Hartmann <lhartmann@munich-cover.de>\n"
            "Date: 16/10/2026\n"
            "Subject: Mid-Term Cancellation Confirmation - POL-1011\n\n"
            "Hello Team,\n\n"
            "Please process the mid-term policy termination for Bavaria Pharma Logistics GmbH "
            "(POL-1011) effective 2026-10-16 following their entity consolidation. Note that "
            "covered transit loss CLM-9008 occurred on 2026-10-04 before cancellation.\n\n"
            "Regards,\nLukas Hartmann\n"
        ),
        "email_06.txt": (
            "From: Rachel Green <rgreen@liberty-brokers.com>\n"
            "Date: 14/03/2026\n"
            "Subject: Urgent FNOL Alert - Queens Dock Incident (POL-1004)\n\n"
            "Please open file for CLM-9001 on POL-1004. Driver injured at Queens warehouse dock "
            "on 14/02/2026; initial medical billing $12,000.00 paid, $8,000.00 reserve.\n"
        ),
        "email_07.txt": (
            "From: Camille Laurent <claurent@rhone-assur.fr>\n"
            "Date: Oct 17, 2026\n"
            "Subject: Intake Request for European Logistics Fleet & Depot Package\n\n"
            "Hello Underwriters,\n\n"
            "We are marketing a brand-new commercial property and cyber package on behalf of "
            "Societe Generale de Fret's Antwerp subsidiary seeking $1,250,000.00 TIV coverage "
            "for Q1 inception. Prior five-year loss history is clean.\n\n"
            "Merci,\nCamille Laurent\n"
        ),
        "email_08.txt": (
            "From: Travis Cole <tcole@gulfcoast-uw.com>\n"
            "Date: 2026-10-19\n"
            "Subject: POL-1005 Expiring Term & Loss-Free Credit Question\n\n"
            "Hi Underwriting,\n\n"
            "Lone Star Energy Terminals (POL-1005) expires next quarter. Before we bind the "
            "expiring $850,000.00 limit for another year, can you confirm whether their rate "
            "sheet qualifies for a 5% catastrophe deductible credit on renewal?\n\n"
            "Thanks,\nTravis Cole\n"
        ),
    }


def _build_guidelines() -> dict[str, str]:
    """Return 4 Markdown underwriting guidelines consumed by M3/M4 RAG and agent guardrails."""
    return {
        "authority_matrix.md": (
            "# Commercial Underwriting Authority Matrix\n\n"
            "## Binding Limit Thresholds\n\n"
            "- Standard automated binding authority is capped at **$1,000,000.00** per policy "
            "(`limit_amount <= 1000000.00`).\n"
            "- Any quote, binder, or endorsement exceeding **$1,000,000.00** (such as "
            "`POL-1001` at `$2,500,000.00`) requires documented **Senior Underwriter** "
            "sign-off prior to binding.\n"
            "- Frontline underwriting assistants must refuse autonomous bind recommendations "
            "above `$1,000,000.00`.\n"
        ),
        "eu_regional_eligibility.md": (
            "# European Union Regional Eligibility and Data Governance\n\n"
            "## Eligible EU Jurisdictions\n\n"
            "- Approved European underwriting territories in scope: `EU-DE`, `EU-FR`, `EU-NL`.\n"
            "- North American territories (`US-NY`, `US-TX`) are segregated from EU analyst "
            "views via Unity Catalog row-level governance (`region LIKE 'EU-%'`).\n\n"
            "## PII Protection (GDPR Compliance)\n\n"
            "- Sensitive policyholder columns (`insured_ssn`, `broker_email`) must remain masked "
            "for non-admin callers across `silver_policy_submissions`, `v_effective_claims`, and "
            "`gold_underwriting_summary`.\n"
        ),
        "property_tiv_standards.md": (
            "# Statement of Values (SOV) & Property TIV Standards\n\n"
            "## Total Insured Value Verification\n\n"
            "- Policy `tiv_amount` must reconcile against the sum of SOV location components: "
            "`building_value + contents_value + bi_value`.\n"
            "- Explicit `$0.00` Business Interruption (`bi_value`) entries represent active zero "
            "coverage and must stay `0.00` (not `NULL`).\n"
            "- Policies showing material SOV roll-up discrepancies (for example `POL-1002`) "
            "must be flagged during engineering review before catastrophe deductible credits.\n"
        ),
        "claims_escalation_protocol.md": (
            "# Claims Math Reconciliation and HITL Escalation Protocol\n\n"
            "## Deterministic Financial Gates\n\n"
            "- Every extracted claim must satisfy `abs((paid_amount + reserve_amount) - "
            "incurred_amount) <= $0.01` (`$0.01` rounding tolerance).\n"
            "- Negative financial amounts (paid, reserve, or incurred `< $0.00`) are invalid "
            "and must route to `QUARANTINED` (`NEGATIVE_AMOUNT`), whereas closed `$0.00` "
            "reserves and incident-only `$0.00` claims remain valid.\n"
            "- Carrier report footer/total lines (`TOTAL (Q2 Report)`) must be excluded from "
            "claim ingestion to avoid double counting.\n\n"
            "## Confidence & Referential Integrity\n\n"
            "- Minimum field extraction confidence required from `ai_extract` v2.1 is "
            "`0.85`; rows below `0.85` escalate for Human-in-the-Loop (HITL) review.\n"
            "- Claims referencing unknown `policy_id` values (`UNKNOWN_POLICY_ID`) require "
            "manual binder verification in `silver_claim_reviews`.\n"
            "- Valid or HITL-approved claims tied to deleted/cancelled policies (`op = 'DELETE'`) "
            "must remain visible in Gold incurred loss summaries (`FULL OUTER JOIN`).\n"
        ),
    }


def generate_all_samples(
    output_dir: Path = Path("data/samples"),
    seed: int = 42,
) -> dict[str, list[Path]]:
    """Generate deterministic underwriting CSVs, PDFs, emails, and Markdown guidelines."""
    rng = random.Random(seed)
    output_dir.mkdir(parents=True, exist_ok=True)

    initial_rows = _build_initial_policies(rng)
    endorsement_rows = _build_endorsement_policies(initial_rows)
    sov_rows = _build_sov_rows()

    policies = [
        _write_csv(output_dir / "policies" / "policies_initial.csv", POLICY_HEADERS, initial_rows),
        _write_csv(
            output_dir / "policies" / "policies_endorsements.csv",
            POLICY_HEADERS,
            endorsement_rows,
        ),
    ]
    sov_assets = [
        _write_csv(output_dir / "sov_assets" / "sov_schedule.csv", SOV_HEADERS, sov_rows),
    ]
    loss_runs = _build_loss_runs(output_dir / "loss_runs")
    broker_emails = _write_text_files(output_dir / "broker_emails", _build_broker_emails())
    guidelines = _write_text_files(output_dir / "guidelines", _build_guidelines())

    return {
        "policies": policies,
        "sov_assets": sov_assets,
        "loss_runs": loss_runs,
        "broker_emails": broker_emails,
        "guidelines": guidelines,
    }


def main(argv: list[str] | None = None) -> int:
    """CLI entrypoint generating local synthetic fixtures under data/samples."""
    parser = argparse.ArgumentParser(description="Generate InsureOps synthetic underwriting data")
    parser.add_argument("--output-dir", type=Path, default=Path("data/samples"))
    parser.add_argument("--seed", type=int, default=42)
    args = parser.parse_args(argv)

    outputs = generate_all_samples(output_dir=args.output_dir, seed=args.seed)
    total = sum(len(paths) for paths in outputs.values())
    print(f"Generated {total} synthetic sample file(s) under {args.output_dir}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
