"""Offline PySpark 4.x unit tests for Milestone 3 reconciliation and Gold SQL logic."""

from __future__ import annotations

import re
import sys
from datetime import UTC, date, datetime
from decimal import Decimal
from pathlib import Path

import pytest
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DateType,
    DecimalType,
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from src.jobs.python.reconcile_claims import (
    SILVER_CLAIMS_COLUMNS,
    _quote_ident,
    add_policy_claim_windows,
    build_policy_binder_lookup,
    classify_claim_records,
    deduplicate_claims,
    filter_non_claim_rows,
    parse_args,
    reconcile_claims_job,
)

REPO_ROOT = Path(__file__).resolve().parents[1]
MONEY_TYPE = DecimalType(12, 2)

RAW_CLAIM_SCHEMA = StructType(
    [
        StructField("claim_id", StringType(), True),
        StructField("policy_id", StringType(), True),
        StructField("claim_date", StringType(), True),
        StructField("paid_amount", StringType(), True),
        StructField("reserve_amount", StringType(), True),
        StructField("incurred_amount", StringType(), True),
        StructField("loss_description", StringType(), True),
        StructField("min_confidence", DoubleType(), True),
        StructField("citation_ids", StringType(), True),
        StructField("citations_json", StringType(), True),
        StructField("source_path", StringType(), False),
        StructField("claim_pos", IntegerType(), True),
        StructField("extracted_at", TimestampType(), False),
    ]
)


def _ts(day: int, hour: int = 10) -> datetime:
    return datetime(2026, 10, day, hour, 0, tzinfo=UTC)


def test_filter_non_claim_rows_preserves_dash_policy_drops_summary(
    spark_session: SparkSession,
) -> None:
    """Drop carrier TOTAL footers and null claim_ids while retaining dash policy_id claims."""
    ts = _ts(20)
    rows = [
        (
            " CLM-9001\u00a0",
            " POL-1004 ",
            "2026-02-14",
            "$10.00",
            "$0.00",
            "$10.00",
            "ok",
            0.95,
            "[]",
            "[]",
            "/a.pdf",
            0,
            ts,
        ),
        (
            "CLM-9011",
            "-",
            "2026-03-01",
            "$10.00",
            "$0.00",
            "$10.00",
            "missing pol",
            0.95,
            "[]",
            "[]",
            "/a.pdf",
            1,
            ts,
        ),
        (
            "TOTAL (Q2 Report)",
            "-",
            "-",
            "$40,000.00",
            "$25,000.00",
            "$70,000.00",
            "summary",
            0.95,
            "[]",
            "[]",
            "/a.pdf",
            2,
            ts,
        ),
        (
            "Grand Total",
            "-",
            "-",
            "$40,000.00",
            "$25,000.00",
            "$70,000.00",
            "summary",
            0.95,
            "[]",
            "[]",
            "/a.pdf",
            3,
            ts,
        ),
        (
            "SUBTOTAL",
            "-",
            "-",
            "$40,000.00",
            "$25,000.00",
            "$70,000.00",
            "summary",
            0.95,
            "[]",
            "[]",
            "/a.pdf",
            4,
            ts,
        ),
        (
            "   \t\u00a0",
            "POL-1001",
            "2026-03-01",
            "$10.00",
            "$0.00",
            "$10.00",
            "blank",
            0.95,
            "[]",
            "[]",
            "/a.pdf",
            5,
            ts,
        ),
        (
            None,
            "POL-1001",
            "2026-03-01",
            "$10.00",
            "$0.00",
            "$10.00",
            "null",
            0.95,
            "[]",
            "[]",
            "/a.pdf",
            6,
            ts,
        ),
    ]
    df = spark_session.createDataFrame(rows, schema=RAW_CLAIM_SCHEMA)
    filtered = {row["claim_id"]: row["policy_id"] for row in filter_non_claim_rows(df).collect()}
    assert filtered == {"CLM-9001": "POL-1004", "CLM-9011": "-"}


def test_classify_claim_records_tolerance_currency_and_temporal_binders(
    spark_session: SparkSession,
) -> None:
    """Enforce DECIMAL(12, 2) tolerance, priority ordering, ISO codes, and SCD2 cutoff dates."""
    ts = _ts(20)

    active_schema = StructType(
        [
            StructField("policy_id", StringType(), False),
            StructField("region", StringType(), True),
        ]
    )
    active_df = spark_session.createDataFrame(
        [
            ("POL-1001", "EU-DE"),
            ("POL-1002", "EU-FR"),
            ("POL-1006", "EU-DE"),
            ("POL-1007", "US-NY"),
            ("POL-1008", "EU-FR"),
        ],
        schema=active_schema,
    )
    history_schema = StructType(
        [
            StructField("policy_id", StringType(), False),
            StructField("region", StringType(), True),
            StructField("__START_AT", TimestampType(), False),
            StructField("__END_AT", TimestampType(), True),
        ]
    )
    history_df = spark_session.createDataFrame(
        [
            ("POL-1001", "EU-DE", _ts(1), None),
            ("POL-1011", "EU-DE", _ts(1), _ts(10)),
            ("POL-1011", "EU-DE", _ts(10), _ts(16)),
            # 01:00 UTC shifts to 2026-10-15 locally in America/New_York unless converted to UTC
            ("POL-1012-TZ", "EU-FR", _ts(1), datetime(2026, 10, 16, 1, 0, tzinfo=UTC)),
            # Inactive history row lacking __END_AT must be treated as UNKNOWN_POLICY_ID
            ("POL-1013-NULL-END", "US-TX", _ts(1), None),
        ],
        schema=history_schema,
    )
    binders_df = build_policy_binder_lookup(active_df, history_df)

    rows = [
        # $0.00 incident claim -> VALID
        (
            "CLM-ZERO",
            "POL-1008",
            "2026-09-09",
            "$0.00",
            "$0.00",
            "$0.00",
            "zero",
            0.95,
            "[]",
            "[]",
            "/p.pdf",
            0,
            ts,
        ),
        # $0.01 delta -> VALID (within tolerance)
        (
            "CLM-TOL-OK",
            "POL-1001",
            "2026-04-19",
            "$10.00",
            "$5.00",
            "$15.01",
            "ok",
            0.90,
            "[]",
            "[]",
            "/p.pdf",
            1,
            ts,
        ),
        # $0.02 delta -> MATH_RECONCILIATION_MISMATCH
        (
            "CLM-TOL-BAD",
            "POL-1001",
            "2026-04-19",
            "$10.00",
            "$5.00",
            "$15.02",
            "bad",
            0.90,
            "[]",
            "[]",
            "/p.pdf",
            2,
            ts,
        ),
        # CLM-9004 fixture mismatch
        (
            "CLM-9004",
            "POL-1002",
            "2026-05-22",
            "$15,000.00",
            "$10,000.00",
            "$30,000.00",
            "fire",
            0.95,
            "[]",
            "[]",
            "/p.pdf",
            3,
            ts,
        ),
        # CLM-9009 negative paid beats valid arithmetic
        (
            "CLM-9009",
            "POL-1007",
            "2026-10-10",
            "-$500.00",
            "$2,000.00",
            "$1,500.00",
            "neg",
            0.95,
            "[]",
            "[]",
            "/p.pdf",
            4,
            ts,
        ),
        # ISO currency prefix EUR -> VALID
        (
            "CLM-EUR",
            "POL-1006",
            "2026-08-03",
            "EUR 7,500.00",
            "EUR 2,500.00",
            "EUR 10,000.00",
            "iso",
            0.92,
            "[]",
            "[]",
            "/p.pdf",
            5,
            ts,
        ),
        # Malformed N/A -> NULL_OR_MALFORMED_AMOUNT (beats negative + unknown policy + low conf)
        (
            "CLM-PRIO-NULL",
            "POL-9999",
            "2026-10-10",
            "N/A",
            "-$10.00",
            "$100.00",
            "prio",
            0.20,
            "[]",
            "[]",
            "/p.pdf",
            6,
            ts,
        ),
        # Low confidence: below threshold, None, and NaN
        (
            "CLM-CONF-LOW",
            "POL-1001",
            "2026-05-01",
            "$100.00",
            "$0.00",
            "$100.00",
            "low",
            0.84,
            "[]",
            "[]",
            "/p.pdf",
            7,
            ts,
        ),
        (
            "CLM-CONF-NONE",
            "POL-1001",
            "2026-05-01",
            "$100.00",
            "$0.00",
            "$100.00",
            "none",
            None,
            "[]",
            "[]",
            "/p.pdf",
            8,
            ts,
        ),
        (
            "CLM-CONF-NAN",
            "POL-1001",
            "2026-05-01",
            "$100.00",
            "$0.00",
            "$100.00",
            "nan",
            float("nan"),
            "[]",
            "[]",
            "/p.pdf",
            9,
            ts,
        ),
        # Unknown policy POL-9999
        (
            "CLM-9010",
            "POL-9999",
            "2026-10-12",
            "$3,200.00",
            "$1,800.00",
            "$5,000.00",
            "unk",
            0.95,
            "[]",
            "[]",
            "/p.pdf",
            10,
            ts,
        ),
        # Cancelled SCD2 POL-1011: pre-cancellation passes, post-cancellation & null date quarantine
        (
            "CLM-9008",
            "POL-1011",
            "2026-10-04",
            "€7,500.00",
            "€2,500.00",
            "€10,000.00",
            "pre",
            0.95,
            "[]",
            "[]",
            "/p.pdf",
            11,
            ts,
        ),
        (
            "CLM-POST-CANCEL",
            "POL-1011",
            "2026-10-20",
            "€500.00",
            "€500.00",
            "€1,000.00",
            "post",
            0.95,
            "[]",
            "[]",
            "/p.pdf",
            12,
            ts,
        ),
        (
            "CLM-NULL-DATE-CANCEL",
            "POL-1011",
            "bad-date",
            "€500.00",
            "€500.00",
            "€1,000.00",
            "nodate",
            0.95,
            "[]",
            "[]",
            "/p.pdf",
            13,
            ts,
        ),
        # Priority check: math mismatch beats low confidence & unknown policy
        (
            "CLM-PRIO-MATH",
            "POL-9999",
            "2026-10-12",
            "$10.00",
            "$10.00",
            "$50.00",
            "prio",
            0.40,
            "[]",
            "[]",
            "/p.pdf",
            14,
            ts,
        ),
        # Tight ISO spacing (no space between EUR and digits) -> VALID
        (
            "CLM-EUR-TIGHT",
            "POL-1006",
            "2026-08-03",
            "EUR7,500.00",
            "EUR2,500.00",
            "EUR10,000.00",
            "tight iso",
            0.95,
            "[]",
            "[]",
            "/p.pdf",
            15,
            ts,
        ),
        # Same-UTC-day claim on 01:00 UTC cancelled policy -> VALID in any local timezone
        (
            "CLM-TZ-SAME-DAY",
            "POL-1012-TZ",
            "2026-10-16",
            "€1,000.00",
            "€500.00",
            "€1,500.00",
            "tz cutoff",
            0.95,
            "[]",
            "[]",
            "/p.pdf",
            16,
            ts,
        ),
        # Closed binder with NULL __END_AT -> UNKNOWN_POLICY_ID (fail closed)
        (
            "CLM-NULL-END",
            "POL-1013-NULL-END",
            "2026-10-04",
            "$100.00",
            "$0.00",
            "$100.00",
            "null end",
            0.95,
            "[]",
            "[]",
            "/p.pdf",
            17,
            ts,
        ),
    ]
    raw_df = spark_session.createDataFrame(rows, schema=RAW_CLAIM_SCHEMA)
    classified = classify_claim_records(raw_df, binders_df)

    assert "is_active" not in classified.columns
    assert "policy_end_date" not in classified.columns
    assert {"extracted_at", "source_path", "claim_pos"}.issubset(classified.columns)

    by_id = {row["claim_id"]: row for row in classified.collect()}
    assert (by_id["CLM-ZERO"]["validation_status"], by_id["CLM-ZERO"]["quarantine_reason"]) == (
        "VALID",
        None,
    )
    assert (by_id["CLM-TOL-OK"]["validation_status"], by_id["CLM-TOL-OK"]["quarantine_reason"]) == (
        "VALID",
        None,
    )
    assert by_id["CLM-TOL-BAD"]["quarantine_reason"] == "MATH_RECONCILIATION_MISMATCH"
    assert by_id["CLM-9004"]["quarantine_reason"] == "MATH_RECONCILIATION_MISMATCH"
    assert by_id["CLM-9009"]["quarantine_reason"] == "NEGATIVE_AMOUNT"
    assert by_id["CLM-EUR"]["validation_status"] == "VALID"
    assert by_id["CLM-EUR"]["incurred_amount"] == Decimal("10000.00")
    assert by_id["CLM-PRIO-NULL"]["quarantine_reason"] == "NULL_OR_MALFORMED_AMOUNT"
    assert by_id["CLM-CONF-LOW"]["quarantine_reason"] == "LOW_EXTRACTION_CONFIDENCE"
    assert by_id["CLM-CONF-NONE"]["quarantine_reason"] == "LOW_EXTRACTION_CONFIDENCE"
    assert by_id["CLM-CONF-NAN"]["quarantine_reason"] == "LOW_EXTRACTION_CONFIDENCE"
    assert (by_id["CLM-9010"]["quarantine_reason"], by_id["CLM-9010"]["region"]) == (
        "UNKNOWN_POLICY_ID",
        "UNKNOWN",
    )
    assert (by_id["CLM-9008"]["validation_status"], by_id["CLM-9008"]["region"]) == (
        "VALID",
        "EU-DE",
    )
    assert by_id["CLM-POST-CANCEL"]["quarantine_reason"] == "UNKNOWN_POLICY_ID"
    assert by_id["CLM-NULL-DATE-CANCEL"]["quarantine_reason"] == "UNKNOWN_POLICY_ID"
    assert by_id["CLM-PRIO-MATH"]["quarantine_reason"] == "MATH_RECONCILIATION_MISMATCH"
    assert by_id["CLM-EUR-TIGHT"]["validation_status"] == "VALID"
    assert by_id["CLM-EUR-TIGHT"]["incurred_amount"] == Decimal("10000.00")
    assert (by_id["CLM-TZ-SAME-DAY"]["validation_status"], by_id["CLM-TZ-SAME-DAY"]["region"]) == (
        "VALID",
        "EU-FR",
    )
    assert by_id["CLM-NULL-END"]["quarantine_reason"] == "UNKNOWN_POLICY_ID"


def test_deduplicate_and_window_claims_valid_only(spark_session: SparkSession) -> None:
    """Keep latest extraction per claim_id and isolate Window metrics to VALID non-null policies."""
    schema = StructType(
        [
            StructField("claim_id", StringType(), False),
            StructField("policy_id", StringType(), True),
            StructField("claim_date", DateType(), True),
            StructField("incurred_amount", MONEY_TYPE, True),
            StructField("validation_status", StringType(), False),
            StructField("source_path", StringType(), False),
            StructField("claim_pos", IntegerType(), True),
            StructField("extracted_at", TimestampType(), False),
        ]
    )
    rows = [
        # Older duplicate of CLM-9001 should be dropped by deduplicate_claims
        (
            "CLM-9001",
            "POL-1004",
            date(2026, 2, 14),
            Decimal("99999.00"),
            "VALID",
            "/q1_old.pdf",
            0,
            _ts(10),
        ),
        (
            "CLM-9001",
            "POL-1004",
            date(2026, 2, 14),
            Decimal("20000.00"),
            "VALID",
            "/q1_new.pdf",
            0,
            _ts(20),
        ),
        (
            "CLM-9002",
            "POL-1004",
            date(2026, 3, 8),
            Decimal("8500.00"),
            "VALID",
            "/q1_new.pdf",
            1,
            _ts(20),
        ),
        # Same-date tiebreaker test verifying ROWS BETWEEN (not RANGE)
        (
            "CLM-TIE-A",
            "POL-1005",
            date(2026, 7, 11),
            Decimal("1000.00"),
            "VALID",
            "/q3.pdf",
            0,
            _ts(20),
        ),
        (
            "CLM-TIE-B",
            "POL-1005",
            date(2026, 7, 11),
            Decimal("2500.00"),
            "VALID",
            "/q3.pdf",
            1,
            _ts(20),
        ),
        # Quarantined claim on POL-1004 must NOT distort POL-1004 running totals
        (
            "CLM-BAD",
            "POL-1004",
            date(2026, 2, 20),
            Decimal("50000.00"),
            "QUARANTINED",
            "/q1_new.pdf",
            2,
            _ts(20),
        ),
        # Valid status with NULL policy_id must also stay NULL on windows
        (
            "CLM-NULL-POL",
            None,
            date(2026, 2, 20),
            Decimal("100.00"),
            "VALID",
            "/q1_new.pdf",
            3,
            _ts(20),
        ),
    ]
    df = spark_session.createDataFrame(rows, schema=schema)
    windowed = add_policy_claim_windows(deduplicate_claims(df))

    dtypes = {field.name: field.dataType for field in windowed.schema.fields}
    assert dtypes["policy_claim_seq"] == IntegerType()
    assert dtypes["policy_claim_count"] == LongType()
    assert dtypes["cumulative_policy_incurred"] == MONEY_TYPE

    by_id = {row["claim_id"]: row for row in windowed.collect()}
    assert len(by_id) == 6
    assert (
        by_id["CLM-9001"]["policy_claim_seq"],
        by_id["CLM-9001"]["policy_claim_count"],
        by_id["CLM-9001"]["cumulative_policy_incurred"],
    ) == (1, 2, Decimal("20000.00"))
    assert (
        by_id["CLM-9002"]["policy_claim_seq"],
        by_id["CLM-9002"]["policy_claim_count"],
        by_id["CLM-9002"]["cumulative_policy_incurred"],
    ) == (2, 2, Decimal("28500.00"))
    assert by_id["CLM-TIE-A"]["cumulative_policy_incurred"] == Decimal("1000.00")
    assert by_id["CLM-TIE-B"]["cumulative_policy_incurred"] == Decimal("3500.00")
    assert (
        by_id["CLM-BAD"]["policy_claim_seq"],
        by_id["CLM-BAD"]["policy_claim_count"],
        by_id["CLM-BAD"]["cumulative_policy_incurred"],
    ) == (None, None, None)
    assert (
        by_id["CLM-NULL-POL"]["policy_claim_seq"],
        by_id["CLM-NULL-POL"]["policy_claim_count"],
        by_id["CLM-NULL-POL"]["cumulative_policy_incurred"],
    ) == (None, None, None)


def test_gold_sql_effective_claims_and_summary_logic(spark_session: SparkSession) -> None:
    """Execute v_effective_claims and Gold summary SQL from 03_build_gold_summary.sql."""
    sql_text = (REPO_ROOT / "src" / "jobs" / "sql" / "03_build_gold_summary.sql").read_text(
        encoding="utf-8"
    )
    view_match = re.search(
        r"CREATE OR REPLACE VIEW v_effective_claims AS\s*(.+?);", sql_text, re.DOTALL
    )
    gold_match = re.search(
        r"INSERT OVERWRITE gold_underwriting_summary\s+(.+?);",
        sql_text,
        re.DOTALL,
    )
    assert "CREATE TABLE IF NOT EXISTS gold_underwriting_summary" in sql_text
    assert view_match is not None and gold_match is not None

    ts1, ts2 = _ts(20), _ts(21)
    claims_schema = StructType(
        [
            StructField("claim_id", StringType(), False),
            StructField("policy_id", StringType(), True),
            StructField("region", StringType(), True),
            StructField("claim_date", DateType(), True),
            StructField("paid_amount", MONEY_TYPE, True),
            StructField("reserve_amount", MONEY_TYPE, True),
            StructField("incurred_amount", MONEY_TYPE, True),
            StructField("loss_description", StringType(), True),
            StructField("validation_status", StringType(), False),
            StructField("quarantine_reason", StringType(), True),
            StructField("min_confidence", DoubleType(), True),
            StructField("citation_ids", StringType(), True),
            StructField("citations_json", StringType(), True),
            StructField("source_path", StringType(), False),
            StructField("source_extracted_at", TimestampType(), False),
            StructField("policy_claim_seq", IntegerType(), True),
            StructField("policy_claim_count", LongType(), True),
            StructField("cumulative_policy_incurred", MONEY_TYPE, True),
            StructField("reconciled_at", TimestampType(), False),
        ]
    )
    spark_session.createDataFrame(
        [
            (
                "CLM-9001",
                "POL-1004",
                "US-NY",
                date(2026, 2, 14),
                Decimal("12000.00"),
                Decimal("8000.00"),
                Decimal("20000.00"),
                "slip",
                "VALID",
                None,
                0.95,
                "[]",
                "[]",
                "/q1.pdf",
                ts1,
                1,
                2,
                Decimal("20000.00"),
                ts1,
            ),
            (
                "CLM-9002",
                "POL-1004",
                "US-NY",
                date(2026, 3, 8),
                Decimal("8500.00"),
                Decimal("0.00"),
                Decimal("8500.00"),
                "dock",
                "VALID",
                None,
                0.95,
                "[]",
                "[]",
                "/q1.pdf",
                ts1,
                2,
                2,
                Decimal("28500.00"),
                ts1,
            ),
            (
                "CLM-9004",
                "POL-1002",
                "EU-FR",
                date(2026, 5, 22),
                Decimal("15000.00"),
                Decimal("10000.00"),
                Decimal("30000.00"),
                "fire",
                "QUARANTINED",
                "MATH_RECONCILIATION_MISMATCH",
                0.95,
                "[]",
                "[]",
                "/q2.pdf",
                ts1,
                None,
                None,
                None,
                ts1,
            ),
            (
                "CLM-9007",
                "POL-1008",
                "EU-FR",
                date(2026, 9, 9),
                Decimal("0.00"),
                Decimal("0.00"),
                Decimal("0.00"),
                "zero",
                "VALID",
                None,
                0.95,
                "[]",
                "[]",
                "/q3.pdf",
                ts1,
                1,
                1,
                Decimal("0.00"),
                ts1,
            ),
            (
                "CLM-9008",
                "POL-1011",
                "EU-DE",
                date(2026, 10, 4),
                Decimal("7500.00"),
                Decimal("2500.00"),
                Decimal("10000.00"),
                "cold",
                "VALID",
                None,
                0.95,
                "[]",
                "[]",
                "/q4.pdf",
                ts1,
                1,
                1,
                Decimal("10000.00"),
                ts1,
            ),
            (
                "CLM-9009",
                "POL-1007",
                "US-NY",
                date(2026, 10, 10),
                Decimal("-500.00"),
                Decimal("2000.00"),
                Decimal("1500.00"),
                "neg",
                "QUARANTINED",
                "NEGATIVE_AMOUNT",
                0.95,
                "[]",
                "[]",
                "/q4.pdf",
                ts1,
                None,
                None,
                None,
                ts1,
            ),
            (
                "CLM-9010",
                "POL-9999",
                "UNKNOWN",
                date(2026, 10, 12),
                Decimal("3200.00"),
                Decimal("1800.00"),
                Decimal("5000.00"),
                "unk",
                "QUARANTINED",
                "UNKNOWN_POLICY_ID",
                0.95,
                "[]",
                "[]",
                "/q4.pdf",
                ts1,
                None,
                None,
                None,
                ts1,
            ),
            # Newer extraction (ts2) whose older ts1 review must be ignored
            (
                "CLM-9012",
                "POL-1006",
                "EU-DE",
                date(2026, 10, 15),
                Decimal("-100.00"),
                Decimal("1100.00"),
                Decimal("1000.00"),
                "stale review test",
                "QUARANTINED",
                "NEGATIVE_AMOUNT",
                0.95,
                "[]",
                "[]",
                "/q4_v2.pdf",
                ts2,
                None,
                None,
                None,
                ts2,
            ),
        ],
        schema=claims_schema,
    ).createOrReplaceTempView("silver_claims")

    reviews_schema = StructType(
        [
            StructField("review_id", StringType(), False),
            StructField("claim_id", StringType(), False),
            StructField("decision", StringType(), False),
            StructField("override_paid", MONEY_TYPE, True),
            StructField("override_reserve", MONEY_TYPE, True),
            StructField("override_incurred", MONEY_TYPE, True),
            StructField("reviewer_principal", StringType(), False),
            StructField("rationale", StringType(), True),
            StructField("reviewed_at", TimestampType(), False),
        ]
    )
    spark_session.createDataFrame(
        [
            ("REV-1", "CLM-9004", "APPROVE", None, None, None, "u@test", "superseded", ts1),
            (
                "REV-2",
                "CLM-9004",
                "OVERRIDE_VALUES",
                Decimal("15000.00"),
                Decimal("10000.00"),
                Decimal("25000.00"),
                "u@test",
                "corrected",
                ts2,
            ),
            ("REV-3", "CLM-9009", "REJECT", None, None, None, "u@test", "invalid", ts1),
            ("REV-4", "CLM-9010", "APPROVE", None, None, None, "u@test", "approved orphan", ts1),
            # Stale review (ts1) earlier than CLM-9012's ts2 source_extracted_at
            ("REV-5", "CLM-9012", "APPROVE", None, None, None, "u@test", "stale ok", ts1),
        ],
        schema=reviews_schema,
    ).createOrReplaceTempView("silver_claim_reviews")

    pol_schema = StructType(
        [
            StructField("policy_id", StringType(), False),
            StructField("region", StringType(), False),
            StructField("policy_year", IntegerType(), False),
            StructField("coverage_line", StringType(), False),
            StructField("currency", StringType(), False),
            StructField("written_premium", MONEY_TYPE, False),
            StructField("tiv_amount", MONEY_TYPE, False),
        ]
    )
    spark_session.createDataFrame(
        [
            (
                "POL-1002",
                "EU-FR",
                2025,
                "Commercial Property",
                "EUR",
                Decimal("104500.00"),
                Decimal("5000000.00"),
            ),
            (
                "POL-1004",
                "US-NY",
                2026,
                "Commercial General Liability",
                "USD",
                Decimal("84250.00"),
                Decimal("3000000.00"),
            ),
            (
                "POL-1006",
                "EU-DE",
                2025,
                "Commercial General Liability",
                "EUR",
                Decimal("45000.00"),
                Decimal("2200000.00"),
            ),
            (
                "POL-1007",
                "US-NY",
                2024,
                "Workers Compensation",
                "USD",
                Decimal("41200.00"),
                Decimal("1800000.00"),
            ),
            (
                "POL-1008",
                "EU-FR",
                2024,
                "Cyber Liability",
                "EUR",
                Decimal("58000.00"),
                Decimal("2500000.00"),
            ),
        ],
        schema=pol_schema,
    ).createOrReplaceTempView("silver_policy_submissions")

    hist_schema = StructType(
        [
            *pol_schema.fields,
            StructField("__START_AT", TimestampType(), False),
            StructField("__END_AT", TimestampType(), True),
        ]
    )
    spark_session.createDataFrame(
        [
            (
                "POL-1011",
                "EU-DE",
                2024,
                "Commercial Property",
                "EUR",
                Decimal("61200.00"),
                Decimal("2100000.00"),
                _ts(1),
                _ts(16),
            ),
        ],
        schema=hist_schema,
    ).createOrReplaceTempView("silver_policy_history")

    sov_schema = StructType(
        [
            StructField("asset_id", StringType(), False),
            StructField("policy_id", StringType(), False),
            StructField("building_value", MONEY_TYPE, True),
            StructField("contents_value", MONEY_TYPE, True),
            StructField("bi_value", MONEY_TYPE, True),
        ]
    )
    spark_session.createDataFrame(
        [
            # Multi-SOV on POL-1004 (which also has 2 claims -> tests non-fanout)
            ("ASSET-003", "POL-1004", Decimal("2100000.00"), Decimal("900000.00"), Decimal("0.00")),
            (
                "ASSET-004",
                "POL-1004",
                Decimal("500000.00"),
                Decimal("250000.00"),
                Decimal("50000.00"),
            ),
            # ASSET-017 (dropped POL-1009, null contents) + ASSET-018 (POL-1006, null bi_value)
            ("ASSET-017", "POL-1009", Decimal("500000.00"), None, Decimal("100000.00")),
            ("ASSET-018", "POL-1006", Decimal("500000.00"), Decimal("100000.00"), None),
        ],
        schema=sov_schema,
    ).createOrReplaceTempView("silver_sov_assets")

    spark_session.sql(view_match.group(1)).createOrReplaceTempView("v_effective_claims")
    eff_rows = {
        row["claim_id"]: row
        for row in spark_session.sql("SELECT * FROM v_effective_claims").collect()
    }
    assert eff_rows["CLM-9004"]["effective_status"] == "OVERRIDDEN"
    assert eff_rows["CLM-9004"]["effective_incurred_amount"] == Decimal("25000.00")
    assert eff_rows["CLM-9009"]["effective_status"] == "REJECTED"
    assert eff_rows["CLM-9010"]["effective_status"] == "APPROVED"
    assert eff_rows["CLM-9012"]["effective_status"] == "QUARANTINED"
    assert eff_rows["CLM-9012"]["review_id"] is None

    gold_rows = {row["policy_id"]: row for row in spark_session.sql(gold_match.group(1)).collect()}
    assert "POL-1009" not in gold_rows
    assert gold_rows["POL-1004"]["sov_total_insured"] == Decimal("3800000.00")
    assert gold_rows["POL-1004"]["total_incurred"] == Decimal("28500.00")
    assert gold_rows["POL-1004"]["claim_count"] == 2
    assert gold_rows["POL-1006"]["sov_total_insured"] == Decimal("600000.00")
    assert gold_rows["POL-1006"]["claim_count"] == 0
    assert gold_rows["POL-1006"]["total_incurred"] == Decimal("0.00")
    assert gold_rows["POL-1002"]["total_incurred"] == Decimal("25000.00")
    assert gold_rows["POL-1007"]["total_incurred"] == Decimal("0.00")
    assert gold_rows["POL-1008"]["claim_count"] == 1
    assert gold_rows["POL-1008"]["total_incurred"] == Decimal("0.00")
    assert gold_rows["POL-1011"]["region"] == "EU-DE"
    assert gold_rows["POL-1011"]["policy_year"] == 2024
    assert gold_rows["POL-1011"]["policy_status"] == "CANCELLED"
    assert gold_rows["POL-1011"]["total_incurred"] == Decimal("10000.00")
    assert gold_rows["POL-9999"]["policy_status"] == "ORPHAN_CLAIM"


def test_cli_argument_validation(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify CLI defaults, bounds validation, SQL identifier guards, and __file__-less import."""
    parsed = parse_args(["--catalog", "insureops_dev", "--schema", "underwriting"])
    assert parsed.catalog == "insureops_dev"
    assert parsed.schema == "underwriting"
    assert parsed.tolerance == Decimal("0.01")
    assert parsed.min_confidence == pytest.approx(0.85)

    for bad_argv in (
        ["--catalog", "c", "--schema", "s", "--tolerance", "-0.01"],
        ["--catalog", "c", "--schema", "s", "--tolerance", "N/A"],
        ["--catalog", "c", "--schema", "s", "--min-confidence", "-0.1"],
        ["--catalog", "c", "--schema", "s", "--min-confidence", "1.1"],
        ["--catalog", "c", "--schema", "s", "--min-confidence", "nan"],
        ["--catalog", "c", "--schema", "s", "--min-confidence", "inf"],
    ):
        with pytest.raises(SystemExit):
            parse_args(bad_argv)

    assert _quote_ident("insureops_dev") == "`insureops_dev`"
    with pytest.raises(ValueError):
        _quote_ident("   ")
    with pytest.raises(ValueError):
        _quote_ident("cat.schema")

    # Simulate Databricks Serverless IPython runner: no __file__, different cwd, no repo on sys.path
    script_path = REPO_ROOT / "src" / "jobs" / "python" / "reconcile_claims.py"
    cleaned_path = [p for p in sys.path if Path(p or ".").resolve() != REPO_ROOT.resolve()]
    monkeypatch.setattr(sys, "path", cleaned_path)
    for mod in ("src", "src.common", "src.common.databricks_sql", "src.common.financials"):
        monkeypatch.delitem(sys.modules, mod, raising=False)
    monkeypatch.chdir(tmp_path)
    ns: dict[str, object] = {"__name__": "databricks_exec_test"}
    exec(compile(script_path.read_text(encoding="utf-8"), str(script_path), "exec"), ns)
    assert str(REPO_ROOT.resolve()) in {str(Path(p).resolve()) for p in sys.path}
    assert "reconcile_claims_job" in ns


def test_reconcile_claims_job_end_to_end_projection_and_merge_sql(
    spark_session: SparkSession,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify reconcile_claims_job() end-to-end projection, temp view, and DDL/MERGE SQL."""
    ts = _ts(20)
    spark_session.createDataFrame(
        [
            # Older duplicate with bad arithmetic should be dropped before classification
            (
                "CLM-9001",
                "POL-1004",
                "2026-02-14",
                "$999.00",
                "$8,000.00",
                "$20,000.00",
                "stale duplicate",
                0.95,
                "[]",
                "[]",
                "/q1_old.pdf",
                0,
                _ts(10),
            ),
            (
                "CLM-9001",
                "POL-1004",
                "2026-02-14",
                "$12,000.00",
                "$8,000.00",
                "$20,000.00",
                "slip",
                0.95,
                "[]",
                "[]",
                "/q1.pdf",
                0,
                ts,
            ),
            (
                "CLM-9002",
                "POL-1004",
                "2026-03-08",
                "$8,500.00",
                "$0.00",
                "$8,500.00",
                "dock",
                0.95,
                "[]",
                "[]",
                "/q1.pdf",
                1,
                ts,
            ),
            (
                "CLM-9004",
                "POL-1002",
                "2026-05-22",
                "$15,000.00",
                "$10,000.00",
                "$30,000.00",
                "fire",
                0.95,
                "[]",
                "[]",
                "/q2.pdf",
                0,
                ts,
            ),
            (
                "TOTAL (Q2 Report)",
                "-",
                "-",
                "$40,000.00",
                "$25,000.00",
                "$70,000.00",
                "footer",
                0.95,
                "[]",
                "[]",
                "/q2.pdf",
                1,
                ts,
            ),
        ],
        schema=RAW_CLAIM_SCHEMA,
    ).createOrReplaceTempView("bronze_extracted_claims")

    spark_session.createDataFrame(
        [("POL-1004", "US-NY"), ("POL-1002", "EU-FR")],
        schema=StructType(
            [StructField("policy_id", StringType(), False), StructField("region", StringType())]
        ),
    ).createOrReplaceTempView("silver_policy_submissions")

    spark_session.createDataFrame(
        [("POL-1004", "US-NY", _ts(1), None), ("POL-1002", "EU-FR", _ts(1), None)],
        schema=StructType(
            [
                StructField("policy_id", StringType(), False),
                StructField("region", StringType(), True),
                StructField("__START_AT", TimestampType(), False),
                StructField("__END_AT", TimestampType(), True),
            ]
        ),
    ).createOrReplaceTempView("silver_policy_history")

    orig_table = spark_session.table
    orig_sql = spark_session.sql
    captured_sql: list[str] = []

    def _fake_table(name: str):
        return orig_table(name.split(".")[-1].strip("`"))

    def _fake_sql(query: str, *args: object, **kwargs: object):
        if "CREATE TABLE IF NOT EXISTS" in query or "MERGE INTO" in query:
            captured_sql.append(query)
            return orig_sql("SELECT 1")
        return orig_sql(query, *args, **kwargs)

    monkeypatch.setattr(spark_session, "table", _fake_table)
    monkeypatch.setattr(spark_session, "sql", _fake_sql)

    staged = reconcile_claims_job(spark_session, catalog="cat", schema="sch")
    assert tuple(staged.columns) == SILVER_CLAIMS_COLUMNS

    by_id = {row["claim_id"]: row for row in orig_table("_staged_silver_claims").collect()}
    assert set(by_id) == {"CLM-9001", "CLM-9002", "CLM-9004"}
    assert by_id["CLM-9001"]["cumulative_policy_incurred"] == Decimal("20000.00")
    assert by_id["CLM-9001"]["source_extracted_at"].astimezone(UTC) == ts
    assert by_id["CLM-9002"]["cumulative_policy_incurred"] == Decimal("28500.00")
    assert by_id["CLM-9004"]["quarantine_reason"] == "MATH_RECONCILIATION_MISMATCH"
    assert by_id["CLM-9004"]["policy_claim_seq"] is None

    assert len(captured_sql) == 2
    assert "CREATE TABLE IF NOT EXISTS `cat`.`sch`.`silver_claims`" in captured_sql[0]
    assert "USING DELTA CLUSTER BY (policy_id)" in captured_sql[0]
    assert "MERGE INTO `cat`.`sch`.`silver_claims` AS target" in captured_sql[1]
    assert "USING _staged_silver_claims AS source" in captured_sql[1]
    assert "WHEN MATCHED AND NOT (" in captured_sql[1]
    assert "target.policy_id <=> source.policy_id" in captured_sql[1]
    assert (
        "target.cumulative_policy_incurred <=> source.cumulative_policy_incurred" in captured_sql[1]
    )
    matched_guard = re.search(
        r"WHEN MATCHED AND NOT \((.+?)\) THEN UPDATE", captured_sql[1], re.DOTALL
    )
    assert matched_guard is not None
    assert "reconciled_at" not in matched_guard.group(1)
    assert "WHEN NOT MATCHED BY SOURCE THEN DELETE" in captured_sql[1]


def _extract_balanced_parens(text: str, marker: str) -> tuple[int, int, str]:
    """Return (marker_start, close_end, inner_sql) for a parenthesized SQL block."""
    start = text.index(marker)
    open_idx = start + len(marker)
    depth = 1
    i = open_idx
    in_quote = False
    while i < len(text) and depth > 0:
        ch = text[i]
        if ch == "'" and not in_quote:
            in_quote = True
        elif ch == "'" and in_quote:
            if i + 1 < len(text) and text[i + 1] == "'":
                i += 1
            else:
                in_quote = False
        elif not in_quote:
            if ch == "-" and text[i : i + 2] == "--":
                newline = text.find("\n", i)
                i = len(text) - 1 if newline == -1 else newline
            elif ch == "(":
                depth += 1
            elif ch == ")":
                depth -= 1
                if depth == 0:
                    return start, i + 1, text[open_idx:i]
        i += 1
    raise AssertionError(f"Unclosed parenthesized block for marker {marker!r}")


def _split_top_level_commas(text: str) -> list[str]:
    """Split comma-separated SQL UPDATE assignments outside parens and string literals."""
    parts: list[str] = []
    start = 0
    depth = 0
    in_quote = False
    i = 0
    while i < len(text):
        ch = text[i]
        if ch == "'" and not in_quote:
            in_quote = True
        elif ch == "'" and in_quote:
            if i + 1 < len(text) and text[i + 1] == "'":
                i += 1
            else:
                in_quote = False
        elif not in_quote:
            if ch == "(":
                depth += 1
            elif ch == ")":
                depth -= 1
            elif ch == "," and depth == 0:
                parts.append(text[start:i].strip())
                start = i + 1
        i += 1
    tail = text[start:].strip()
    if tail:
        parts.append(tail)
    return parts


def _run_when_matched_update_sql(spark_session: SparkSession, update_set_sql: str):
    """Compile and execute a MERGE WHEN MATCHED assignment block against target/src views."""
    projections: list[str] = []
    for assignment in _split_top_level_commas(update_set_sql):
        match = re.match(r"target\.([a-zA-Z_][a-zA-Z0-9_]*)\s*=\s*(.+)$", assignment, re.DOTALL)
        assert match is not None, f"Unexpected MERGE assignment: {assignment!r}"
        col_name, expr_sql = match.groups()
        projections.append(f"({expr_sql.strip()}) AS {col_name}")
    select_list = ",\n  ".join(projections)
    return spark_session.sql(
        f"""
        SELECT
          target.file_path,
          {select_list}
        FROM bronze_raw_files AS target
        JOIN retry_src AS src
          ON target.file_path = src.file_path
        """
    )


def test_extract_documents_unseen_first_ordering_and_retry_preservation(
    spark_session: SparkSession,
) -> None:
    """Execute real SQL blocks from 01_extract_documents.sql on Spark 4.3."""
    sql_01 = (REPO_ROOT / "src" / "jobs" / "sql" / "01_extract_documents.sql").read_text(
        encoding="utf-8"
    )

    _, _, pdf_cte_raw = _extract_balanced_parens(sql_01, "staged_pdf_batch AS (")
    rf_s, rf_e, _ = _extract_balanced_parens(pdf_cte_raw, "READ_FILES(")
    pdf_batch_sql = (pdf_cte_raw[:rf_s] + "incoming_pdfs" + pdf_cte_raw[rf_e:]).replace(
        ":max_files_per_batch", "'3'"
    )

    _, _, email_cte_raw = _extract_balanced_parens(sql_01, "staged_email_batch AS (")
    erf_s, erf_e, _ = _extract_balanced_parens(email_cte_raw, "READ_FILES(")
    email_batch_sql = (email_cte_raw[:erf_s] + "incoming_emails" + email_cte_raw[erf_e:]).replace(
        ":max_files_per_batch", "'3'"
    )

    merge_updates = re.findall(
        r"MERGE INTO bronze_raw_files AS target\b.*?"
        r"WHEN MATCHED THEN UPDATE SET\s*(.*?)\s*WHEN NOT MATCHED THEN",
        sql_01,
        re.DOTALL,
    )
    assert len(merge_updates) == 2

    sync_list_match = re.search(
        r"CREATE OR REPLACE TEMP TABLE tmp_pdfs_to_sync AS\s*(.+?);",
        sql_01,
        re.DOTALL,
    )
    assert sync_list_match is not None
    tmp_pdfs_to_sync_sql = sync_list_match.group(1)

    _, _, sync_merge_src_sql = _extract_balanced_parens(
        sql_01, "MERGE INTO bronze_extracted_claims AS target\nUSING ("
    )

    def _claim_json(claim_id: str, incurred: str) -> str:
        claim_obj = (
            "{"
            f'"claim_id":{{"value":"{claim_id}","confidence_score":0.95}},'
            '"policy_id":{"value":"POL-1004","confidence_score":0.95},'
            '"claim_date":{"value":"2026-02-14","confidence_score":0.95},'
            f'"paid_amount":{{"value":"{incurred}","confidence_score":0.95}},'
            '"reserve_amount":{"value":"$0.00","confidence_score":0.95},'
            f'"incurred_amount":{{"value":"{incurred}","confidence_score":0.95}},'
            '"loss_description":{"value":"ok","confidence_score":0.95}'
            "}"
        )
        return f'{{"response":{{"claims":[{claim_obj}]}},"metadata":{{"citations":[]}}}}'

    files_schema = StructType(
        [
            StructField("file_path", StringType(), False),
            StructField("file_name", StringType(), False),
            StructField("file_size", LongType(), False),
            StructField("source_modified_at", TimestampType(), False),
            StructField("doc_type", StringType(), False),
            StructField("parse_status", StringType(), False),
            StructField("parse_error", StringType(), True),
            StructField("extracted_json", StringType(), True),
            StructField("processed_at", TimestampType(), False),
        ]
    )

    def _create_raw_files_view(name: str, rows: list[tuple[object, ...]]) -> None:
        df = spark_session.createDataFrame(rows, schema=files_schema)
        df.withColumn(
            "extracted",
            F.expr(
                "CASE WHEN extracted_json IS NOT NULL "
                "THEN PARSE_JSON(extracted_json) ELSE CAST(NULL AS VARIANT) END"
            ),
        ).drop("extracted_json").createOrReplaceTempView(name)

    _create_raw_files_view(
        "bronze_raw_files",
        [
            (
                "/loss_runs/a_fail.pdf",
                "a_fail.pdf",
                10,
                _ts(1),
                "loss_run_pdf",
                "FAILED",
                "bad",
                None,
                _ts(1),
            ),
            (
                "/loss_runs/b_ok.pdf",
                "b_ok.pdf",
                20,
                _ts(5),
                "loss_run_pdf",
                "SUCCEEDED",
                None,
                _claim_json("CLM-1", "$200.00"),
                _ts(5),
            ),
            (
                "/loss_runs/c_fail.pdf",
                "c_fail.pdf",
                30,
                _ts(2),
                "loss_run_pdf",
                "FAILED",
                "bad",
                None,
                _ts(3),
            ),
            (
                "/broker_emails/e_fail.txt",
                "e_fail.txt",
                15,
                _ts(1),
                "broker_email",
                "FAILED",
                "err",
                None,
                _ts(1),
            ),
            (
                "/broker_emails/f_ok.txt",
                "f_ok.txt",
                16,
                _ts(5),
                "broker_email",
                "SUCCEEDED",
                None,
                None,
                _ts(5),
            ),
            (
                "/broker_emails/g_fail.txt",
                "g_fail.txt",
                17,
                _ts(2),
                "broker_email",
                "FAILED",
                "err",
                None,
                _ts(3),
            ),
        ],
    )

    incoming_pdf_schema = StructType(
        [
            StructField("path", StringType(), False),
            StructField(
                "_metadata", StructType([StructField("file_name", StringType(), False)]), False
            ),
            StructField("length", LongType(), False),
            StructField("modificationTime", TimestampType(), False),
            StructField("content", StringType(), False),
        ]
    )
    spark_session.createDataFrame(
        [
            ("/loss_runs/a_fail.pdf", ("a_fail.pdf",), 10, _ts(1), "pdf"),
            ("/loss_runs/b_ok.pdf", ("b_ok.pdf",), 20, _ts(5), "pdf"),
            ("/loss_runs/c_fail.pdf", ("c_fail.pdf",), 30, _ts(2), "pdf"),
            ("/loss_runs/d_new.pdf", ("d_new.pdf",), 40, _ts(6), "pdf"),
            ("/loss_runs/e_new.pdf", ("e_new.pdf",), 50, _ts(6), "pdf"),
            ("/other_folder/ignored.pdf", ("ignored.pdf",), 60, _ts(6), "pdf"),
        ],
        schema=incoming_pdf_schema,
    ).createOrReplaceTempView("incoming_pdfs")

    pdf_batch = [row["file_path"] for row in spark_session.sql(pdf_batch_sql).collect()]
    assert pdf_batch == ["/loss_runs/d_new.pdf", "/loss_runs/e_new.pdf", "/loss_runs/a_fail.pdf"]

    spark_session.createDataFrame(
        [("/broker_emails/f_ok.txt", _ts(5))],
        schema=StructType(
            [
                StructField("source_path", StringType(), False),
                StructField("source_modified_at", TimestampType(), False),
            ]
        ),
    ).createOrReplaceTempView("silver_classified_emails")

    incoming_email_schema = StructType(
        [
            StructField(
                "_metadata",
                StructType(
                    [
                        StructField("file_path", StringType(), False),
                        StructField("file_name", StringType(), False),
                        StructField("file_size", LongType(), False),
                        StructField("file_modification_time", TimestampType(), False),
                    ]
                ),
                False,
            ),
            StructField("value", StringType(), False),
        ]
    )
    spark_session.createDataFrame(
        [
            (("/broker_emails/e_fail.txt", "e_fail.txt", 15, _ts(1)), "body"),
            (("/broker_emails/f_ok.txt", "f_ok.txt", 16, _ts(5)), "body"),
            (("/broker_emails/g_fail.txt", "g_fail.txt", 17, _ts(2)), "body"),
            (("/broker_emails/h_new.txt", "h_new.txt", 18, _ts(6)), "body"),
            (("/broker_emails/i_new.txt", "i_new.txt", 19, _ts(6)), "body"),
            (("/guidelines/uw.md.txt", "uw.md.txt", 20, _ts(6)), "body"),
        ],
        schema=incoming_email_schema,
    ).createOrReplaceTempView("incoming_emails")

    email_batch = [row["source_path"] for row in spark_session.sql(email_batch_sql).collect()]
    assert email_batch == [
        "/broker_emails/h_new.txt",
        "/broker_emails/i_new.txt",
        "/broker_emails/e_fail.txt",
    ]

    # Test real PDF & email WHEN MATCHED assignments + VARIANT re-explosion extracted_at
    _create_raw_files_view(
        "retry_src",
        [
            (
                "/loss_runs/b_ok.pdf",
                "b_ok.pdf",
                25,
                _ts(8),
                "loss_run_pdf",
                "FAILED",
                "transient 503",
                None,
                _ts(8),
            ),
            (
                "/loss_runs/a_fail.pdf",
                "a_fail.pdf",
                12,
                _ts(8),
                "loss_run_pdf",
                "SUCCEEDED",
                None,
                _claim_json("CLM-2", "$300.00"),
                _ts(8),
            ),
            (
                "/loss_runs/c_fail.pdf",
                "c_fail.pdf",
                30,
                _ts(8),
                "loss_run_pdf",
                "FAILED",
                "retry failed again",
                None,
                _ts(8),
            ),
            (
                "/broker_emails/f_ok.txt",
                "f_ok.txt",
                26,
                _ts(8),
                "broker_email",
                "FAILED",
                "transient 503",
                None,
                _ts(8),
            ),
            (
                "/broker_emails/e_fail.txt",
                "e_fail.txt",
                18,
                _ts(8),
                "broker_email",
                "SUCCEEDED",
                None,
                None,
                _ts(8),
            ),
            (
                "/broker_emails/g_fail.txt",
                "g_fail.txt",
                17,
                _ts(8),
                "broker_email",
                "FAILED",
                "retry failed again",
                None,
                _ts(8),
            ),
        ],
    )

    pdf_post_merge = _run_when_matched_update_sql(spark_session, merge_updates[0])
    pdf_post_merge.createOrReplaceTempView("post_retry_bronze_raw_files")
    pdf_merged = {
        row["file_path"]: row
        for row in spark_session.sql(
            "SELECT *, TO_JSON(extracted) AS extracted_str FROM post_retry_bronze_raw_files"
        ).collect()
    }
    assert pdf_merged["/loss_runs/b_ok.pdf"]["parse_status"] == "SUCCEEDED"
    assert "CLM-1" in pdf_merged["/loss_runs/b_ok.pdf"]["extracted_str"]
    assert pdf_merged["/loss_runs/b_ok.pdf"]["file_size"] == 20
    assert pdf_merged["/loss_runs/b_ok.pdf"]["source_modified_at"].astimezone(UTC) == _ts(5)
    assert pdf_merged["/loss_runs/b_ok.pdf"]["processed_at"].astimezone(UTC) == _ts(8)
    assert pdf_merged["/loss_runs/b_ok.pdf"]["parse_error"] is None

    assert pdf_merged["/loss_runs/a_fail.pdf"]["parse_status"] == "SUCCEEDED"
    assert "CLM-2" in pdf_merged["/loss_runs/a_fail.pdf"]["extracted_str"]
    assert pdf_merged["/loss_runs/a_fail.pdf"]["file_size"] == 12
    assert pdf_merged["/loss_runs/a_fail.pdf"]["source_modified_at"].astimezone(UTC) == _ts(8)
    assert pdf_merged["/loss_runs/a_fail.pdf"]["parse_error"] is None
    assert pdf_merged["/loss_runs/c_fail.pdf"]["parse_status"] == "FAILED"
    assert pdf_merged["/loss_runs/c_fail.pdf"]["parse_error"] == "retry failed again"

    email_merged = {
        row["file_path"]: row
        for row in _run_when_matched_update_sql(spark_session, merge_updates[1]).collect()
    }
    assert email_merged["/broker_emails/f_ok.txt"]["parse_status"] == "SUCCEEDED"
    assert email_merged["/broker_emails/f_ok.txt"]["file_size"] == 16
    assert email_merged["/broker_emails/f_ok.txt"]["source_modified_at"].astimezone(UTC) == _ts(5)
    assert email_merged["/broker_emails/f_ok.txt"]["parse_error"] is None
    assert email_merged["/broker_emails/e_fail.txt"]["parse_status"] == "SUCCEEDED"
    assert email_merged["/broker_emails/e_fail.txt"]["parse_error"] is None
    assert email_merged["/broker_emails/g_fail.txt"]["parse_status"] == "FAILED"
    assert email_merged["/broker_emails/g_fail.txt"]["parse_error"] == "retry failed again"

    # Test real tmp_pdfs_to_sync + atomic incremental _delete_flag MERGE source SQL
    pdf_post_merge.createOrReplaceTempView("bronze_raw_files")
    spark_session.createDataFrame(
        [],
        schema=StructType(
            [
                StructField("source_path", StringType(), False),
                StructField("claim_pos", IntegerType(), False),
                StructField("claim_id", StringType(), True),
                StructField("policy_id", StringType(), True),
                StructField("claim_date", StringType(), True),
                StructField("paid_amount", StringType(), True),
                StructField("reserve_amount", StringType(), True),
                StructField("incurred_amount", StringType(), True),
                StructField("loss_description", StringType(), True),
                StructField("min_confidence", DoubleType(), True),
                StructField("citation_ids", StringType(), True),
                StructField("citations_json", StringType(), True),
                StructField("extracted_at", TimestampType(), False),
            ]
        ),
    ).createOrReplaceTempView("bronze_extracted_claims")

    tmp_extracted_schema = StructType(
        [
            StructField("file_path", StringType(), False),
            StructField("parsed_json", StringType(), True),
            StructField("extracted_json", StringType(), True),
        ]
    )

    def _set_tmp_extracted(rows: list[tuple[str, str | None, str | None]]) -> None:
        df = spark_session.createDataFrame(rows, schema=tmp_extracted_schema)
        df.select(
            F.col("file_path"),
            F.expr(
                "CASE WHEN parsed_json IS NOT NULL "
                "THEN PARSE_JSON(parsed_json) ELSE CAST(NULL AS VARIANT) END"
            ).alias("parsed_doc"),
            F.expr(
                "CASE WHEN extracted_json IS NOT NULL "
                "THEN PARSE_JSON(extracted_json) ELSE CAST(NULL AS VARIANT) END"
            ).alias("extracted"),
        ).createOrReplaceTempView("tmp_extracted_pdfs")

    # 1) Empty bronze_extracted_claims self-heals b_ok.pdf via LEFT ANTI JOIN + syncs a_fail.pdf
    _set_tmp_extracted(
        [
            ("/loss_runs/b_ok.pdf", '{"error_status":null}', '{"error_message":"transient 503"}'),
            ("/loss_runs/a_fail.pdf", '{"error_status":null}', _claim_json("CLM-2", "$300.00")),
        ]
    )
    spark_session.sql(tmp_pdfs_to_sync_sql).createOrReplaceTempView("tmp_pdfs_to_sync")
    exploded = {row["claim_id"]: row for row in spark_session.sql(sync_merge_src_sql).collect()}
    assert set(exploded) == {"CLM-1", "CLM-2"}
    assert exploded["CLM-1"]["_delete_flag"] is False
    assert exploded["CLM-1"]["extracted_at"].astimezone(UTC) == _ts(5)
    assert exploded["CLM-2"]["_delete_flag"] is False
    assert exploded["CLM-2"]["extracted_at"].astimezone(UTC) == _ts(8)

    # 2) Shrinking re-upload of b_ok.pdf (2 -> 1 claims) emits _delete_flag=True for pos=1 only
    existing_claims_df = spark_session.createDataFrame(
        [
            (
                "/loss_runs/b_ok.pdf",
                0,
                "CLM-1",
                "POL-1004",
                "2026-02-14",
                "$200.00",
                "$0.00",
                "$200.00",
                "ok",
                0.95,
                "[]",
                "[]",
                _ts(4),
            ),
            (
                "/loss_runs/b_ok.pdf",
                1,
                "CLM-STALE",
                "POL-1004",
                "2026-02-15",
                "$10.00",
                "$0.00",
                "$10.00",
                "old",
                0.95,
                "[]",
                "[]",
                _ts(4),
            ),
            (
                "/loss_runs/a_fail.pdf",
                0,
                "CLM-2",
                "POL-1004",
                "2026-02-14",
                "$300.00",
                "$0.00",
                "$300.00",
                "ok",
                0.95,
                "[]",
                "[]",
                _ts(8),
            ),
        ],
        schema=spark_session.table("bronze_extracted_claims").schema,
    )
    existing_claims_df.createOrReplaceTempView("bronze_extracted_claims")
    _set_tmp_extracted(
        [("/loss_runs/b_ok.pdf", '{"error_status":null}', _claim_json("CLM-1", "$200.00"))]
    )
    spark_session.sql(tmp_pdfs_to_sync_sql).createOrReplaceTempView("tmp_pdfs_to_sync")
    shrink_rows = {
        (row["source_path"], row["claim_pos"]): row
        for row in spark_session.sql(sync_merge_src_sql).collect()
    }
    assert set(shrink_rows) == {("/loss_runs/b_ok.pdf", 0), ("/loss_runs/b_ok.pdf", 1)}
    assert shrink_rows[("/loss_runs/b_ok.pdf", 0)]["_delete_flag"] is False
    assert shrink_rows[("/loss_runs/b_ok.pdf", 1)]["_delete_flag"] is True

    # 3) Quiet run with zero newly extracted PDFs emits 0 rows to MERGE
    _set_tmp_extracted([])
    spark_session.sql(tmp_pdfs_to_sync_sql).createOrReplaceTempView("tmp_pdfs_to_sync")
    assert spark_session.sql(sync_merge_src_sql).collect() == []


def test_sql_scripts_static_contracts() -> None:
    """Enforce Silver-only Medallion layering and Databricks AI SQL v2.1 contracts."""
    sql_01 = (REPO_ROOT / "src" / "jobs" / "sql" / "01_extract_documents.sql").read_text(
        encoding="utf-8"
    )
    sql_03 = (REPO_ROOT / "src" / "jobs" / "sql" / "03_build_gold_summary.sql").read_text(
        encoding="utf-8"
    )
    py_rec = (REPO_ROOT / "src" / "jobs" / "python" / "reconcile_claims.py").read_text(
        encoding="utf-8"
    )

    # Zero backward reads into bronze_policy_events anywhere in M3
    for content in (sql_01, sql_03, py_rec):
        assert "bronze_policy_events" not in content
    assert "UNION ALL" not in py_rec

    for sql_text in (sql_01, sql_03):
        assert "USE CATALOG IDENTIFIER(:catalog);" in sql_text
        assert "USE SCHEMA IDENTIFIER(:schema);" in sql_text

    # 01_extract_documents.sql AI SQL v2.0/v2.1 & Delta invariants
    for token in (
        "'delta.enableVariantShredding' = 'true'",
        "CREATE OR REPLACE TEMP TABLE",
        "::STRING",
        "CONCAT(RTRIM('/', :volume_path), '/loss_runs')",
        "CONCAT(RTRIM('/', :volume_path), '/broker_emails')",
        "LATERAL variant_explode_outer",
        "AS c(pos, key, claim_item)",
        "is_variant_null",
        "e._metadata.file_path",
        "wholetext => 'true'",
        "ai_parse_document",
        "ai_extract",
        "ai_classify",
        "'instructions'",
        "'enableConfidenceScores'",
        "MERGE WITH SCHEMA EVOLUTION INTO silver_classified_emails",
        "confidence_score",
        "LEFT ANTI JOIN",
        "tmp_pdfs_to_sync",
        "WHEN MATCHED AND src._delete_flag THEN DELETE",
        "target.parse_status <> 'SUCCEEDED'",
        "CASE WHEN prev.file_path IS NULL THEN 0 ELSE 1 END",
        "bf.source_modified_at AS extracted_at",
        "Paid Indemnity",
        "O/S Reserve",
        "Claim Status",
        "latest top-level message",
    ):
        assert token in sql_01
    assert "bf.processed_at AS extracted_at" not in sql_01
    assert "INSERT OVERWRITE bronze_extracted_claims" not in sql_01
    # Both bronze_raw_files MERGE blocks must insert src.file_size
    assert sql_01.count("src.file_size,") >= 2

    # 03_build_gold_summary.sql Silver-to-Gold invariants
    for token in (
        "silver_claim_reviews",
        "CLUSTER BY (claim_id)",
        "v_effective_claims",
        "r.reviewed_at >= c.source_extracted_at",
        "silver_policy_history",
        "FULL OUTER JOIN",
        "CLUSTER BY (region, policy_year)",
    ):
        assert token in sql_03
