"""Offline contract and PySpark functional tests for Milestone 7 observability & FinOps SQL."""

from __future__ import annotations

import json
import re
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path

from pyspark.sql.types import (
    DecimalType,
    DoubleType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from scripts.deploy_sql import render_sql_template, split_sql_statements

_REPO_ROOT = Path(__file__).resolve().parents[1]
_SETUP_SQL_DIR = _REPO_ROOT / "src" / "setup" / "sql"
_OBS_SQL = _SETUP_SQL_DIR / "04_observability.sql"
_FINOPS_SQL = _REPO_ROOT / "docs" / "reference_sql" / "enterprise_finops_reference.sql"


def _strip_sql_comments(text: str) -> str:
    return "\n".join(line for line in text.splitlines() if not line.lstrip().startswith("--"))


def test_observability_sql_template_and_contracts() -> None:
    """Verify 04_observability.sql rendering, 6-statement contract, and workspace-safe views."""
    raw = _OBS_SQL.read_text(encoding="utf-8")
    non_comments = _strip_sql_comments(raw)
    assert "insureops_dev" not in non_comments
    assert "insureops.underwriting" not in non_comments
    assert ":catalog" not in non_comments
    assert ":schema" not in non_comments

    rendered = render_sql_template(raw, {"catalog": "insureops_test", "schema": "uw"})
    stmts = split_sql_statements(rendered)
    assert len(stmts) == 6
    assert stmts[0].endswith("USE CATALOG insureops_test")
    assert stmts[1] == "USE SCHEMA uw"
    assert "CREATE OR REPLACE VIEW insureops_test.uw.v_pipeline_health" in stmts[2]
    assert "CREATE OR REPLACE VIEW insureops_test.uw.v_governance_tag_coverage" in stmts[3]
    assert "CREATE OR REPLACE VIEW insureops_test.uw.v_hitl_sla_aging" in stmts[4]
    assert stmts[5] == "GRANT SELECT ON VIEW insureops_test.uw.v_hitl_sla_aging TO `account users`"

    # Least privilege: admin/ops views must not be granted to account users.
    assert "v_pipeline_health TO `account users`" not in rendered
    assert "v_governance_tag_coverage TO `account users`" not in rendered

    # Workspace-native SDP telemetry via published table, never restricted event_log() TVF.
    assert "insureops_test.uw.sdp_event_log" in stmts[2]
    assert "ev.origin.flow_name AS flow_name" in stmts[2]
    assert "event_log(" not in rendered.lower()
    assert "status = 'COMPLETED'" not in stmts[2]
    assert "LATERAL VIEW" not in stmts[2].upper()
    assert "LATERAL explode(" in stmts[2]

    # Governance coverage joins column_tags.schema_name and excludes SDP internals.
    assert "insureops_test.information_schema.tables" in stmts[3]
    assert "insureops_test.information_schema.columns" in stmts[3]
    assert "insureops_test.information_schema.column_tags" in stmts[3]
    assert "tag.schema_name" in stmts[3]
    assert "__materialization_%" in stmts[3]
    assert "sdp_event_log" in stmts[3]
    assert "tag.tag_name IS NOT NULL" in stmts[3]

    # HITL SLA aging reuses v_effective_claims single source of truth & prevents negative hours.
    assert "insureops_test.uw.v_effective_claims" in stmts[4]
    assert "validation_status = 'QUARANTINED'" in stmts[4]
    assert "GREATEST(" in stmts[4]


def test_finops_sql_isolation_and_contract() -> None:
    """Verify enterprise system-table FinOps queries stay isolated from src/setup/sql/."""
    setup_sql_files = sorted(_SETUP_SQL_DIR.glob("*.sql"))
    assert len(setup_sql_files) >= 4
    for sql_file in setup_sql_files:
        text = sql_file.read_text(encoding="utf-8")
        assert "system.billing." not in text, f"{sql_file} must not reference system.billing.*"
        assert "system.lakeflow." not in text, f"{sql_file} must not reference system.lakeflow.*"

    assert _FINOPS_SQL.exists()
    finops = _FINOPS_SQL.read_text(encoding="utf-8")
    assert "system.billing.usage" in finops
    assert "system.billing.list_prices" in finops
    assert "price_end_time IS NULL" in finops
    assert "system.lakeflow.job_run_timeline" in finops
    assert "GROUP BY" in finops
    assert "run_id" in finops
    assert "PERCENTILE_CONT(0.90)" in finops
    assert "PERCENTILE_CONT(0.95)" in finops


def test_pipeline_health_expectation_aggregation_pyspark(spark_session) -> None:
    """Execute v_pipeline_health SQL transform offline without cross-flow double-counting."""
    schema = StructType(
        [
            StructField("event_type", StringType(), False),
            StructField("timestamp", TimestampType(), False),
            StructField(
                "origin",
                StructType(
                    [
                        StructField("update_id", StringType(), True),
                        StructField("flow_name", StringType(), True),
                    ]
                ),
                False,
            ),
            StructField("details", StringType(), True),
        ]
    )
    t1 = datetime(2026, 11, 22, 10, 0, 0, tzinfo=UTC)
    t2 = datetime(2026, 11, 22, 10, 5, 0, tzinfo=UTC)

    dq_payload = json.dumps(
        {
            "flow_progress": {
                "status": "RUNNING",
                "data_quality": {
                    "expectations": [
                        {"name": "valid_tiv", "dataset": "pol_clean", "passed_records": 10},
                        {
                            "name": "valid_prem",
                            "dataset": "pol_clean",
                            "passed_records": 8,
                            "failed_records": 2,
                        },
                    ]
                },
            }
        }
    )
    rows = [
        # Two distinct target flows reading one view in one update must not double-count.
        (
            "flow_progress",
            t1,
            {"update_id": "upd-1", "flow_name": "silver_submissions"},
            dq_payload,
        ),
        (
            "flow_progress",
            t2,
            {"update_id": "upd-1", "flow_name": "silver_history"},
            dq_payload,
        ),
        # flow_progress event without expectations must be filtered out cleanly.
        (
            "flow_progress",
            t2,
            {"update_id": "upd-1", "flow_name": "silver_submissions"},
            json.dumps({"flow_progress": {"status": "COMPLETED"}}),
        ),
        # Non-flow_progress event ignored.
        ("create_update", t1, {"update_id": "upd-1", "flow_name": None}, json.dumps({})),
    ]

    df = spark_session.createDataFrame(rows, schema=schema)
    df.createOrReplaceTempView("tmp_sdp_event_log_m7")

    exp_schema = (
        "ARRAY<STRUCT<name: STRING, dataset: STRING, "
        "passed_records: BIGINT, failed_records: BIGINT>>"
    )
    result = spark_session.sql(
        f"""
        SELECT
          ev.origin.update_id AS update_id,
          ev.origin.flow_name AS flow_name,
          exp.dataset AS dataset_name,
          exp.name AS expectation_name,
          SUM(COALESCE(exp.passed_records, 0L)) AS passed_records,
          SUM(COALESCE(exp.failed_records, 0L)) AS failed_records,
          COALESCE(
            ROUND(
              try_divide(
                SUM(COALESCE(exp.failed_records, 0L)),
                SUM(COALESCE(exp.passed_records, 0L)) + SUM(COALESCE(exp.failed_records, 0L))
              ),
              4
            ),
            0.0
          ) AS failure_rate,
          MAX(ev.timestamp) AS last_event_timestamp
        FROM tmp_sdp_event_log_m7 AS ev,
        LATERAL explode(
          from_json(
            get_json_object(ev.details, '$.flow_progress.data_quality.expectations'),
            '{exp_schema}'
          )
        ) AS t(exp)
        WHERE ev.event_type = 'flow_progress'
          AND get_json_object(ev.details, '$.flow_progress.data_quality.expectations') IS NOT NULL
        GROUP BY ev.origin.update_id, ev.origin.flow_name, exp.dataset, exp.name
        ORDER BY flow_name, expectation_name
        """
    ).collect()

    by_flow_exp = {(r["flow_name"], r["expectation_name"]): r for r in result}
    assert set(by_flow_exp) == {
        ("silver_submissions", "valid_tiv"),
        ("silver_submissions", "valid_prem"),
        ("silver_history", "valid_tiv"),
        ("silver_history", "valid_prem"),
    }
    assert by_flow_exp[("silver_submissions", "valid_tiv")]["passed_records"] == 10
    assert by_flow_exp[("silver_submissions", "valid_tiv")]["failed_records"] == 0
    assert float(by_flow_exp[("silver_submissions", "valid_tiv")]["failure_rate"]) == 0.0

    assert by_flow_exp[("silver_submissions", "valid_prem")]["passed_records"] == 8
    assert by_flow_exp[("silver_submissions", "valid_prem")]["failed_records"] == 2
    assert float(by_flow_exp[("silver_submissions", "valid_prem")]["failure_rate"]) == 0.2
    assert by_flow_exp[("silver_history", "valid_prem")]["passed_records"] == 8


def test_hitl_sla_aging_boundaries_pyspark(spark_session) -> None:
    """Verify v_hitl_sla_aging SLA boundaries (0h, 23.9h, 24.0h, skew clamp, RESOLVED)."""
    schema = StructType(
        [
            StructField("claim_id", StringType(), False),
            StructField("policy_id", StringType(), False),
            StructField("region", StringType(), False),
            StructField("validation_status", StringType(), False),
            StructField("quarantine_reason", StringType(), True),
            StructField("min_confidence", DoubleType(), True),
            StructField("incurred_amount", DecimalType(12, 2), True),
            StructField("source_extracted_at", TimestampType(), True),
            StructField("reconciled_at", TimestampType(), True),
            StructField("reviewed_at", TimestampType(), True),
            StructField("review_id", StringType(), True),
            StructField("review_decision", StringType(), True),
            StructField("reviewer_principal", StringType(), True),
        ]
    )

    now = datetime(2026, 11, 22, 18, 0, 0, tzinfo=UTC)
    rows = [
        # Pending right at extraction (0.0h) -> OPEN_WITHIN_SLA
        (
            "CLM-0H",
            "POL-1",
            "EU-DE",
            "QUARANTINED",
            "MATH_MISMATCH",
            0.91,
            Decimal("1000.00"),
            now,
            now,
            None,
            None,
            None,
            None,
        ),
        # Pending at 23.9h (86040s) -> must NOT truncate to 23 or breach early -> OPEN_WITHIN_SLA
        (
            "CLM-239",
            "POL-2",
            "EU-FR",
            "QUARANTINED",
            "LOW_CONFIDENCE",
            0.70,
            Decimal("2000.00"),
            now - timedelta(hours=23, minutes=54),
            now,
            None,
            None,
            None,
            None,
        ),
        # Pending at exactly 24.0h -> BREACHED_24H
        (
            "CLM-240",
            "POL-3",
            "US-NY",
            "QUARANTINED",
            "NEGATIVE_AMOUNT",
            0.95,
            Decimal("500.00"),
            now - timedelta(hours=24),
            now,
            None,
            None,
            None,
            None,
        ),
        # Resolved even with negative timestamp skew (reviewed_at < queued_at) -> clamped to 0.0
        (
            "CLM-RES",
            "POL-4",
            "EU-NL",
            "QUARANTINED",
            "MATH_MISMATCH",
            0.88,
            Decimal("15000.00"),
            now,
            now + timedelta(hours=1),
            now - timedelta(minutes=15),
            "rev-1",
            "APPROVE",
            "analyst@example.com",
        ),
        # Non-quarantined claim -> excluded
        (
            "CLM-VALID",
            "POL-5",
            "EU-DE",
            "VALID",
            None,
            0.99,
            Decimal("3000.00"),
            now - timedelta(hours=48),
            now,
            None,
            None,
            None,
            None,
        ),
    ]

    df = spark_session.createDataFrame(rows, schema=schema)
    df.createOrReplaceTempView("tmp_effective_claims_m7")

    ref_ts = now.strftime("%Y-%m-%dT%H:%M:%SZ")
    view_match = re.search(
        r"CREATE OR REPLACE VIEW \$\{catalog\}\.\$\{schema\}\.v_hitl_sla_aging\s+"
        r"COMMENT '[^']*'\s+AS\s+(.*?);",
        _OBS_SQL.read_text(encoding="utf-8"),
        re.DOTALL,
    )
    assert view_match is not None
    sla_sql = (
        view_match.group(1)
        .replace("${catalog}.${schema}.v_effective_claims", "tmp_effective_claims_m7")
        .replace("CURRENT_TIMESTAMP()", f"TIMESTAMP '{ref_ts}'")
    )
    sla_rows = spark_session.sql(sla_sql).collect()

    by_claim = {r["claim_id"]: r for r in sla_rows}
    assert "CLM-VALID" not in by_claim
    assert set(by_claim) == {"CLM-0H", "CLM-239", "CLM-240", "CLM-RES"}

    assert by_claim["CLM-0H"]["sla_status"] == "OPEN_WITHIN_SLA"
    assert float(by_claim["CLM-0H"]["hours_in_queue"]) == 0.0
    assert by_claim["CLM-0H"]["review_decision"] == "PENDING"

    assert by_claim["CLM-239"]["sla_status"] == "OPEN_WITHIN_SLA"
    assert float(by_claim["CLM-239"]["hours_in_queue"]) == 23.9

    assert by_claim["CLM-240"]["sla_status"] == "BREACHED_24H"
    assert float(by_claim["CLM-240"]["hours_in_queue"]) == 24.0

    assert by_claim["CLM-RES"]["sla_status"] == "RESOLVED"
    assert float(by_claim["CLM-RES"]["hours_in_queue"]) == 0.0
    assert by_claim["CLM-RES"]["review_decision"] == "APPROVE"
