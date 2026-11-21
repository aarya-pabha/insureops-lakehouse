"""Deterministic financial reconciliation and window ranking for extracted claims.

Reads ``bronze_extracted_claims`` alongside Silver policy state (``silver_policy_submissions``
and SCD Type 2 ``silver_policy_history``), enforces ``DECIMAL(12, 2)`` reconciliation
and quarantine rules, hydrates ``region`` for downstream UC ABAC, and merges atomically
into batch-owned ``silver_claims``.
"""

from __future__ import annotations

import argparse
import inspect
import math
import sys
from decimal import Decimal
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import DateType, StringType


def _ensure_repo_root_on_sys_path() -> None:
    """Add bundle or repository root to sys.path even when Databricks omits __file__."""
    frame = inspect.currentframe()
    caller = frame.f_back if frame is not None else None
    script_path = globals().get("__file__") or (caller.f_code.co_filename if caller else "")
    anchors = ([Path(script_path)] if script_path else []) + [Path.cwd()]
    for anchor in anchors:
        resolved = anchor.resolve()
        for parent in (resolved, *resolved.parents):
            if (parent / "src" / "common" / "financials.py").is_file():
                root = str(parent)
                if root not in sys.path:
                    sys.path.insert(0, root)
                return


_ensure_repo_root_on_sys_path()

from src.common.financials import (  # noqa: E402
    DECIMAL_MONEY_TYPE,
    TRIM_CHARS,
    parse_currency_columns,
    parse_decimal,
)

MONEY_COLUMNS: tuple[str, ...] = ("paid_amount", "reserve_amount", "incurred_amount")

SILVER_CLAIMS_COLUMNS: tuple[str, ...] = (
    "claim_id",
    "policy_id",
    "region",
    "claim_date",
    "paid_amount",
    "reserve_amount",
    "incurred_amount",
    "loss_description",
    "validation_status",
    "quarantine_reason",
    "min_confidence",
    "citation_ids",
    "citations_json",
    "source_path",
    "source_extracted_at",
    "policy_claim_seq",
    "policy_claim_count",
    "cumulative_policy_incurred",
    "reconciled_at",
)

_SILVER_CLAIMS_COMPARE_COLS: tuple[str, ...] = tuple(
    col_name for col_name in SILVER_CLAIMS_COLUMNS if col_name not in ("claim_id", "reconciled_at")
)


def _quote_ident(identifier: str) -> str:
    """Validate and quote a Unity Catalog identifier against injection or blank names."""
    cleaned = identifier.strip()
    if not cleaned or "." in cleaned:
        raise ValueError(f"Invalid single-level SQL identifier: {identifier!r}")
    escaped = cleaned.replace("`", "``")
    return f"`{escaped}`"


def filter_non_claim_rows(df: DataFrame) -> DataFrame:
    """Normalize claim/policy identifiers and exclude carrier summary footer rows."""
    trimmed = df.withColumns(
        {
            "claim_id": F.nullif(F.btrim(F.col("claim_id"), F.lit(TRIM_CHARS)), F.lit("")),
            "policy_id": F.nullif(F.btrim(F.col("policy_id"), F.lit(TRIM_CHARS)), F.lit("")),
        }
    )
    return trimmed.filter(
        F.col("claim_id").isNotNull()
        & ~F.upper(F.col("claim_id")).rlike(r"^(?:GRAND\s+|SUB)?TOTAL\b")
    )


def normalize_claim_inputs(df: DataFrame) -> DataFrame:
    """Parse DECIMAL(12, 2) monetary amounts and cast claim_date safely."""
    parsed_money = parse_currency_columns(df, list(MONEY_COLUMNS), negative_as_null=False)
    cleaned_date = F.nullif(F.btrim(F.col("claim_date"), F.lit(TRIM_CHARS)), F.lit(""))
    return parsed_money.withColumn("claim_date", F.try_to_date(cleaned_date, "yyyy-MM-dd"))


def build_policy_binder_lookup(
    active_policies_df: DataFrame,
    history_policies_df: DataFrame,
) -> DataFrame:
    """Build a Silver-only binder lookup combining active SCD1 rows and closed SCD2 history."""
    active_binders = active_policies_df.select(
        F.col("policy_id"),
        F.coalesce(F.col("region"), F.lit("UNKNOWN")).alias("region"),
        F.lit(True).alias("is_active"),
        F.lit(None).cast(DateType()).alias("policy_end_date"),
    ).dropDuplicates(["policy_id"])

    hist_window = Window.partitionBy("policy_id").orderBy(F.col("__START_AT").desc_nulls_last())
    closed_binders = (
        history_policies_df.join(
            active_binders.select("policy_id"), on="policy_id", how="left_anti"
        )
        .withColumn("_hist_rn", F.row_number().over(hist_window))
        .filter(F.col("_hist_rn") == 1)
        .select(
            F.col("policy_id"),
            F.coalesce(F.col("region"), F.lit("UNKNOWN")).alias("region"),
            F.lit(False).alias("is_active"),
            F.to_date(F.convert_timezone(None, F.lit("UTC"), F.col("__END_AT"))).alias(
                "policy_end_date"
            ),
        )
    )
    return active_binders.unionByName(closed_binders)


def classify_claim_records(
    df: DataFrame,
    policy_binders: DataFrame,
    *,
    tolerance: Decimal = Decimal("0.01"),
    min_confidence: float = 0.85,
) -> DataFrame:
    """Normalize claim fields, join Silver policy binders, and classify quarantine reasons."""
    normalized = normalize_claim_inputs(df)
    joined = normalized.join(F.broadcast(policy_binders), on="policy_id", how="left")

    paid = F.col("paid_amount")
    reserve = F.col("reserve_amount")
    incurred = F.col("incurred_amount")
    conf = F.col("min_confidence")

    any_null_amount = paid.isNull() | reserve.isNull() | incurred.isNull()
    any_negative_amount = (paid < 0) | (reserve < 0) | (incurred < 0)
    math_mismatch = F.abs((paid + reserve) - incurred) > F.lit(tolerance).cast(DECIMAL_MONEY_TYPE)
    low_confidence = conf.isNull() | F.isnan(conf) | (conf < F.lit(float(min_confidence)))
    invalid_binder = F.col("is_active").isNull() | (
        ~F.col("is_active")
        & (
            F.col("claim_date").isNull()
            | F.col("policy_end_date").isNull()
            | (F.col("claim_date") > F.col("policy_end_date"))
        )
    )
    quarantine_reason = (
        F.when(any_null_amount, F.lit("NULL_OR_MALFORMED_AMOUNT"))
        .when(any_negative_amount, F.lit("NEGATIVE_AMOUNT"))
        .when(math_mismatch, F.lit("MATH_RECONCILIATION_MISMATCH"))
        .when(low_confidence, F.lit("LOW_EXTRACTION_CONFIDENCE"))
        .when(invalid_binder, F.lit("UNKNOWN_POLICY_ID"))
        .otherwise(F.lit(None).cast(StringType()))
    )
    return joined.withColumns(
        {
            "region": F.coalesce(F.col("region"), F.lit("UNKNOWN")),
            "quarantine_reason": quarantine_reason,
            "validation_status": F.when(quarantine_reason.isNull(), F.lit("VALID")).otherwise(
                F.lit("QUARANTINED")
            ),
        }
    ).drop("is_active", "policy_end_date")


def deduplicate_claims(df: DataFrame) -> DataFrame:
    """Keep the most recently extracted occurrence for each claim_id."""
    dedup_window = Window.partitionBy("claim_id").orderBy(
        F.col("extracted_at").desc_nulls_last(),
        F.col("source_path").desc(),
        F.col("claim_pos").asc_nulls_last(),
    )
    return (
        df.withColumn("_dedup_rn", F.row_number().over(dedup_window))
        .filter(F.col("_dedup_rn") == 1)
        .drop("_dedup_rn")
    )


def add_policy_claim_windows(df: DataFrame) -> DataFrame:
    """Compute per-policy claim sequence, count, and cumulative incurred in one pass."""
    return df.sparkSession.sql(
        """
        SELECT
          *,
          CASE
            WHEN validation_status = 'VALID' AND policy_id IS NOT NULL
            THEN ROW_NUMBER() OVER (
              PARTITION BY policy_id, (validation_status = 'VALID' AND policy_id IS NOT NULL)
              ORDER BY claim_date ASC NULLS LAST, claim_id ASC
            )
            ELSE CAST(NULL AS INT)
          END AS policy_claim_seq,
          CASE
            WHEN validation_status = 'VALID' AND policy_id IS NOT NULL
            THEN COUNT(*) OVER (
              PARTITION BY policy_id, (validation_status = 'VALID' AND policy_id IS NOT NULL)
            )
            ELSE CAST(NULL AS BIGINT)
          END AS policy_claim_count,
          CASE
            WHEN validation_status = 'VALID' AND policy_id IS NOT NULL
            THEN CAST(
              SUM(COALESCE(incurred_amount, 0.00)) OVER (
                PARTITION BY policy_id, (validation_status = 'VALID' AND policy_id IS NOT NULL)
                ORDER BY claim_date ASC NULLS LAST, claim_id ASC
                ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
              ) AS DECIMAL(12, 2)
            )
            ELSE CAST(NULL AS DECIMAL(12, 2))
          END AS cumulative_policy_incurred
        FROM {claims}
        """,
        claims=df,
    )


def reconcile_claims_job(
    spark: SparkSession,
    catalog: str,
    schema: str,
    *,
    tolerance: Decimal = Decimal("0.01"),
    min_confidence: float = 0.85,
) -> DataFrame:
    """Execute end-to-end claim reconciliation and Single-Writer MERGE into silver_claims."""
    fq_prefix = f"{_quote_ident(catalog)}.{_quote_ident(schema)}"
    bronze_claims = spark.table(f"{fq_prefix}.`bronze_extracted_claims`")
    active_policies = spark.table(f"{fq_prefix}.`silver_policy_submissions`")
    history_policies = spark.table(f"{fq_prefix}.`silver_policy_history`")

    binders_df = build_policy_binder_lookup(active_policies, history_policies)
    filtered = filter_non_claim_rows(bronze_claims)
    deduped = deduplicate_claims(filtered)
    classified = classify_claim_records(
        deduped,
        binders_df,
        tolerance=tolerance,
        min_confidence=min_confidence,
    )
    windowed = add_policy_claim_windows(classified)
    staged = (
        windowed.withColumnRenamed("extracted_at", "source_extracted_at")
        .withColumn("reconciled_at", F.current_timestamp())
        .select(*SILVER_CLAIMS_COLUMNS)
    )

    spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS {fq_prefix}.`silver_claims` (
          claim_id STRING NOT NULL,
          policy_id STRING,
          region STRING,
          claim_date DATE,
          paid_amount DECIMAL(12, 2),
          reserve_amount DECIMAL(12, 2),
          incurred_amount DECIMAL(12, 2),
          loss_description STRING,
          validation_status STRING NOT NULL,
          quarantine_reason STRING,
          min_confidence DOUBLE,
          citation_ids STRING,
          citations_json STRING,
          source_path STRING NOT NULL,
          source_extracted_at TIMESTAMP NOT NULL,
          policy_claim_seq INT,
          policy_claim_count BIGINT,
          cumulative_policy_incurred DECIMAL(12, 2),
          reconciled_at TIMESTAMP NOT NULL
        ) USING DELTA CLUSTER BY (policy_id)
        """
    )

    staged.createOrReplaceTempView("_staged_silver_claims")
    unchanged_pred = " AND ".join(
        f"target.{col_name} <=> source.{col_name}" for col_name in _SILVER_CLAIMS_COMPARE_COLS
    )
    spark.sql(
        f"""
        MERGE INTO {fq_prefix}.`silver_claims` AS target
        USING _staged_silver_claims AS source
        ON target.claim_id = source.claim_id
        WHEN MATCHED AND NOT ({unchanged_pred}) THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
        WHEN NOT MATCHED BY SOURCE THEN DELETE
        """
    )
    return staged


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    """Parse and validate CLI arguments for Serverless spark_python_task execution."""
    parser = argparse.ArgumentParser(
        description="Reconcile extracted Loss Run claims into silver_claims."
    )
    parser.add_argument("--catalog", required=True, help="Target Unity Catalog name.")
    parser.add_argument("--schema", required=True, help="Target Unity Catalog schema name.")
    parser.add_argument("--tolerance", default="0.01", help="Allowed math rounding delta (>= 0).")
    parser.add_argument(
        "--min-confidence",
        type=float,
        default=0.85,
        help="Minimum extraction confidence score in [0.0, 1.0].",
    )
    args = parser.parse_args(argv)

    parsed_tol = parse_decimal(args.tolerance)
    if parsed_tol is None or parsed_tol < Decimal("0.00"):
        parser.error(f"--tolerance must be a finite non-negative decimal, got {args.tolerance!r}")
    args.tolerance = parsed_tol

    if not math.isfinite(args.min_confidence) or not (0.0 <= args.min_confidence <= 1.0):
        parser.error(f"--min-confidence must be within [0.0, 1.0], got {args.min_confidence!r}")
    return args


def main(argv: list[str] | None = None) -> None:
    """CLI entrypoint invoked by Databricks Workflows spark_python_task."""
    args = parse_args(argv)
    spark = SparkSession.getActiveSession() or SparkSession.builder.getOrCreate()
    reconcile_claims_job(
        spark,
        catalog=args.catalog,
        schema=args.schema,
        tolerance=args.tolerance,
        min_confidence=args.min_confidence,
    )


if __name__ == "__main__":
    main()
