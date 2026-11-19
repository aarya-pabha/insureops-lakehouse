"""Lakeflow Spark Declarative Pipeline (SDP) and Auto CDC Bronze-to-Silver flow.

Uses November 2026 ``pyspark.pipelines`` (``dp``) APIs with explicit catalog
and schema binding, publishing expectation telemetry into ``sdp_event_log``.
"""

from pyspark import pipelines as dp
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.types import StructType

from src.pipelines.transforms import (
    POLICY_EXPECTATIONS,
    POLICY_RAW_SCHEMA,
    SOV_DROP_EXPECTATIONS,
    SOV_RAW_SCHEMA,
    SOV_WARN_EXPECTATIONS,
    clean_policy_events,
    clean_sov_assets,
)

spark = SparkSession.getActiveSession() or SparkSession.builder.getOrCreate()


def _read_landing_csv_stream(schema: StructType, subfolder: str) -> DataFrame:
    """Read staged CSV files from UC Volume landing folders via Auto Loader."""
    volume_path = (spark.conf.get("volume_path", "") or "").strip().rstrip("/")
    if not volume_path:
        raise ValueError("Missing required Spark pipeline configuration: 'volume_path'")
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("pathGlobFilter", "*.csv")
        .option("header", "true")
        .option("rescuedDataColumn", "_rescued_data")
        .schema(schema)
        .load(f"{volume_path}/{subfolder}")
    )


@dp.table(
    name="bronze_policy_events",
    comment="Raw CSV policy and endorsement events ingested from UC Volume via Auto Loader.",
    table_properties={"quality": "bronze"},
)
def bronze_policy_events() -> DataFrame:
    """Ingest raw policy initial and endorsement CSV feeds as all-STRING Bronze events."""
    return _read_landing_csv_stream(POLICY_RAW_SCHEMA, "policies")


@dp.temporary_view(
    name="policy_events_cleaned",
    comment="Cleaned policy CDC stream enforcing drop invariants before Auto CDC.",
)
@dp.expect_all_or_drop(POLICY_EXPECTATIONS)
def policy_events_cleaned() -> DataFrame:
    """Clean policy events and drop malformed, negative, or rescued CDC records."""
    return clean_policy_events(spark.readStream.table("bronze_policy_events"))


dp.create_streaming_table(
    name="silver_policy_submissions",
    comment="Current active commercial policies maintained via Auto CDC SCD Type 1.",
    table_properties={"quality": "silver"},
)

dp.create_auto_cdc_flow(
    target="silver_policy_submissions",
    source="policy_events_cleaned",
    keys=["policy_id"],
    sequence_by="updated_at",
    apply_as_deletes="op = 'DELETE'",
    except_column_list=["op", "_rescued_data"],
    stored_as_scd_type=1,
)

dp.create_streaming_table(
    name="silver_policy_history",
    comment=(
        "Full SCD Type 2 policy version history "
        "(including closed cancellations via __END_AT, excluding PII)."
    ),
    table_properties={"quality": "silver"},
)

dp.create_auto_cdc_flow(
    target="silver_policy_history",
    source="policy_events_cleaned",
    keys=["policy_id"],
    sequence_by="updated_at",
    apply_as_deletes="op = 'DELETE'",
    except_column_list=["op", "_rescued_data", "insured_ssn", "broker_email"],
    stored_as_scd_type=2,
)


@dp.table(
    name="bronze_sov_assets",
    comment="Raw CSV Statement of Values asset feeds ingested from UC Volume via Auto Loader.",
    table_properties={"quality": "bronze"},
)
def bronze_sov_assets() -> DataFrame:
    """Ingest raw Statement of Values (SOV) CSV files as all-STRING Bronze rows."""
    return _read_landing_csv_stream(SOV_RAW_SCHEMA, "sov_assets")


@dp.temporary_view(
    name="sov_assets_cleaned",
    comment="Cleaned SOV asset stream enforcing drop invariants and optional amount warnings.",
)
@dp.expect_all_or_drop(SOV_DROP_EXPECTATIONS)
@dp.expect_all(SOV_WARN_EXPECTATIONS)
def sov_assets_cleaned() -> DataFrame:
    """Clean SOV asset columns and apply structural drop and warning expectations."""
    return clean_sov_assets(spark.readStream.table("bronze_sov_assets"))


@dp.table(
    name="silver_sov_assets",
    comment="Validated Silver Statement of Values (SOV) commercial property exposures.",
    table_properties={"quality": "silver"},
)
def silver_sov_assets() -> DataFrame:
    """Persist validated Silver SOV assets after stripping the Auto Loader rescued column."""
    return spark.readStream.table("sov_assets_cleaned").drop("_rescued_data")
