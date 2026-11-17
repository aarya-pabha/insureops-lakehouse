"""Pure PySpark 4.x transformations and shared Lakeflow expectation rules.

This module intentionally avoids importing ``pyspark.pipelines`` so all data
cleaning logic and expectation SQL expressions can be unit-tested offline on
local PySpark 4.3 with zero cloud compute cost.
"""

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType, StringType, StructField, StructType

from src.common.financials import TRIM_CHARS, parse_currency_columns

POLICY_TEXT_COLS: list[str] = [
    "policy_id",
    "insured_name",
    "broker_name",
    "broker_email",
    "insured_ssn",
    "region",
    "coverage_line",
]
POLICY_UPPER_TEXT_COLS: list[str] = ["currency", "op"]
POLICY_MONEY_COLS: list[str] = ["written_premium", "tiv_amount", "limit_amount"]

SOV_TEXT_COLS: list[str] = ["asset_id", "policy_id", "location_code", "region"]
SOV_MONEY_COLS: list[str] = ["building_value", "contents_value", "bi_value"]

POLICY_RAW_SCHEMA = StructType(
    [
        StructField("policy_id", StringType(), nullable=True),
        StructField("insured_name", StringType(), nullable=True),
        StructField("broker_name", StringType(), nullable=True),
        StructField("broker_email", StringType(), nullable=True),
        StructField("insured_ssn", StringType(), nullable=True),
        StructField("region", StringType(), nullable=True),
        StructField("policy_year", StringType(), nullable=True),
        StructField("coverage_line", StringType(), nullable=True),
        StructField("written_premium", StringType(), nullable=True),
        StructField("tiv_amount", StringType(), nullable=True),
        StructField("limit_amount", StringType(), nullable=True),
        StructField("currency", StringType(), nullable=True),
        StructField("op", StringType(), nullable=True),
        StructField("updated_at", StringType(), nullable=True),
    ]
)

SOV_RAW_SCHEMA = StructType(
    [
        StructField("asset_id", StringType(), nullable=True),
        StructField("policy_id", StringType(), nullable=True),
        StructField("location_code", StringType(), nullable=True),
        StructField("region", StringType(), nullable=True),
        StructField("building_value", StringType(), nullable=True),
        StructField("contents_value", StringType(), nullable=True),
        StructField("bi_value", StringType(), nullable=True),
        StructField("updated_at", StringType(), nullable=True),
    ]
)

POLICY_EXPECTATIONS: dict[str, str] = {
    "no_rescued_data": "_rescued_data IS NULL",
    "valid_policy_id": "policy_id IS NOT NULL",
    "valid_operation": "op IN ('INSERT', 'UPDATE', 'DELETE')",
    "valid_updated_at": "updated_at IS NOT NULL",
    "valid_premium": "op = 'DELETE' OR (written_premium IS NOT NULL AND written_premium > 0)",
    "valid_tiv": "op = 'DELETE' OR (tiv_amount IS NOT NULL AND tiv_amount > 0)",
    "valid_limit": "op = 'DELETE' OR (limit_amount IS NOT NULL AND limit_amount > 0)",
}

SOV_DROP_EXPECTATIONS: dict[str, str] = {
    "no_rescued_data": "_rescued_data IS NULL",
    "valid_asset_id": "asset_id IS NOT NULL",
    "valid_policy_id": "policy_id IS NOT NULL",
    "valid_updated_at": "updated_at IS NOT NULL",
    "valid_building_value": "building_value IS NOT NULL AND building_value >= 0",
}

SOV_WARN_EXPECTATIONS: dict[str, str] = {
    "valid_contents_value": "contents_value IS NOT NULL AND contents_value >= 0",
    "valid_bi_value": "bi_value IS NOT NULL AND bi_value >= 0",
}


def _clean_text_expr(col_name: str, *, uppercase: bool = False) -> Column:
    """Strip extended CSV whitespace (including NBSP/CR/tab) and map blanks to NULL."""
    cleaned = F.nullif(F.btrim(F.col(f"`{col_name}`"), F.lit(TRIM_CHARS)), F.lit(""))
    return F.upper(cleaned) if uppercase else cleaned


def _apply_column_transforms(df: DataFrame, transforms: dict[str, Column]) -> DataFrame:
    """Validate expected columns exist and apply one unified withColumns projection."""
    missing = [col_name for col_name in transforms if col_name not in df.columns]
    if missing:
        raise ValueError(f"Missing required columns: {missing}")
    return df.withColumns(transforms)


def clean_policy_events(df: DataFrame) -> DataFrame:
    """Normalize policy CDC events, timestamps, policy_year, and money columns.

    Preserves pass-through CDC metadata columns such as ``_rescued_data`` so
    Lakeflow SDP can evaluate ``POLICY_EXPECTATIONS`` before Auto CDC strips them.
    """
    transforms: dict[str, Column] = {
        **{col_name: _clean_text_expr(col_name) for col_name in POLICY_TEXT_COLS},
        **{
            col_name: _clean_text_expr(col_name, uppercase=True)
            for col_name in POLICY_UPPER_TEXT_COLS
        },
        "policy_year": _clean_text_expr("policy_year").try_cast(IntegerType()),
        "updated_at": F.try_to_timestamp(_clean_text_expr("updated_at")),
    }
    return parse_currency_columns(
        _apply_column_transforms(df, transforms),
        POLICY_MONEY_COLS,
        negative_as_null=True,
    )


def clean_sov_assets(df: DataFrame) -> DataFrame:
    """Normalize Statement of Values (SOV) asset fields, timestamps, and values.

    Preserves pass-through columns such as ``_rescued_data`` so Lakeflow SDP can
    enforce ``SOV_DROP_EXPECTATIONS`` and ``SOV_WARN_EXPECTATIONS`` prior to Silver.
    """
    transforms: dict[str, Column] = {
        **{col_name: _clean_text_expr(col_name) for col_name in SOV_TEXT_COLS},
        "updated_at": F.try_to_timestamp(_clean_text_expr("updated_at")),
    }
    return parse_currency_columns(
        _apply_column_transforms(df, transforms),
        SOV_MONEY_COLS,
        negative_as_null=True,
    )
