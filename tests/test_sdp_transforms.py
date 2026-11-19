"""Offline PySpark 4.x unit tests for Milestone 2 SDP transforms and expectations."""

import ast
import csv
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path

import pytest
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DecimalType,
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from data.generate_samples import generate_all_samples
from src.pipelines.transforms import (
    POLICY_EXPECTATIONS,
    POLICY_RAW_SCHEMA,
    SOV_DROP_EXPECTATIONS,
    SOV_RAW_SCHEMA,
    SOV_WARN_EXPECTATIONS,
    clean_policy_events,
    clean_sov_assets,
)


def _epoch_seconds(year: int, month: int, day: int, hour: int, minute: int) -> int:
    return int(datetime(year, month, day, hour, minute, tzinfo=UTC).timestamp())


def _with_rescued_schema(base_schema: StructType) -> StructType:
    return StructType([*base_schema.fields, StructField("_rescued_data", StringType(), True)])


def _load_csv_df(
    spark_session: SparkSession,
    csv_dir: Path,
    base_schema: StructType,
) -> DataFrame:
    """Read generated CSVs with stdlib csv so local Spark avoids Windows winutils I/O."""
    rows: list[tuple[str | None, ...]] = []
    for csv_path in sorted(csv_dir.glob("*.csv")):
        with csv_path.open("r", encoding="utf-8", newline="") as handle:
            reader = csv.reader(handle)
            next(reader, None)
            rows.extend((*record, None) for record in reader)
    return spark_session.createDataFrame(rows, schema=_with_rescued_schema(base_schema))


def _apply_expectations(df: DataFrame, rules: dict[str, str]) -> DataFrame:
    filtered = df
    for sql_predicate in rules.values():
        filtered = filtered.filter(F.expr(sql_predicate))
    return filtered


@pytest.fixture(scope="module")
def generated_samples_dir(tmp_path_factory: pytest.TempPathFactory) -> Path:
    """Generate seeded sample CSVs in a temp directory so tests stay CI-independent."""
    target_dir = tmp_path_factory.mktemp("m2_samples")
    generate_all_samples(target_dir, seed=42)
    return target_dir


def test_clean_policy_events_sample_fixtures(
    spark_session: SparkSession,
    generated_samples_dir: Path,
) -> None:
    """Clean all 18 generated policy events into ANSI-safe types and DECIMAL(12, 2)."""
    raw_df = _load_csv_df(spark_session, generated_samples_dir / "policies", POLICY_RAW_SCHEMA)

    cleaned = clean_policy_events(raw_df)
    assert cleaned.count() == 18
    assert "_rescued_data" in cleaned.columns

    schema_map = {field.name: field.dataType for field in cleaned.schema.fields}
    assert schema_map["policy_year"] == IntegerType()
    assert schema_map["updated_at"] == TimestampType()
    assert schema_map["written_premium"] == DecimalType(12, 2)
    assert schema_map["tiv_amount"] == DecimalType(12, 2)
    assert schema_map["limit_amount"] == DecimalType(12, 2)
    assert cleaned.filter(F.col("updated_at").isNull()).count() == 0

    rows = cleaned.select(
        "policy_id",
        "policy_year",
        "written_premium",
        "op",
    ).collect()
    by_pol_op = {(row["policy_id"], row["op"]): row for row in rows}

    assert by_pol_op[("POL-1001", "INSERT")]["written_premium"] == Decimal("125000.50")
    assert by_pol_op[("POL-1001", "INSERT")]["policy_year"] == 2026
    assert by_pol_op[("POL-1002", "UPDATE")]["written_premium"] == Decimal("104500.00")
    assert by_pol_op[("POL-1003", "INSERT")]["written_premium"] == Decimal("125.50")
    assert by_pol_op[("POL-1009", "INSERT")]["written_premium"] is None
    assert by_pol_op[("POL-1012", "INSERT")]["written_premium"] is None


def test_clean_policy_events_dirty_and_blank_inputs(spark_session: SparkSession) -> None:
    """Coerce blank strings, dirty years, malformed timestamps, and messy ops safely."""
    dirty_rows = [
        (
            "   ",
            " Acme Corp ",
            " Broker ",
            " a@b.com ",
            " 123-45-6789 ",
            " us-ny ",
            "20XX",
            " Cyber ",
            "INVALID",
            "$500,000.00",
            "$100,000.00",
            " usd ",
            " delete ",
            "not-a-timestamp",
            '{"extra": "bad"}',
        ),
        (
            " POL-999 ",
            "",
            "",
            "",
            "",
            " eu-de ",
            "  ",
            "",
            "$1,250.00",
            "$50,000.00",
            "$25,000.00",
            " eur ",
            " update ",
            "   ",
            None,
        ),
        (
            "POL-CRLF\r",
            "NBSP Insured\u00a0",
            "Broker",
            "b@c.com",
            "111-11-1111",
            "US-TX\t",
            "2026\u00a0",
            "Property",
            "$2,000.00",
            "$10,000.00",
            "$5,000.00",
            " usd\t",
            "insert\r",
            "2026-10-01T10:00:00Z\u00a0",
            None,
        ),
        (
            "\t\u00a0",
            "Blank Tab Key",
            "Broker",
            "c@d.com",
            "222-22-2222",
            "US-NY",
            "2026",
            "Cyber",
            "$100.00",
            "$500.00",
            "$200.00",
            "USD",
            "INSERT",
            "2026-10-01T10:00:00Z",
            None,
        ),
    ]
    raw_df = spark_session.createDataFrame(
        dirty_rows, schema=_with_rescued_schema(POLICY_RAW_SCHEMA)
    )

    cleaned = clean_policy_events(raw_df)
    first, second, crlf_row, tab_key_row = cleaned.collect()

    assert first["policy_id"] is None
    assert first["region"] == "us-ny"
    assert first["policy_year"] is None
    assert first["written_premium"] is None
    assert first["currency"] == "USD"
    assert first["op"] == "DELETE"
    assert first["updated_at"] is None
    assert first["_rescued_data"] == '{"extra": "bad"}'

    assert second["policy_id"] == "POL-999"
    assert second["insured_name"] is None
    assert second["policy_year"] is None
    assert second["currency"] == "EUR"
    assert second["op"] == "UPDATE"
    assert second["updated_at"] is None

    assert crlf_row["policy_id"] == "POL-CRLF"
    assert crlf_row["insured_name"] == "NBSP Insured"
    assert crlf_row["region"] == "US-TX"
    assert crlf_row["policy_year"] == 2026
    assert crlf_row["currency"] == "USD"
    assert crlf_row["op"] == "INSERT"
    assert crlf_row["updated_at"] is not None
    assert (
        _apply_expectations(
            cleaned.filter(F.col("policy_id") == "POL-CRLF"), POLICY_EXPECTATIONS
        ).count()
        == 1
    )

    assert tab_key_row["policy_id"] is None
    assert (
        _apply_expectations(
            cleaned.filter(F.col("insured_name") == "Blank Tab Key"), POLICY_EXPECTATIONS
        ).count()
        == 0
    )


def test_policy_expectations_and_cdc_fixture_invariants(
    spark_session: SparkSession,
    generated_samples_dir: Path,
) -> None:
    """Evaluate shared POLICY_EXPECTATIONS and verify endorsement timestamp ordering."""
    raw_df = _load_csv_df(spark_session, generated_samples_dir / "policies", POLICY_RAW_SCHEMA)
    cleaned = clean_policy_events(raw_df)
    valid_events = _apply_expectations(cleaned, POLICY_EXPECTATIONS)

    assert valid_events.count() == 16
    dropped_ids = {
        row["policy_id"] for row in cleaned.subtract(valid_events).select("policy_id").collect()
    }
    assert dropped_ids == {"POL-1009", "POL-1012"}

    ts_rows = {
        (row["policy_id"], row["op"]): row["ts_epoch"]
        for row in valid_events.select(
            "policy_id",
            "op",
            F.col("updated_at").cast("long").alias("ts_epoch"),
        ).collect()
    }
    assert ts_rows[("POL-1003", "INSERT")] == _epoch_seconds(2026, 10, 1, 10, 2)
    assert ts_rows[("POL-1003", "UPDATE")] == _epoch_seconds(2026, 9, 15, 8, 0)
    assert ts_rows[("POL-1003", "INSERT")] > ts_rows[("POL-1003", "UPDATE")]
    assert ts_rows[("POL-1011", "DELETE")] > ts_rows[("POL-1011", "INSERT")]

    # Non-null _rescued_data must drop; sparse DELETE tombstone must survive.
    extra_df = spark_session.createDataFrame(
        [
            (
                "POL-DEL-SPARSE",
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                "delete",
                "2026-10-20T00:00:00Z",
                None,
            ),
            (
                "POL-RESCUED",
                "Bad CSV",
                "Broker",
                "a@b.com",
                "000-00-0000",
                "US-NY",
                "2026",
                "Cyber",
                "$100.00",
                "$500.00",
                "$200.00",
                "USD",
                "INSERT",
                "2026-10-20T00:00:00Z",
                '{"unexpected": 1}',
            ),
        ],
        schema=_with_rescued_schema(POLICY_RAW_SCHEMA),
    )
    extra_valid = _apply_expectations(clean_policy_events(extra_df), POLICY_EXPECTATIONS)
    assert [row["policy_id"] for row in extra_valid.collect()] == ["POL-DEL-SPARSE"]


def test_clean_sov_assets_sample_fixtures_dirty_and_expectations(
    spark_session: SparkSession,
    generated_samples_dir: Path,
) -> None:
    """Clean all 18 SOV assets, keep optional warnings, and drop corrupt structural/rescued rows."""
    raw_df = _load_csv_df(spark_session, generated_samples_dir / "sov_assets", SOV_RAW_SCHEMA)
    cleaned = clean_sov_assets(raw_df)

    assert cleaned.count() == 18
    assert "_rescued_data" in cleaned.columns
    drop_passed = _apply_expectations(cleaned, SOV_DROP_EXPECTATIONS)
    assert drop_passed.count() == 18

    by_asset = {row["asset_id"]: row for row in drop_passed.collect()}
    assert by_asset["ASSET-003"]["bi_value"] == Decimal("0.00")
    assert by_asset["ASSET-017"]["contents_value"] is None
    assert by_asset["ASSET-018"]["bi_value"] is None

    # Validate warn-only expectation rules fail only on ASSET-017 contents and ASSET-018 BI.
    warned_contents = drop_passed.filter(
        f"NOT ({SOV_WARN_EXPECTATIONS['valid_contents_value']})"
    ).collect()
    warned_bi = drop_passed.filter(f"NOT ({SOV_WARN_EXPECTATIONS['valid_bi_value']})").collect()
    assert [row["asset_id"] for row in warned_contents] == ["ASSET-017"]
    assert [row["asset_id"] for row in warned_bi] == ["ASSET-018"]

    # Dirty blank, invalid timestamp, and rescued SOV records must be cleaned and dropped cleanly.
    dirty_df = spark_session.createDataFrame(
        [
            (
                "ASSET-OK",
                "POL-1",
                "LOC-1",
                "US-NY",
                "$100.00",
                "TBD",
                "  ",
                "2026-10-05T12:00:00Z",
                None,
            ),
            ("  ", "POL-1", "LOC-2", "US-NY", "$100.00", "$50.00", "$0.00", "bad-ts", None),
            (
                "ASSET-RESC",
                "POL-1",
                "LOC-3",
                "US-NY",
                "$100.00",
                "$50.00",
                "$0.00",
                "2026-10-05T12:00:00Z",
                '{"x":1}',
            ),
        ],
        schema=_with_rescued_schema(SOV_RAW_SCHEMA),
    )
    dirty_cleaned = clean_sov_assets(dirty_df)
    dirty_passed = _apply_expectations(dirty_cleaned, SOV_DROP_EXPECTATIONS)
    assert [row["asset_id"] for row in dirty_passed.collect()] == ["ASSET-OK"]


def _get_call_name(node: ast.Call) -> str | None:
    if isinstance(node.func, ast.Attribute) and isinstance(node.func.value, ast.Name):
        return f"{node.func.value.id}.{node.func.attr}"
    if isinstance(node.func, ast.Name):
        return node.func.id
    return None


def _get_arg_value(call: ast.Call, kw_name: str, pos_index: int) -> object | None:
    for kw in call.keywords:
        if kw.arg == kw_name:
            return ast.literal_eval(kw.value)
    if len(call.args) > pos_index:
        return ast.literal_eval(call.args[pos_index])
    return None


def test_sdp_medallion_ast_contracts() -> None:
    """Verify Lakeflow SDP Auto CDC wiring, rescued column stripping, and modern syntax."""
    sdp_path = Path(__file__).resolve().parents[1] / "src" / "pipelines" / "sdp_medallion.py"
    source_text = sdp_path.read_text(encoding="utf-8")
    tree = ast.parse(source_text, filename=str(sdp_path))

    assert not any(
        isinstance(node, ast.Constant) and isinstance(node.value, str) and "LIVE." in node.value
        for node in ast.walk(tree)
    )
    assert "@dp.streaming_table" not in source_text
    assert "cloudFiles.schemaLocation" not in source_text
    assert "noqa" not in source_text

    calls = [node for node in ast.walk(tree) if isinstance(node, ast.Call)]
    create_table_calls = [
        call for call in calls if _get_call_name(call) == "dp.create_streaming_table"
    ]
    cdc_calls = [call for call in calls if _get_call_name(call) == "dp.create_auto_cdc_flow"]

    assert len(create_table_calls) == 2
    created_names = {_get_arg_value(call, "name", 0) for call in create_table_calls}
    assert created_names == {"silver_policy_submissions", "silver_policy_history"}

    assert len(cdc_calls) == 2
    cdc_by_target = {_get_arg_value(call, "target", 0): call for call in cdc_calls}
    assert set(cdc_by_target) == {"silver_policy_submissions", "silver_policy_history"}
    for target_name, expected_scd, expected_except_cols in (
        ("silver_policy_submissions", (1, "1"), {"op", "_rescued_data"}),
        (
            "silver_policy_history",
            (2, "2"),
            {"op", "_rescued_data", "insured_ssn", "broker_email"},
        ),
    ):
        cdc_call = cdc_by_target[target_name]
        assert _get_arg_value(cdc_call, "source", 1) == "policy_events_cleaned"
        assert _get_arg_value(cdc_call, "keys", 2) == ["policy_id"]
        assert _get_arg_value(cdc_call, "sequence_by", 3) == "updated_at"
        assert _get_arg_value(cdc_call, "apply_as_deletes", 4) == "op = 'DELETE'"
        assert set(_get_arg_value(cdc_call, "except_column_list", 5) or []) == expected_except_cols
        assert _get_arg_value(cdc_call, "stored_as_scd_type", 6) in expected_scd

    fn_defs = {node.name: node for node in ast.walk(tree) if isinstance(node, ast.FunctionDef)}
    assert {
        "_read_landing_csv_stream",
        "bronze_policy_events",
        "policy_events_cleaned",
        "bronze_sov_assets",
        "sov_assets_cleaned",
        "silver_sov_assets",
    }.issubset(fn_defs)

    csv_option_pairs = [
        tuple(arg.value for arg in call.args)
        for call in ast.walk(fn_defs["_read_landing_csv_stream"])
        if isinstance(call, ast.Call)
        and isinstance(call.func, ast.Attribute)
        and call.func.attr == "option"
        and len(call.args) == 2
        and all(isinstance(arg, ast.Constant) for arg in call.args)
    ]
    assert ("pathGlobFilter", "*.csv") in csv_option_pairs

    def _dec_names(fn_name: str) -> list[str | None]:
        return [
            _get_call_name(dec)
            for dec in fn_defs[fn_name].decorator_list
            if isinstance(dec, ast.Call)
        ]

    assert _dec_names("bronze_policy_events") == ["dp.table"]
    assert _dec_names("policy_events_cleaned") == ["dp.temporary_view", "dp.expect_all_or_drop"]
    assert _dec_names("bronze_sov_assets") == ["dp.table"]
    assert _dec_names("sov_assets_cleaned") == [
        "dp.temporary_view",
        "dp.expect_all_or_drop",
        "dp.expect_all",
    ]
    assert _dec_names("silver_sov_assets") == ["dp.table"]

    silver_sov_drops = [
        call
        for call in ast.walk(fn_defs["silver_sov_assets"])
        if isinstance(call, ast.Call)
        and isinstance(call.func, ast.Attribute)
        and call.func.attr == "drop"
        and any(isinstance(arg, ast.Constant) and arg.value == "_rescued_data" for arg in call.args)
    ]
    assert len(silver_sov_drops) == 1
