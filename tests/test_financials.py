"""Offline Python and PySpark 4.3 ANSI tests for src.common.financials."""

from __future__ import annotations

from decimal import Decimal

import pytest
from pyspark.sql import Row
from pyspark.sql.types import (
    DecimalType,
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)


def test_financials_constants_match_contract() -> None:
    """Verify public exports and DECIMAL(12, 2) contract constants."""
    from src.common import DECIMAL_MONEY_TYPE
    from src.common.financials import (
        COMMA_DEC_BODY_PATTERN,
        MAX_DECIMAL_12_2,
        US_NUMERIC_BODY_PATTERN,
    )

    assert DecimalType(12, 2) == DECIMAL_MONEY_TYPE
    assert Decimal("9999999999.99") == MAX_DECIMAL_12_2
    assert US_NUMERIC_BODY_PATTERN
    assert COMMA_DEC_BODY_PATTERN


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ("$125,000.50", Decimal("125000.50")),
        ("€98,400.00", Decimal("98400.00")),
        ("£1,200.5", Decimal("1200.50")),
        ("EUR 10,000.00", Decimal("10000.00")),
        ("EUR10,000.00", Decimal("10000.00")),
        ("USD $500.00", Decimal("500.00")),
        ("USD$500.00", Decimal("500.00")),
        ("-EUR 500.00", Decimal("-500.00")),
        ("-EUR500.00", Decimal("-500.00")),
        ("EUR -500.00", Decimal("-500.00")),
        ("EUR-500.00", Decimal("-500.00")),
        ("(EUR 1,200.00)", Decimal("-1200.00")),
        ("EUR (1,200.00)", Decimal("-1200.00")),
        ("10,000.00 EUR", Decimal("10000.00")),
        ("$500.00USD", Decimal("500.00")),
        ("(1,200.00)", Decimal("-1200.00")),
        ("($1,200.00)", Decimal("-1200.00")),
        ("(€98,400.50)", Decimal("-98400.50")),
        ("( $ 1,200.00 )", Decimal("-1200.00")),
        ("\u00a0$1,200.50\u00a0", Decimal("1200.50")),
        ("-$500.00", Decimal("-500.00")),
        ("$-500.00", Decimal("-500.00")),
        ("- 500.00", Decimal("-500.00")),
        ("125,50", Decimal("125.50")),
        ("1,200", Decimal("1200.00")),
        ("1.200", Decimal("1.20")),
        ("(0.00)", Decimal("0.00")),
        ("-0.00", Decimal("0.00")),
        ("-0.001", Decimal("0.00")),
        ("12.345", Decimal("12.35")),
        ("1.005", Decimal("1.01")),
        ("9999999999.99", Decimal("9999999999.99")),
        ("-9999999999.99", Decimal("-9999999999.99")),
        (0, Decimal("0.00")),
        (125, Decimal("125.00")),
        (-42, Decimal("-42.00")),
        (0.1, Decimal("0.10")),
        (-0.0, Decimal("0.00")),
        (12.345, Decimal("12.35")),
        (Decimal("1.005"), Decimal("1.01")),
        (Decimal("-0.00"), Decimal("0.00")),
    ],
)
def test_parse_decimal_valid_values(
    raw: str | int | float | Decimal,
    expected: Decimal,
) -> None:
    """Parse valid string, int, float, and Decimal values with ROUND_HALF_UP."""
    from src.common.financials import parse_decimal

    result = parse_decimal(raw)
    assert result == expected
    assert isinstance(result, Decimal)
    assert result.as_tuple().exponent == -2
    if expected == Decimal("0.00"):
        assert not result.is_signed()


@pytest.mark.parametrize(
    "raw",
    [
        None,
        True,
        False,
        "",
        "   ",
        "\u00a0",
        "N/A",
        "n/a",
        "null",
        "None",
        "TBD",
        "-",
        "--",
        "((100))",
        "(-100)",
        "(-$100)",
        "(-EUR 100)",
        "EUR",
        "EUROPE 100",
        "--100",
        "123 456",
        "1,2345",
        "1.2.3",
        "$123abc",
        "12,345,67",
        "$",
        "10000000000.00",
        "-10000000000.00",
        float("nan"),
        float("inf"),
        float("-inf"),
        Decimal("NaN"),
        Decimal("Inf"),
        Decimal("-Inf"),
    ],
)
def test_parse_decimal_invalid_and_overflow_return_none(raw: object) -> None:
    """Reject bools, malformed currency strings, non-finite numbers, and overflows."""
    from src.common.financials import parse_decimal

    assert parse_decimal(raw) is None  # type: ignore[arg-type]


def test_parse_currency_columns_matches_parse_decimal_under_spark_ansi(spark_session) -> None:
    """Parse string edge cases in Spark 4.3 ANSI mode identically to parse_decimal."""
    from src.common import DECIMAL_MONEY_TYPE
    from src.common.financials import parse_currency_columns, parse_decimal

    assert spark_session.conf.get("spark.sql.ansi.enabled") == "true"

    cases = [
        "$125,000.50",
        "€98,400.00",
        "£1,200.5",
        "(1,200.00)",
        "($1,200.00)",
        "(€98,400.50)",
        "\u00a0$1,200.50\u00a0",
        "-$500.00",
        "$-500.00",
        "125,50",
        "1,200",
        "1.200",
        "1.005",
        "-0.005",
        "1.0049999999999",
        "9999999999.9949999999999",
        "(0.00)",
        "-0.001",
        "9999999999.99",
        "10000000000.00",
        "N/A",
        "((100))",
        "(-100)",
        "123 456",
        "1,2345",
        "1.2.3",
        "$123abc",
        "EUR 10,000.00",
        "EUR10,000.00",
        "USD $500.00",
        "-EUR 500.00",
        "-EUR500.00",
        "EUR -500.00",
        "(EUR 1,200.00)",
        "EUR (1,200.00)",
        "10,000.00 EUR",
        "$500.00USD",
        "(-EUR 100)",
        "EUR",
        "EUROPE 100",
        None,
    ]
    schema = StructType(
        [
            StructField("idx", IntegerType(), nullable=False),
            StructField("raw_amt", StringType(), nullable=True),
        ]
    )
    df = spark_session.createDataFrame(
        [Row(idx=i, raw_amt=val) for i, val in enumerate(cases)],
        schema=schema,
    )

    parsed_df = parse_currency_columns(df, ["raw_amt"], negative_as_null=False)
    assert parsed_df.schema["raw_amt"].dataType == DECIMAL_MONEY_TYPE

    rows = parsed_df.orderBy("idx").collect()
    for i, raw in enumerate(cases):
        actual = rows[i]["raw_amt"]
        expected = parse_decimal(raw)
        assert actual == expected, f"Drift at idx={i} raw={raw!r}: spark={actual!r} py={expected!r}"
        if expected == Decimal("0.00"):
            assert actual is not None and not actual.is_signed()


def test_parse_currency_columns_numeric_types_and_negative_as_null(spark_session) -> None:
    """Convert numeric Spark columns safely and null negatives only when requested."""
    from src.common import DECIMAL_MONEY_TYPE
    from src.common.financials import parse_currency_columns

    schema = StructType(
        [
            StructField("idx", IntegerType(), nullable=False),
            StructField("dbl_amt", DoubleType(), nullable=True),
            StructField("int_amt", IntegerType(), nullable=True),
            StructField("str_amt", StringType(), nullable=True),
        ]
    )
    df = spark_session.createDataFrame(
        [
            Row(idx=0, dbl_amt=1.0e8, int_amt=42, str_amt="$0.00"),
            Row(idx=1, dbl_amt=-50.0, int_amt=-5, str_amt="($100.00)"),
            Row(idx=2, dbl_amt=float("nan"), int_amt=None, str_amt="12.345"),
            Row(idx=3, dbl_amt=10000000000.0, int_amt=0, str_amt="(0.00)"),
            Row(idx=4, dbl_amt=float("inf"), int_amt=1, str_amt="1e5"),
        ],
        schema=schema,
    )

    kept = parse_currency_columns(df, ["dbl_amt", "int_amt", "str_amt"], negative_as_null=False)
    for col_name in ("dbl_amt", "int_amt", "str_amt"):
        assert kept.schema[col_name].dataType == DECIMAL_MONEY_TYPE

    kept_rows = kept.orderBy("idx").collect()
    assert kept_rows[0]["dbl_amt"] == Decimal("100000000.00")
    assert kept_rows[0]["int_amt"] == Decimal("42.00")
    assert kept_rows[0]["str_amt"] == Decimal("0.00")
    assert kept_rows[1]["dbl_amt"] == Decimal("-50.00")
    assert kept_rows[1]["int_amt"] == Decimal("-5.00")
    assert kept_rows[1]["str_amt"] == Decimal("-100.00")
    assert kept_rows[2]["dbl_amt"] is None
    assert kept_rows[2]["str_amt"] == Decimal("12.35")
    assert kept_rows[3]["dbl_amt"] is None
    assert kept_rows[3]["int_amt"] == Decimal("0.00")
    assert kept_rows[3]["str_amt"] == Decimal("0.00")
    assert kept_rows[4]["dbl_amt"] is None
    assert kept_rows[4]["str_amt"] is None

    nulled = parse_currency_columns(df, ["dbl_amt", "int_amt", "str_amt"], negative_as_null=True)
    nulled_rows = nulled.orderBy("idx").collect()
    assert nulled_rows[0]["str_amt"] == Decimal("0.00")
    assert nulled_rows[1]["dbl_amt"] is None
    assert nulled_rows[1]["int_amt"] is None
    assert nulled_rows[1]["str_amt"] is None
    assert nulled_rows[3]["str_amt"] == Decimal("0.00")


def test_parse_currency_columns_high_precision_decimal_dots_and_plan_size(spark_session) -> None:
    """Avoid double-rounding on Decimal(22, 12), escape dotted names, and keep plans compact."""
    from src.common.financials import parse_currency_columns

    schema = StructType(
        [
            StructField("idx", IntegerType(), nullable=False),
            StructField("high_dec", DecimalType(22, 12), nullable=True),
            StructField("raw.amt", StringType(), nullable=True),
            StructField("extra_amt", StringType(), nullable=True),
        ]
    )
    df = spark_session.createDataFrame(
        [
            Row(
                idx=0,
                high_dec=Decimal("1.004999999999"),
                **{"raw.amt": "$1,250.50", "extra_amt": "€10,00"},
            ),
            Row(
                idx=1,
                high_dec=Decimal("9999999999.994999999999"),
                **{"raw.amt": "(50.00)", "extra_amt": "$0.00"},
            ),
        ],
        schema=schema,
    )

    parsed = parse_currency_columns(df, ["high_dec", "raw.amt", "extra_amt", "raw.amt"])
    rows = parsed.orderBy("idx").collect()
    assert rows[0]["high_dec"] == Decimal("1.00")
    assert rows[0]["raw.amt"] == Decimal("1250.50")
    assert rows[0]["extra_amt"] == Decimal("10.00")
    assert rows[1]["high_dec"] == Decimal("9999999999.99")
    assert rows[1]["raw.amt"] == Decimal("-50.00")

    plan_chars = len(parsed._jdf.queryExecution().logical().toString())
    assert plan_chars < 25_000


def test_parse_currency_columns_empty_and_missing_column_guards(spark_session) -> None:
    """Return input unchanged on empty cols and raise ValueError on missing column."""
    from src.common.financials import parse_currency_columns

    df = spark_session.createDataFrame([Row(written_premium="$100.00")])
    assert parse_currency_columns(df, []) is df

    with pytest.raises(ValueError, match="nonexistent_col"):
        parse_currency_columns(df, ["written_premium", "nonexistent_col"])


@pytest.mark.parametrize(
    ("paid", "reserve", "incurred", "expected"),
    [
        (Decimal("10.00"), Decimal("5.00"), Decimal("15.00"), (True, Decimal("0.00"))),
        (Decimal("10.00"), Decimal("5.00"), Decimal("15.01"), (True, Decimal("0.01"))),
        (Decimal("10.00"), Decimal("5.00"), Decimal("15.02"), (False, Decimal("0.02"))),
        (Decimal("0.00"), Decimal("0.00"), Decimal("0.00"), (True, Decimal("0.00"))),
        (None, Decimal("5.00"), Decimal("5.00"), (False, None)),
        (Decimal("5.00"), None, Decimal("5.00"), (False, None)),
        (Decimal("5.00"), Decimal("5.00"), None, (False, None)),
        (Decimal("-1.00"), Decimal("2.00"), Decimal("1.00"), (False, None)),
        (Decimal("2.00"), Decimal("-1.00"), Decimal("1.00"), (False, None)),
        (Decimal("2.00"), Decimal("1.00"), Decimal("-3.00"), (False, None)),
        (Decimal("NaN"), Decimal("1.00"), Decimal("1.00"), (False, None)),
    ],
)
def test_reconcile_amounts_cases(
    paid: Decimal | None,
    reserve: Decimal | None,
    incurred: Decimal | None,
    expected: tuple[bool, Decimal | None],
) -> None:
    """Verify $0.01 tolerance boundary, negative rejections, and null handling."""
    from src.common.financials import reconcile_amounts

    assert reconcile_amounts(paid, reserve, incurred) == expected


@pytest.mark.parametrize("bad_tol", [None, True, Decimal("-0.01"), Decimal("NaN"), Decimal("Inf")])
def test_reconcile_amounts_invalid_tolerance_raises(bad_tol: object) -> None:
    """Reject negative, boolean, None, or non-finite tolerances with ValueError."""
    from src.common.financials import reconcile_amounts

    with pytest.raises(ValueError):
        reconcile_amounts(
            Decimal("10.00"),
            Decimal("5.00"),
            Decimal("15.00"),
            tolerance=bad_tol,  # type: ignore[arg-type]
        )


def test_parse_decimal_linear_time_on_malformed_whitespace() -> None:
    """Prevent ReDoS backtracking when malformed inputs have long whitespace runs."""
    import time

    from src.common.financials import parse_decimal

    adversarial = [
        "a" + " " * 50_000 + "!",
        "(" + " " * 50_000 + "!",
        "-" + " " * 50_000 + "!",
        "$" + " " * 50_000 + "!",
        "1," + "234," * 10_000 + "567!",
    ]
    start = time.perf_counter()
    assert [parse_decimal(s) for s in adversarial] == [None] * len(adversarial)
    assert (time.perf_counter() - start) < 0.5


def test_parse_currency_columns_linear_time_on_malformed_whitespace(spark_session) -> None:
    """Ensure Spark whitespace trimming stays linear on large malformed string cells."""
    import time

    from src.common.financials import parse_currency_columns

    adversarial = [
        ("a" + " " * 50_000 + "!",),
        ("(" + " " * 50_000 + "!",),
        ("$" + " " * 50_000 + "!",),
    ]
    df = spark_session.createDataFrame(adversarial, ["amt"])
    start = time.perf_counter()
    rows = parse_currency_columns(df, ["amt"]).collect()
    elapsed = time.perf_counter() - start
    assert [r["amt"] for r in rows] == [None, None, None]
    assert elapsed < 5.0
