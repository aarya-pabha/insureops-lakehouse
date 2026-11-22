"""Shared DECIMAL(12, 2) currency parsing and reconciliation utilities."""

from __future__ import annotations

import math
import re
from decimal import ROUND_HALF_UP, Decimal
from typing import TYPE_CHECKING, Any, TypeGuard

if TYPE_CHECKING:
    from pyspark.sql import Column, DataFrame

try:
    from pyspark.sql import Column, DataFrame
    from pyspark.sql import functions as F
    from pyspark.sql.types import DecimalType, NumericType

    _HAS_PYSPARK = True
    DECIMAL_MONEY_TYPE: Any = DecimalType(12, 2)
except ModuleNotFoundError:  # pragma: no cover - exercised in PySpark-absent subprocess test
    Column = Any  # type: ignore[misc,assignment]
    DataFrame = Any  # type: ignore[misc,assignment]
    F = None  # type: ignore[assignment]
    DecimalType = None  # type: ignore[assignment]
    NumericType = None  # type: ignore[assignment]
    _HAS_PYSPARK = False
    DECIMAL_MONEY_TYPE = None
MAX_DECIMAL_12_2 = Decimal("9999999999.99")
US_NUMERIC_BODY_PATTERN = r"(?:\d{1,3}(?:,\d{3})+|\d+)(?:\.\d+)?"
COMMA_DEC_BODY_PATTERN = r"\d+,\d{1,2}"

_PRE_QUANTIZE_LIMIT = MAX_DECIMAL_12_2 + Decimal("1")
_NULL_SENTINELS = frozenset({"", "n/a", "null", "none", "-", "--"})
TRIM_CHARS = " \t\n\x0b\f\r\u00a0"

_US_BODY_RE = re.compile(US_NUMERIC_BODY_PATTERN)
_COMMA_DEC_BODY_RE = re.compile(COMMA_DEC_BODY_PATTERN)

# ISO codes with or without a space ("EUR 10,000.00", "EUR10,000.00", "500.00USD").
# Patterns are shared verbatim by the Python and Spark (Java regex) parsers to keep parity.
_ISO_CODE = r"(?:USD|EUR|GBP)"
_ISO_LEAD_PATTERN = rf"(?i)^{_ISO_CODE}(?=[\s\u00a0\d$€£(-])"
_ISO_TRAIL_PATTERN = rf"(?i)(?<=[\s\u00a0\d)]){_ISO_CODE}$"
_ISO_LEAD_RE = re.compile(_ISO_LEAD_PATTERN)
_ISO_TRAIL_RE = re.compile(_ISO_TRAIL_PATTERN)


def _strip_iso_codes(s: str) -> str:
    """Drop one leading and one trailing ISO currency code, then trim whitespace."""
    return _ISO_TRAIL_RE.sub("", _ISO_LEAD_RE.sub("", s)).strip(TRIM_CHARS)


def _is_finite_non_negative_decimal(val: object) -> TypeGuard[Decimal]:
    """Return True when val is a finite Decimal >= 0 (rejecting bool, None, NaN, Inf)."""
    return isinstance(val, Decimal) and val.is_finite() and val >= Decimal("0")


def _finalize_decimal(val: Decimal) -> Decimal | None:
    """Round a finite Decimal to DECIMAL(12, 2) HALF_UP, normalizing -0.00 and overflows."""
    # Pre-quantize limit prevents Decimal.quantize InvalidOperation on >28-digit inputs.
    if not val.is_finite() or abs(val) > _PRE_QUANTIZE_LIMIT:
        return None
    quantized = val.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
    if abs(quantized) > MAX_DECIMAL_12_2:
        return None
    return Decimal("0.00") if quantized == 0 else quantized


def _parse_currency_str(raw: str) -> Decimal | None:
    """Normalize messy formatted currency strings into quantized DECIMAL(12, 2) or None."""
    s = raw.strip(TRIM_CHARS)
    if s.lower() in _NULL_SENTINELS:
        return None
    s = _strip_iso_codes(s)

    is_negative = False
    was_paren = False
    if s.startswith("(") and s.endswith(")"):
        was_paren = True
        is_negative = True
        s = s[1:-1].strip(TRIM_CHARS)
        if s.startswith(("(", "-")) or s.endswith(")"):
            return None
        s = _strip_iso_codes(s)
    elif s.startswith("-"):
        is_negative = True
        s = _ISO_LEAD_RE.sub("", s[1:].lstrip(TRIM_CHARS)).lstrip(TRIM_CHARS)

    if s[:1] in "$€£":
        s = s[1:].lstrip(TRIM_CHARS)
    if not was_paren and not is_negative and s.startswith("-"):
        is_negative = True
        s = s[1:].lstrip(TRIM_CHARS)

    if _US_BODY_RE.fullmatch(s):
        num_str = s.replace(",", "")
    elif _COMMA_DEC_BODY_RE.fullmatch(s):
        num_str = s.replace(",", ".")
    else:
        return None

    return _finalize_decimal(Decimal(f"-{num_str}" if is_negative else num_str))


def parse_decimal(raw: str | int | float | Decimal | None) -> Decimal | None:
    """Parse scalar currency values into quantized DECIMAL(12, 2) or None."""
    # Check bool before int because bool subclasses int in Python.
    if raw is None or isinstance(raw, bool):
        return None
    if isinstance(raw, Decimal):
        return _finalize_decimal(raw)
    if isinstance(raw, int):
        return _finalize_decimal(Decimal(raw))
    if isinstance(raw, float):
        if not math.isfinite(raw):
            return None
        # Convert via str() so Decimal does not capture IEEE-754 binary float noise.
        return _finalize_decimal(Decimal(str(raw)))
    if isinstance(raw, str):
        return _parse_currency_str(raw)
    return None


def _currency_to_decimal_col(
    df: DataFrame,
    col_name: str,
    negative_as_null: bool,
) -> Column:
    """Build an ANSI-safe PySpark Column converting one column to DECIMAL(12, 2)."""
    if not _HAS_PYSPARK or F is None or NumericType is None or DECIMAL_MONEY_TYPE is None:
        raise ModuleNotFoundError("PySpark is required for parse_currency_columns().")
    col_ref = F.col(f"`{col_name.replace('`', '``')}`")
    if isinstance(df.schema[col_name].dataType, NumericType):
        raw_col: Column = col_ref
    else:
        body = rf"(?:{US_NUMERIC_BODY_PATTERN}|{COMMA_DEC_BODY_PATTERN})"
        # Use linear-time btrim and linear regex passes to prevent ReDoS and Catalyst bloat.
        trimmed = F.btrim(col_ref.cast("string"), F.lit(TRIM_CHARS))
        no_iso = F.btrim(
            F.regexp_replace(
                F.regexp_replace(trimmed, _ISO_LEAD_PATTERN, ""), _ISO_TRAIL_PATTERN, ""
            ),
            F.lit(TRIM_CHARS),
        )
        iso = rf"(?:{_ISO_CODE}[\s\u00a0]*)?"
        no_pos_sym = F.regexp_replace(no_iso, rf"^[$€£][\s\u00a0]*({body})$", "$1")
        no_minus = F.regexp_replace(
            no_pos_sym,
            rf"(?i)^(?:-[\s\u00a0]*{iso}(?:[$€£][\s\u00a0]*)?|[$€£][\s\u00a0]*-[\s\u00a0]*)({body})$",
            "-$1",
        )
        normalized = F.regexp_replace(
            no_minus,
            rf"(?i)^\([\s\u00a0]*{iso}(?:[$€£][\s\u00a0]*)?({body})"
            rf"(?:[\s\u00a0]*{_ISO_CODE})?[\s\u00a0]*\)$",
            "-$1",
        )

        # Spark .rlike() matches substrings, so wrap patterns in ^...$ for full validation.
        raw_col = (
            F.when(
                normalized.rlike(rf"^-?{US_NUMERIC_BODY_PATTERN}$"),
                F.regexp_replace(normalized, ",", ""),
            )
            .when(
                normalized.rlike(rf"^-?{COMMA_DEC_BODY_PATTERN}$"),
                F.regexp_replace(normalized, ",", "."),
            )
            .otherwise(F.lit(None).cast("string"))
        )

    # Under Spark 4.x ANSI mode, direct try_cast rounds HALF_UP without double-rounding
    # and returns NULL on invalid strings, NaN/Inf, or values exceeding DECIMAL(12, 2).
    rounded = raw_col.try_cast(DECIMAL_MONEY_TYPE)
    if negative_as_null:
        return F.when(
            rounded < F.lit(0),
            F.lit(None).cast(DECIMAL_MONEY_TYPE),
        ).otherwise(rounded)
    return rounded


def parse_currency_columns(
    df: DataFrame,
    cols: list[str],
    negative_as_null: bool = False,
) -> DataFrame:
    """Parse raw string or numeric currency columns into DecimalType(12, 2)."""
    if not _HAS_PYSPARK or F is None or NumericType is None or DECIMAL_MONEY_TYPE is None:
        raise ModuleNotFoundError("PySpark is required for parse_currency_columns().")
    if not cols:
        return df

    missing = [c for c in cols if c not in df.columns]
    if missing:
        raise ValueError(f"Missing currency columns: {missing}")

    return df.withColumns(
        {
            col_name: _currency_to_decimal_col(df, col_name, negative_as_null)
            for col_name in dict.fromkeys(cols)
        }
    )


def reconcile_amounts(
    paid: Decimal | None,
    reserve: Decimal | None,
    incurred: Decimal | None,
    tolerance: Decimal = Decimal("0.01"),
) -> tuple[bool, Decimal | None]:
    """Check whether paid + reserve equals incurred within tolerance."""
    if not _is_finite_non_negative_decimal(tolerance):
        raise ValueError("tolerance must be a finite, non-negative Decimal")

    if (
        not _is_finite_non_negative_decimal(paid)
        or not _is_finite_non_negative_decimal(reserve)
        or not _is_finite_non_negative_decimal(incurred)
    ):
        return (False, None)

    diff = abs((paid + reserve) - incurred).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
    return (diff <= tolerance, diff)
