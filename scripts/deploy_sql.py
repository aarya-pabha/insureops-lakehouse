"""Two-mode setup SQL template renderer and statement runner for Databricks SQL."""

from __future__ import annotations

import argparse
import contextlib
import re
import time
from pathlib import Path

from databricks.sdk import WorkspaceClient
from databricks.sdk.service.sql import (
    Disposition,
    ExecuteStatementRequestOnWaitTimeout,
    Format,
    StatementState,
)

DEFAULT_WAREHOUSE_ID = "66112ab93958d237"
_IDENTIFIER_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_BRACED_VAR_RE = re.compile(r"\$\{([A-Za-z_][A-Za-z0-9_]*)\}")
_MALFORMED_BRACE_RE = re.compile(r"\$\{(?![A-Za-z_][A-Za-z0-9_]*\})")
_DOLLAR_TAG_RE = re.compile(r"\$(?:[A-Za-z_][A-Za-z0-9_]*)?\$")
_IDENT_PART = r"(?:`([^`]+)`|([A-Za-z_][A-Za-z0-9_]*))"
_USE_CATALOG_RE = re.compile(rf"^USE\s+CATALOG\s+{_IDENT_PART}(?=\s*$)", re.IGNORECASE)
_USE_SCHEMA_RE = re.compile(
    rf"^USE\s+(?:SCHEMA|DATABASE)\s+(?:{_IDENT_PART}\s*\.\s*)?{_IDENT_PART}(?=\s*$)",
    re.IGNORECASE,
)
_USE_QUALIFIED_RE = re.compile(
    rf"^USE\s+{_IDENT_PART}\s*\.\s*{_IDENT_PART}(?=\s*$)",
    re.IGNORECASE,
)
_CREATE_CATALOG_RE = re.compile(r"^CREATE\s+CATALOG\b", re.IGNORECASE)
_CREATE_SCHEMA_RE = re.compile(r"^CREATE\s+(?:SCHEMA|DATABASE)\b", re.IGNORECASE)
_UNSAFE_VALUE_CHARS = frozenset({"'", '"', "`", ";", "\r", "\n", "\x00"})
_ACTIVE_STATES = {StatementState.PENDING, StatementState.RUNNING}
_FAILED_STATES = {StatementState.FAILED, StatementState.CANCELED, StatementState.CLOSED}


def _validate_mapping(mapping: dict[str, str]) -> None:
    """Validate identifier safety for SQL template substitutions."""
    for key, value in mapping.items():
        if not isinstance(value, str) or not value.strip():
            raise ValueError(f"Template parameter '{key}' must be a non-empty string")
        if key in {"catalog", "schema"}:
            if not _IDENTIFIER_RE.fullmatch(value):
                raise ValueError(f"Unsafe SQL identifier for '{key}': {value!r}")
        elif any(ch in _UNSAFE_VALUE_CHARS for ch in value):
            raise ValueError(f"Unsafe characters in template parameter '{key}'")


def _render_code_segment(segment: str, mapping: dict[str, str]) -> str:
    """Validate placeholders and substitute ${var} inside non-comment SQL text."""
    if _MALFORMED_BRACE_RE.search(segment):
        raise ValueError("Malformed or unclosed ${...} placeholder in SQL template")

    def _replace(match: re.Match[str]) -> str:
        key = match.group(1)
        if key not in mapping:
            hint = " (pass --admin-principal)" if key == "admin_principal" else ""
            raise ValueError(f"Missing template parameter '{key}'{hint}")
        return mapping[key]

    return _BRACED_VAR_RE.sub(_replace, segment)


def render_sql_template(template_text: str, mapping: dict[str, str]) -> str:
    """Substitute ${var} placeholders outside SQL comments without altering $$ or :bind vars."""
    _validate_mapping(mapping)
    out: list[str] = []
    code_start = 0
    i = 0
    n = len(template_text)

    while i < n:
        if template_text.startswith("--", i):
            out.append(_render_code_segment(template_text[code_start:i], mapping))
            newline = template_text.find("\n", i + 2)
            end = n if newline == -1 else newline + 1
            out.append(template_text[i:end])
            i = end
            code_start = i
            continue
        if template_text.startswith("/*", i):
            out.append(_render_code_segment(template_text[code_start:i], mapping))
            end = template_text.find("*/", i + 2)
            if end == -1:
                raise ValueError(f"Unterminated block comment starting at index {i}")
            out.append(template_text[i : end + 2])
            i = end + 2
            code_start = i
            continue
        if template_text[i] in {"'", '"', "`", "$"}:
            try:
                advanced = _skip_non_code_or_quoted(template_text, i)
            except ValueError:
                advanced = None
            if advanced is not None:
                i = advanced[0]
                continue
        i += 1

    out.append(_render_code_segment(template_text[code_start:], mapping))
    return "".join(out)


def _scan_quoted(sql: str, start: int, delimiter: str, *, allow_backslash: bool) -> int:
    """Return index after a closed literal or quoted identifier, else raise ValueError."""
    i = start + 1
    n = len(sql)
    while i < n:
        ch = sql[i]
        if allow_backslash and ch == "\\":
            i += 2
            continue
        if ch == delimiter:
            if i + 1 < n and sql[i + 1] == delimiter:
                i += 2
                continue
            return i + 1
        i += 1
    kind = {
        "'": "single-quoted string",
        '"': "double-quoted literal or identifier",
        "`": "backtick identifier",
    }[delimiter]
    raise ValueError(f"Unterminated {kind} starting at index {start}")


def _skip_non_code_or_quoted(sql: str, i: int) -> tuple[int, bool] | None:
    """Advance past a comment, quoted token, or dollar block if one starts at index i."""
    n = len(sql)
    if sql.startswith("--", i):
        newline = sql.find("\n", i + 2)
        return (n if newline == -1 else newline + 1), False
    if sql.startswith("/*", i):
        end = sql.find("*/", i + 2)
        if end == -1:
            raise ValueError(f"Unterminated block comment starting at index {i}")
        return end + 2, False
    ch = sql[i]
    if ch == "'":
        return _scan_quoted(sql, i, "'", allow_backslash=True), True
    if ch == '"':
        return _scan_quoted(sql, i, '"', allow_backslash=True), True
    if ch == "`":
        return _scan_quoted(sql, i, "`", allow_backslash=False), True
    if ch == "$":
        match = _DOLLAR_TAG_RE.match(sql, i)
        if match is not None:
            tag = match.group(0)
            end = sql.find(tag, i + len(tag))
            if end == -1:
                raise ValueError(f"Unterminated dollar-quoted block {tag!r} starting at index {i}")
            return end + len(tag), True
    return None


def split_sql_statements(sql: str) -> list[str]:
    """Split rendered SQL into executable statements outside quotes, comments, and $$ blocks."""
    statements: list[str] = []
    stmt_start = 0
    has_code = False
    i = 0
    n = len(sql)

    while i < n:
        advanced = _skip_non_code_or_quoted(sql, i)
        if advanced is not None:
            i, is_code = advanced
            has_code = has_code or is_code
            continue

        ch = sql[i]
        if ch == ";":
            if has_code:
                statements.append(sql[stmt_start:i].strip())
            stmt_start = i + 1
            has_code = False
        elif not ch.isspace():
            has_code = True
        i += 1

    if has_code:
        statements.append(sql[stmt_start:].strip())
    return statements


def execute_sql(
    client: WorkspaceClient,
    warehouse_id: str,
    statement: str,
    *,
    catalog: str | None = None,
    schema: str | None = None,
    timeout_seconds: int = 180,
) -> list[list[str | None]]:
    """Execute one SQL statement on a Serverless SQL warehouse and poll until completion."""
    if timeout_seconds <= 0:
        raise ValueError("timeout_seconds must be positive")

    wait_timeout = "0s" if timeout_seconds < 5 else f"{min(timeout_seconds, 50)}s"
    response = client.statement_execution.execute_statement(
        statement=statement,
        warehouse_id=warehouse_id,
        catalog=catalog,
        schema=schema,
        disposition=Disposition.INLINE,
        format=Format.JSON_ARRAY,
        wait_timeout=wait_timeout,
        on_wait_timeout=ExecuteStatementRequestOnWaitTimeout.CONTINUE,
    )
    stmt_id = response.statement_id
    deadline = time.monotonic() + timeout_seconds

    while response.status and response.status.state in _ACTIVE_STATES:
        if stmt_id is None:
            raise RuntimeError("Missing statement_id while polling SQL execution")
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            with contextlib.suppress(Exception):
                client.statement_execution.cancel_execution(stmt_id)
            raise TimeoutError(f"SQL statement {stmt_id} timed out after {timeout_seconds}s")
        time.sleep(min(1.0, remaining))
        response = client.statement_execution.get_statement(stmt_id)

    state = response.status.state if response.status else None
    if state in _FAILED_STATES:
        err = getattr(response.status.error, "message", None) if response.status else None
        preview = " ".join(statement.split())[:120]
        raise RuntimeError(f"SQL failed ({state.value}) for '{preview}': {err or state.value}")
    if state != StatementState.SUCCEEDED:
        raise RuntimeError(f"Unexpected SQL statement state: {state!r}")

    if response.result is None or response.result.data_array is None:
        return []
    return response.result.data_array


def _strip_leading_comments(sql: str) -> str:
    """Return SQL text after leading whitespace and -- / /* */ comments."""
    i = 0
    n = len(sql)
    while i < n:
        if sql[i].isspace():
            i += 1
        elif sql.startswith("--", i):
            newline = sql.find("\n", i + 2)
            i = n if newline == -1 else newline + 1
        elif sql.startswith("/*", i):
            end = sql.find("*/", i + 2)
            i = n if end == -1 else end + 2
        else:
            break
    return sql[i:]


def _resolve_stmt_and_next_context(
    statement: str,
    active_catalog: str | None,
    active_schema: str | None,
) -> tuple[str | None, str | None, str | None, str | None]:
    """Return (exec_catalog, exec_schema, next_catalog, next_schema) for one statement."""
    head = _strip_leading_comments(statement)
    if _CREATE_CATALOG_RE.match(head):
        return None, None, active_catalog, active_schema
    if _CREATE_SCHEMA_RE.match(head):
        return active_catalog, None, active_catalog, active_schema

    cat_match = _USE_CATALOG_RE.match(head)
    if cat_match is not None:
        next_cat = cat_match.group(1) or cat_match.group(2)
        return None, None, next_cat, None

    schema_match = _USE_SCHEMA_RE.match(head) or _USE_QUALIFIED_RE.match(head)
    if schema_match is not None:
        parsed_cat = schema_match.group(1) or schema_match.group(2)
        parsed_sch = schema_match.group(3) or schema_match.group(4)
        next_cat = parsed_cat or active_catalog
        return next_cat, None, next_cat, parsed_sch

    return active_catalog, active_schema, active_catalog, active_schema


def deploy_sql_file(
    client: WorkspaceClient | None,
    sql_path: Path,
    warehouse_id: str,
    mapping: dict[str, str],
    *,
    catalog: str | None = None,
    schema: str | None = None,
    dry_run: bool = False,
    timeout_seconds: int = 180,
) -> int:
    """Render and split a setup SQL script, executing statements unless dry_run=True."""
    rendered = render_sql_template(sql_path.read_text(encoding="utf-8"), mapping)
    statements = split_sql_statements(rendered)
    total = len(statements)

    if dry_run:
        for idx, stmt in enumerate(statements, start=1):
            print(f"[{idx}/{total}]\n{stmt}\n")
        return total

    if client is None:
        raise ValueError("WorkspaceClient is required when dry_run=False")

    active_catalog = catalog
    active_schema = schema
    for stmt in statements:
        exec_catalog, exec_schema, next_catalog, next_schema = _resolve_stmt_and_next_context(
            stmt,
            active_catalog,
            active_schema,
        )
        execute_sql(
            client,
            warehouse_id,
            stmt,
            catalog=exec_catalog,
            schema=exec_schema,
            timeout_seconds=timeout_seconds,
        )
        active_catalog, active_schema = next_catalog, next_schema
    return total


def _parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Execute parameterized setup SQL on Databricks")
    parser.add_argument("--file", type=Path, required=True, help="Setup SQL file path")
    parser.add_argument("--catalog", required=True, help="Target catalog name")
    parser.add_argument("--schema", required=True, help="Target schema name")
    parser.add_argument("--warehouse-id", default=DEFAULT_WAREHOUSE_ID, help="SQL warehouse ID")
    parser.add_argument("--admin-principal", default=None, help="Admin principal email")
    parser.add_argument("--profile", default=None, help="Databricks CLI profile name")
    parser.add_argument("--timeout-seconds", type=int, default=180, help="Statement wait limit")
    parser.add_argument("--dry-run", action="store_true", help="Print rendered SQL without running")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    """CLI entrypoint for setup SQL execution."""
    args = _parse_args(argv)
    mapping = {
        "catalog": args.catalog,
        "schema": args.schema,
        "warehouse_id": args.warehouse_id,
    }
    if args.admin_principal is not None:
        mapping["admin_principal"] = args.admin_principal

    client = None if args.dry_run else WorkspaceClient(profile=args.profile)
    count = deploy_sql_file(
        client,
        args.file,
        args.warehouse_id,
        mapping,
        catalog=args.catalog,
        schema=args.schema,
        dry_run=args.dry_run,
        timeout_seconds=args.timeout_seconds,
    )
    action = "Dry-run rendered" if args.dry_run else "Executed"
    print(f"{action} {count} statement(s) from {args.file}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
