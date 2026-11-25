"""Shared Databricks SQL Statement Execution polling and pagination helpers."""

from __future__ import annotations

import contextlib
import re
import time
from collections.abc import Callable
from typing import Any

from databricks.sdk import WorkspaceClient
from databricks.sdk.service.sql import (
    Disposition,
    ExecuteStatementRequestOnWaitTimeout,
    Format,
    StatementParameterListItem,
)

DEFAULT_WAREHOUSE_ID = "66112ab93958d237"
_ACTIVE_STATES = frozenset({"PENDING", "RUNNING"})
_FAILED_STATES = frozenset({"FAILED", "CANCELED", "CLOSED"})
_SQL_IDENTIFIER_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


def validate_sql_identifier(value: str, field_name: str = "identifier") -> str:
    """Validate Unity Catalog catalog/schema names against safe identifier characters."""
    if not isinstance(value, str) or not _SQL_IDENTIFIER_RE.fullmatch(value):
        raise ValueError(
            f"Invalid SQL identifier for {field_name}: {value!r} "
            "(expected ^[A-Za-z_][A-Za-z0-9_]*$)"
        )
    return value


def sql_state_name(resp: Any) -> str:
    """Normalize SQL statement execution state across SDK enums and test doubles."""
    status = getattr(resp, "status", None)
    state = getattr(status, "state", None)
    raw = getattr(state, "value", state)
    return str(raw or "").upper()


def execute_sql_statement(
    workspace: WorkspaceClient,
    warehouse_id: str,
    statement: str,
    *,
    catalog: str | None = None,
    schema: str | None = None,
    params: list[StatementParameterListItem] | None = None,
    timeout_seconds: int = 120,
    poll_interval: float = 1.0,
    sleep_fn: Callable[[float], None] = time.sleep,
    monotonic_fn: Callable[[], float] = time.monotonic,
) -> tuple[list[str], list[list[Any]]]:
    """Execute one Databricks SQL statement, poll until completion, and fetch all chunks."""
    # Databricks Statement Execution API accepts "0s" (async) or "5s"-"50s".
    wait_timeout = "0s" if timeout_seconds < 5 else f"{min(timeout_seconds, 50)}s"
    deadline = monotonic_fn() + timeout_seconds

    exec_kwargs: dict[str, Any] = {
        "warehouse_id": warehouse_id,
        "statement": statement,
        "disposition": Disposition.INLINE,
        "format": Format.JSON_ARRAY,
        "wait_timeout": wait_timeout,
        "on_wait_timeout": ExecuteStatementRequestOnWaitTimeout.CONTINUE,
    }
    if catalog is not None:
        exec_kwargs["catalog"] = catalog
    if schema is not None:
        exec_kwargs["schema"] = schema
    if params is not None:
        exec_kwargs["parameters"] = params

    resp = workspace.statement_execution.execute_statement(**exec_kwargs)
    while sql_state_name(resp) in _ACTIVE_STATES:
        statement_id = getattr(resp, "statement_id", None)
        remaining = deadline - monotonic_fn()
        if remaining <= 0:
            if statement_id:
                with contextlib.suppress(Exception):
                    workspace.statement_execution.cancel_execution(statement_id)
            raise TimeoutError(
                f"Databricks SQL statement timed out after {timeout_seconds}s "
                f"(statement_id={statement_id or 'unknown'})."
            )
        if not statement_id:
            raise RuntimeError("Missing statement_id while polling SQL execution")
        sleep_fn(min(poll_interval, remaining))
        resp = workspace.statement_execution.get_statement(statement_id)

    state = sql_state_name(resp)
    if state in _FAILED_STATES:
        status = getattr(resp, "status", None)
        err = getattr(getattr(status, "error", None), "message", None)
        preview = " ".join(statement.split())[:120]
        raise RuntimeError(
            f"Databricks SQL failed ({state}) for '{preview}': {err or status or state}"
        )
    if state != "SUCCEEDED":
        raise RuntimeError(f"Unexpected Databricks SQL statement state: {state!r}")

    manifest = getattr(resp, "manifest", None)
    schema_obj = getattr(manifest, "schema", None) if manifest is not None else None
    cols = [col.name for col in (getattr(schema_obj, "columns", None) or [])]

    result = getattr(resp, "result", None)
    rows = list(getattr(result, "data_array", None) or [])
    statement_id = getattr(resp, "statement_id", None)
    next_chunk_index = getattr(result, "next_chunk_index", None)
    while (
        statement_id
        and isinstance(next_chunk_index, int)
        and not isinstance(next_chunk_index, bool)
    ):
        chunk_resp = workspace.statement_execution.get_statement_result_chunk_n(
            statement_id,
            next_chunk_index,
        )
        rows.extend(getattr(chunk_resp, "data_array", None) or [])
        next_chunk_index = getattr(chunk_resp, "next_chunk_index", None)
    return cols, rows
