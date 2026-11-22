"""Genie Space deployment, v2 schema validator, and canonical result-set benchmark CLI."""

from __future__ import annotations

import argparse
import contextlib
import json
import re
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from decimal import ROUND_HALF_UP, Decimal, InvalidOperation
from pathlib import Path
from typing import Any

from databricks.sdk import WorkspaceClient

from scripts.deploy_sql import DEFAULT_WAREHOUSE_ID, render_sql_template
from src.common.databricks_sql import execute_sql_statement, sql_state_name, validate_sql_identifier

HEX_ID_RE = re.compile(r"^[0-9a-f]{32}$")
_QUANT_4 = Decimal("0.0001")
_MAX_EVAL_QUESTIONS = 20
_FORBIDDEN_LITERALS = ("insureops_dev", "insureops.underwriting")


def _validate_sorted_id_array(items: Any, path: str) -> None:
    """Ensure a serialized_space v2 item array has 32-hex IDs sorted ascending."""
    if not isinstance(items, list):
        raise ValueError(f"Expected list at {path}, got {type(items).__name__}")
    ids: list[str] = []
    for idx, item in enumerate(items):
        if not isinstance(item, dict):
            raise ValueError(f"Expected object at {path}[{idx}]")
        item_id = item.get("id")
        if not isinstance(item_id, str) or not HEX_ID_RE.fullmatch(item_id):
            raise ValueError(f"Invalid 32-char lowercase hex id at {path}[{idx}]: {item_id!r}")
        ids.append(item_id)
    if ids != sorted(ids):
        raise ValueError(f"{path} must be sorted ascending by id")


def validate_serialized_space_v2(space: dict[str, Any]) -> None:
    """Validate serialized_space v2 contract (version, 32-hex IDs, and sorted arrays)."""
    if not isinstance(space, dict):
        raise ValueError("serialized_space must be a JSON object")
    if space.get("version") != 2:
        raise ValueError(f"serialized_space version must be 2, got {space.get('version')!r}")

    serialized = json.dumps(space, ensure_ascii=False)
    for forbidden in _FORBIDDEN_LITERALS:
        if forbidden in serialized:
            raise ValueError(f"Hardcoded environment reference {forbidden!r} found in space")

    config = space.get("config") or {}
    if "sample_questions" in config:
        _validate_sorted_id_array(config["sample_questions"], "config.sample_questions")

    data_sources = space.get("data_sources") or {}
    for source_key in ("tables", "metric_views"):
        if source_key in data_sources:
            entries = data_sources[source_key]
            if not isinstance(entries, list):
                raise ValueError(f"data_sources.{source_key} must be a list")
            identifiers = [str(entry.get("identifier", "")) for entry in entries]
            if identifiers != sorted(identifiers):
                raise ValueError(f"data_sources.{source_key} must be sorted by identifier")
            for entry in entries:
                if "column_configs" in entry:
                    col_names = [str(c.get("column_name", "")) for c in entry["column_configs"]]
                    if col_names != sorted(col_names):
                        ident = entry.get("identifier")
                        raise ValueError(
                            f"column_configs in {ident!r} must be sorted by column_name"
                        )

    instructions = space.get("instructions") or {}
    if "text_instructions" in instructions:
        _validate_sorted_id_array(
            instructions["text_instructions"], "instructions.text_instructions"
        )
        if len(instructions["text_instructions"]) > 1:
            raise ValueError("instructions.text_instructions must contain at most 1 item")
    for key in ("example_question_sqls", "join_specs"):
        if key in instructions:
            _validate_sorted_id_array(instructions[key], f"instructions.{key}")
    snippets = instructions.get("sql_snippets") or {}
    if isinstance(snippets, dict):
        for skey, svals in snippets.items():
            _validate_sorted_id_array(svals, f"instructions.sql_snippets.{skey}")

    benchmarks = space.get("benchmarks") or {}
    if "questions" in benchmarks:
        _validate_sorted_id_array(benchmarks["questions"], "benchmarks.questions")


def _render_template_obj(obj: Any, catalog: str, schema: str) -> Any:
    """Recursively substitute ${catalog} and ${schema} placeholders across template values."""
    if isinstance(obj, str):
        return obj.replace("${catalog}", catalog).replace("${schema}", schema)
    if isinstance(obj, list):
        return [_render_template_obj(item, catalog, schema) for item in obj]
    if isinstance(obj, dict):
        return {k: _render_template_obj(v, catalog, schema) for k, v in obj.items()}
    return obj


def render_genie_template(template_path: Path, catalog: str, schema: str) -> tuple[str, str, str]:
    """Render a Genie Space template and return (title, description, serialized_space)."""
    validate_sql_identifier(catalog, "catalog")
    validate_sql_identifier(schema, "schema")

    raw = json.loads(template_path.read_text(encoding="utf-8"))
    space = raw.get("serialized_space")
    if not isinstance(space, dict):
        raise ValueError(f"Expected parsed serialized_space object in {template_path}")

    # Validate template structure before substitution (ensures no hardcoded env literals in repo).
    validate_serialized_space_v2(space)

    title = _render_template_obj(str(raw.get("title") or "InsureOps Genie"), catalog, schema)
    description = _render_template_obj(str(raw.get("description") or ""), catalog, schema)
    rendered_space = _render_template_obj(space, catalog, schema)

    dumped = json.dumps(rendered_space, separators=(",", ":"), ensure_ascii=False)
    if "${catalog}" in dumped or "${schema}" in dumped:
        raise ValueError(
            "Unrendered ${catalog} or ${schema} placeholder remained in serialized_space"
        )

    return title, description, dumped


def canonicalize_cell(value: Any) -> str | None:
    """Normalize SQL cell values for order- and scale-invariant result comparison."""
    if value is None:
        return None
    if isinstance(value, bool):
        return "true" if value else "false"
    text = str(value).strip()
    if not text:
        return None
    try:
        dec = Decimal(text)
        if dec.is_finite():
            return str(dec.quantize(_QUANT_4, rounding=ROUND_HALF_UP))
    except InvalidOperation:
        pass
    return text.lower()


def _row_multiset(row: list[Any]) -> Counter[str | None]:
    """Return canonical cell multiset for a single row."""
    return Counter(canonicalize_cell(cell) for cell in row)


def canonicalize_rows(rows: list[list[Any]]) -> Counter[tuple[tuple[str | None, int], ...]]:
    """Return a canonical multiset representation of rows (column- and row-order independent)."""
    return Counter(
        tuple(sorted(_row_multiset(row).items(), key=lambda kv: (kv[0] is None, kv[0] or "")))
        for row in rows
    )


def _counter_is_submultiset(sub: Counter[str | None], sup: Counter[str | None]) -> bool:
    """Return True when every canonical cell count in sub appears in sup."""
    return all(sup[key] >= count for key, count in sub.items())


def compare_result_sets(expected_rows: list[list[Any]], actual_rows: list[list[Any]]) -> bool:
    """Compare SQL result sets as canonical multisets, tolerating extra informative columns."""
    if len(expected_rows) != len(actual_rows):
        return False
    if not expected_rows:
        return True
    if canonicalize_rows(expected_rows) == canonicalize_rows(actual_rows):
        return True

    # Allow Genie queries that return extra descriptive columns alongside every expected cell.
    expected_counters = [_row_multiset(r) for r in expected_rows]
    actual_counters = [_row_multiset(r) for r in actual_rows]
    if any(len(a) < len(e) for e, a in zip(expected_counters, actual_counters, strict=True)):
        return False

    used = [False] * len(actual_counters)

    def _backtrack(idx: int) -> bool:
        if idx == len(expected_counters):
            return True
        exp = expected_counters[idx]
        for j, act in enumerate(actual_counters):
            if not used[j] and _counter_is_submultiset(exp, act):
                used[j] = True
                if _backtrack(idx + 1):
                    return True
                used[j] = False
        return False

    return _backtrack(0)


def extract_genie_query_attachment(message: Any) -> tuple[str | None, str | None]:
    """Extract (attachment_id, sql_text) from the first query attachment on a GenieMessage."""
    for attachment in getattr(message, "attachments", None) or []:
        query_obj = getattr(attachment, "query", None)
        sql_text = getattr(query_obj, "query", None)
        if isinstance(sql_text, str) and sql_text.strip():
            attachment_id = getattr(attachment, "attachment_id", None)
            return (str(attachment_id) if attachment_id else None), sql_text.strip()
    return None, None


def extract_genie_sql(message: Any) -> str | None:
    """Extract the generated SQL string from a GenieMessage attachment."""
    return extract_genie_query_attachment(message)[1]


def _fetch_attachment_rows(
    workspace: WorkspaceClient,
    *,
    space_id: str,
    conversation_id: str,
    message_id: str,
    attachment_id: str,
) -> list[list[Any]] | None:
    """Read Genie's already-executed inline query rows to avoid a second warehouse run."""
    resp = workspace.genie.get_message_attachment_query_result(
        space_id=space_id,
        conversation_id=conversation_id,
        message_id=message_id,
        attachment_id=attachment_id,
    )
    stmt_resp = getattr(resp, "statement_response", None)
    if stmt_resp is None or sql_state_name(stmt_resp) != "SUCCEEDED":
        return None
    result = getattr(stmt_resp, "result", None)
    if result is None or getattr(result, "next_chunk_index", None) is not None:
        return None
    return list(getattr(result, "data_array", None) or [])


def evaluate_genie_space(
    workspace: WorkspaceClient,
    *,
    space_id: str,
    warehouse_id: str,
    catalog: str,
    schema: str,
    eval_path: Path,
    min_accuracy: float = 0.85,
    timeout_seconds: int = 120,
    max_workers: int = 4,
) -> dict[str, Any]:
    """Run golden questions against a Genie Space in parallel and compare result multisets."""
    validate_sql_identifier(catalog, "catalog")
    validate_sql_identifier(schema, "schema")

    cases = json.loads(eval_path.read_text(encoding="utf-8"))
    if not isinstance(cases, list) or not (1 <= len(cases) <= _MAX_EVAL_QUESTIONS):
        count_or_type = len(cases) if isinstance(cases, list) else type(cases).__name__
        raise ValueError(
            f"Expected 1..{_MAX_EVAL_QUESTIONS} eval questions in {eval_path}, got {count_or_type}"
        )

    mapping = {"catalog": catalog, "schema": schema}

    def _eval_one(case: dict[str, Any]) -> dict[str, Any]:
        qid = str(case["id"])
        question = str(case["question"])
        expected_sql = render_sql_template(str(case["expected_sql"]), mapping)
        _, expected_rows = execute_sql_statement(
            workspace,
            warehouse_id,
            expected_sql,
            catalog=catalog,
            schema=schema,
            timeout_seconds=timeout_seconds,
        )

        genie_sql: str | None = None
        actual_rows: list[list[Any]] = []
        error_msg: str | None = None
        matched = False
        conversation_id: str | None = None

        try:
            msg = workspace.genie.start_conversation_and_wait(space_id=space_id, content=question)
            conv_raw = getattr(msg, "conversation_id", None)
            msg_id_raw = getattr(msg, "message_id", None) or getattr(msg, "id", None)
            conversation_id = str(conv_raw) if conv_raw else None
            message_id = str(msg_id_raw) if msg_id_raw else None

            attachment_id, genie_sql = extract_genie_query_attachment(msg)
            if not genie_sql:
                error_msg = "No SQL attachment generated by Genie"
            else:
                fetched_rows: list[list[Any]] | None = None
                if attachment_id and conversation_id and message_id:
                    with contextlib.suppress(Exception):
                        fetched_rows = _fetch_attachment_rows(
                            workspace,
                            space_id=space_id,
                            conversation_id=conversation_id,
                            message_id=message_id,
                            attachment_id=attachment_id,
                        )
                if fetched_rows is None:
                    _, actual_rows = execute_sql_statement(
                        workspace,
                        warehouse_id,
                        genie_sql,
                        catalog=catalog,
                        schema=schema,
                        timeout_seconds=timeout_seconds,
                    )
                else:
                    actual_rows = fetched_rows
                matched = compare_result_sets(expected_rows, actual_rows)
        except Exception as exc:
            error_msg = str(exc)
        finally:
            if conversation_id:
                with contextlib.suppress(Exception):
                    workspace.genie.delete_conversation(
                        space_id=space_id, conversation_id=conversation_id
                    )

        return {
            "id": qid,
            "question": question,
            "passed": matched,
            "genie_sql": genie_sql,
            "expected_row_count": len(expected_rows),
            "actual_row_count": len(actual_rows),
            "error": error_msg,
        }

    worker_count = max(1, min(max_workers, len(cases)))
    with ThreadPoolExecutor(max_workers=worker_count) as executor:
        results = list(executor.map(_eval_one, cases))

    passed = 0
    for item in results:
        if item["passed"]:
            passed += 1
        status = "PASS" if item["passed"] else "FAIL"
        print(f"[{status}] {item['id']}: {item['question']}")
        if not item["passed"]:
            print(
                f"       expected_rows={item['expected_row_count']} "
                f"actual_rows={item['actual_row_count']} err={item['error']}"
            )
            if item["genie_sql"]:
                print(f"       genie_sql={item['genie_sql']}")

    accuracy = passed / len(cases)
    print(
        f"Genie benchmark accuracy: {passed}/{len(cases)} ({accuracy:.2%}) [min={min_accuracy:.2%}]"
    )
    return {
        "space_id": space_id,
        "passed": passed,
        "total": len(cases),
        "accuracy": accuracy,
        "min_accuracy": min_accuracy,
        "meets_threshold": accuracy >= min_accuracy,
        "results": results,
    }


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Deploy/validate a Genie Space template and run canonical benchmarks."
    )
    parser.add_argument(
        "--template",
        type=Path,
        default=Path("src/bi/genie_space_template.json"),
        help="Path to parameterized Genie Space JSON template.",
    )
    parser.add_argument(
        "--eval-file",
        type=Path,
        default=Path("data/golden/genie_eval_questions.json"),
        help="Path to golden Genie evaluation questions JSON.",
    )
    parser.add_argument("--catalog", default="insureops_dev", help="Target Unity Catalog catalog.")
    parser.add_argument("--schema", default="underwriting", help="Target Unity Catalog schema.")
    parser.add_argument(
        "--warehouse-id",
        default=DEFAULT_WAREHOUSE_ID,
        help="Serverless SQL warehouse ID.",
    )
    parser.add_argument("--profile", default=None, help="Databricks CLI profile name.")
    parser.add_argument(
        "--space-id",
        default=None,
        help="Existing Genie Space ID to evaluate without creating a new space.",
    )
    parser.add_argument(
        "--parent-path",
        default=None,
        help="Workspace folder path for newly created Genie Spaces.",
    )
    parser.add_argument(
        "--ephemeral",
        action="store_true",
        help="Create a temporary space from --template, evaluate it, and trash it in finally.",
    )
    parser.add_argument(
        "--deploy-only",
        action="store_true",
        help="Create space from --template and exit without running benchmarks.",
    )
    parser.add_argument(
        "--min-accuracy",
        type=float,
        default=0.85,
        help="Minimum passing fraction required for zero exit status.",
    )
    parser.add_argument("--timeout-seconds", type=int, default=120, help="SQL execution timeout.")
    parser.add_argument(
        "--max-workers",
        type=int,
        default=4,
        help="Concurrent Genie benchmark threads.",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    args = _build_parser().parse_args(argv)
    if args.space_id and (args.ephemeral or args.deploy_only):
        raise ValueError("--space-id cannot be combined with --ephemeral or --deploy-only")

    title, description, serialized_space = render_genie_template(
        args.template, args.catalog, args.schema
    )
    workspace = WorkspaceClient(profile=args.profile) if args.profile else WorkspaceClient()

    created_space_id: str | None = None
    target_space_id = args.space_id
    try:
        if not target_space_id:
            created = workspace.genie.create_space(
                warehouse_id=args.warehouse_id,
                serialized_space=serialized_space,
                title=title,
                description=description,
                parent_path=args.parent_path,
            )
            created_space_id = created.space_id
            target_space_id = created_space_id
            print(f"Created Genie Space: {target_space_id}")
            if args.deploy_only:
                return 0

        summary = evaluate_genie_space(
            workspace,
            space_id=str(target_space_id),
            warehouse_id=args.warehouse_id,
            catalog=args.catalog,
            schema=args.schema,
            eval_path=args.eval_file,
            min_accuracy=args.min_accuracy,
            timeout_seconds=args.timeout_seconds,
            max_workers=args.max_workers,
        )
        return 0 if summary["meets_threshold"] else 1
    finally:
        if args.ephemeral and created_space_id:
            workspace.genie.trash_space(created_space_id)
            print(f"Cleaned up ephemeral Genie Space: {created_space_id}")


if __name__ == "__main__":
    raise SystemExit(main())
