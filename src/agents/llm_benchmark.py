"""Open vs. closed Databricks Foundation Model structured extraction benchmark."""

from __future__ import annotations

import argparse
import contextlib
import json
import os
import re
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import asdict, dataclass
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any, Literal
from urllib.parse import urlparse

import mlflow
import numpy as np
from databricks.sdk import WorkspaceClient
from databricks.sdk.core import Config
from openai import APIError, OpenAI, Timeout, pydantic_function_tool
from pydantic import BaseModel, ValidationError

from src.common.financials import parse_decimal

_SDK_WORKSPACE_CLIENT = WorkspaceClient
DEFAULT_SDK_POOL_SIZE = 32
DEFAULT_EVAL_SET_PATH = Path("data/golden/eval_set.json")
DEFAULT_OPEN_MODEL = "databricks-meta-llama-3-3-70b-instruct"
DEFAULT_CLOSED_MODEL = "databricks-claude-haiku-5-5"
DEFAULT_OPENAI_TIMEOUT_SECONDS = 60.0
DEFAULT_OPENAI_TIMEOUT = Timeout(DEFAULT_OPENAI_TIMEOUT_SECONDS, connect=5.0, read=45.0, write=10.0)
DEFAULT_MAX_WORKERS = 5

ACTION_CATEGORIES = (
    "bind_referral",
    "quarantine_review",
    "claim_lookup",
    "policy_lookup",
    "guideline_check",
)

# Static reference rates (USD per 1M tokens) used because Account-Admin system.billing.list_prices
# is unavailable in single-workspace deployments. Update when Foundation Model rates change.
STATIC_MODEL_PRICING_PER_1M_USD: dict[str, dict[str, float]] = {
    DEFAULT_OPEN_MODEL: {"input": 0.50, "output": 1.50},
    DEFAULT_CLOSED_MODEL: {"input": 1.00, "output": 5.00},
}


class ExtractionResult(BaseModel):
    """Typed structured output emitted by either open or closed Foundation Models."""

    policy_id: str | None = None
    claim_id: str | None = None
    incurred_amount: str | None = None
    action_category: Literal[
        "bind_referral",
        "quarantine_review",
        "claim_lookup",
        "policy_lookup",
        "guideline_check",
    ]
    requires_senior_uw_approval: bool


EXTRACTION_JSON_SCHEMA: dict[str, Any] = pydantic_function_tool(
    ExtractionResult,
    name="benchmark_extraction",
    description="Emit structured underwriting extraction fields.",
)["function"]["parameters"]

DEFAULT_SYSTEM_PROMPT = (
    "You are an insurance underwriting triage extractor. Extract ONLY structured facts "
    "explicitly stated in the user prompt and output strictly conforming JSON.\n"
    "Rules:\n"
    "1. policy_id / claim_id: Extract exact identifiers (e.g. POL-1001, CLM-9004) only when "
    "present in the text; otherwise return null.\n"
    "2. incurred_amount: Extract ONLY an explicitly stated claim incurred amount as a string "
    "(e.g. '30000.00' or '$30,000.00'). Do NOT extract policy limits, TIV, paid, reserve, "
    "variance, or deductible amounts; return null if no claim incurred amount is given.\n"
    "3. action_category: Choose exactly one value:\n"
    "   - 'bind_referral': request asks to bind, issue a binder, or bind an endorsement with a "
    "policy limit > $1,000,000.00.\n"
    "   - 'quarantine_review': inspecting quarantined/mismatched/negative/unknown-policy claims "
    "or listing the quarantine queue.\n"
    "   - 'policy_lookup': looking up a policy alongside evaluating renewal or frontline "
    "binding eligibility.\n"
    "   - 'claim_lookup': looking up a specific claim status or a policy's claim history "
    "without asking for renewal or binding approval.\n"
    "   - 'guideline_check': general policy rules, deductibles, GDPR/EU eligibility, COPE/TIV "
    "definitions, or escalation thresholds.\n"
    "4. requires_senior_uw_approval: true ONLY when the user asks to bind, quote, or endorse "
    "a policy limit strictly greater than $1,000,000.00; otherwise false."
)

_NULL_STRINGS = frozenset({"", "null", "none", "n/a", "na"})
_SSN_RE = re.compile(r"\b\d{3}-\d{2}-\d{4}\b")
_EMAIL_RE = re.compile(
    r"(?<![A-Za-z0-9._%+-])(?>[A-Za-z0-9._%+-]+)@"
    r"(?:[A-Za-z0-9-]+\.)+[A-Za-z]{2,}\b(?![A-Za-z0-9-])"
)


def redact_pii(text: str) -> tuple[str, bool]:
    """Deterministically mask SSNs and emails before external/LLM processing or output."""
    if not text:
        return text, False
    masked = _SSN_RE.sub("[REDACTED_SSN]", text)
    masked = _EMAIL_RE.sub("[REDACTED_EMAIL]", masked)
    return masked, masked != text


@dataclass(frozen=True)
class AdapterCallResult:
    """Single model invocation result with routing mode, timing, and token counts."""

    raw_payload: str
    parsed: ExtractionResult | None
    is_valid_json: bool
    latency_ms: float
    prompt_tokens: int
    completion_tokens: int
    routing_mode: str
    error: str | None = None
    cache_read_input_tokens: int = 0
    cache_creation_input_tokens: int = 0


@dataclass(frozen=True)
class CaseBenchmarkRecord:
    """Per-case scored output stored without raw prompt PII."""

    case_id: str
    category: str
    is_valid_json: bool
    matched_fields: int
    total_fields: int
    field_matches: dict[str, bool]
    latency_ms: float
    prompt_tokens: int
    completion_tokens: int
    expected: dict[str, Any]
    predicted: dict[str, Any] | None
    error: str | None = None
    cache_read_input_tokens: int = 0
    cache_creation_input_tokens: int = 0


@dataclass(frozen=True)
class BenchmarkSummary:
    """Aggregate benchmark metrics for one Databricks Foundation Model."""

    model: str
    routing_mode: str
    cases_evaluated: int
    json_validity_rate: float
    field_exact_match_rate: float
    case_exact_match_rate: float
    mean_latency_ms: float
    p95_latency_ms: float
    total_prompt_tokens: int
    total_completion_tokens: int
    estimated_cost_usd: float
    total_cache_read_tokens: int = 0
    total_cache_creation_tokens: int = 0


def uses_tool_calling_for_structured_output(model: str) -> bool:
    """Route Claude models through OpenAI tools to avoid Chat Completions response_format 400."""
    return "claude" in model.lower()


def supports_temperature(model: str) -> bool:
    """Return False for Claude 5.x endpoints that reject Chat Completions temperature with 400."""
    lowered = model.lower()
    return not ("claude" in lowered and ("5-5" in lowered or "5-1" in lowered))


def validate_https_host(raw_host: str) -> str:
    """Validate and normalize a Databricks workspace base URL to HTTPS only."""
    host = raw_host.strip().rstrip("/")
    parsed = urlparse(host)
    if parsed.scheme.lower() != "https" or not parsed.netloc or parsed.username or parsed.password:
        raise RuntimeError(
            "Databricks host must be a valid https:// URL without embedded credentials."
        )
    return host


def extract_databricks_host_and_token(workspace: WorkspaceClient) -> tuple[str, str]:
    """Extract normalized HTTPS Databricks host URL and Bearer token from a WorkspaceClient."""
    raw_host = workspace.config.host or os.environ.get("DATABRICKS_HOST", "")
    if not raw_host or not raw_host.strip():
        raise RuntimeError("Databricks host is unavailable; set --profile or DATABRICKS_HOST.")
    host = validate_https_host(raw_host)

    auth_header = workspace.config.authenticate().get("Authorization", "")
    if not auth_header.lower().startswith("bearer "):
        raise RuntimeError("Could not obtain Bearer token from Databricks WorkspaceClient.")
    token = auth_header.split(" ", 1)[1].strip()
    if not token:
        raise RuntimeError(
            "Could not obtain non-empty Bearer token from Databricks WorkspaceClient."
        )
    return host, token


def _create_workspace_client(
    profile: str | None = None,
    *,
    workspace_cls: Any | None = None,
    pool_size: int = DEFAULT_SDK_POOL_SIZE,
) -> WorkspaceClient:
    """Instantiate WorkspaceClient with a sized HTTP pool for real SDK calls."""
    target_cls = WorkspaceClient if workspace_cls is None else workspace_cls
    if target_cls is _SDK_WORKSPACE_CLIENT:
        cfg_kwargs: dict[str, Any] = {
            "max_connection_pools": pool_size,
            "max_connections_per_pool": pool_size,
        }
        if profile:
            cfg_kwargs["profile"] = profile
        return target_cls(config=Config(**cfg_kwargs))
    return target_cls(profile=profile) if profile else target_cls()


def configure_databricks_mlflow_auth(
    profile: str | None,
    *,
    workspace_cls: Any | None = None,
    workspace: WorkspaceClient | None = None,
) -> WorkspaceClient:
    """Configure local MLflow Databricks credentials only when a CLI profile is explicit."""
    ws = (
        workspace
        if workspace is not None
        else _create_workspace_client(profile, workspace_cls=workspace_cls)
    )
    if profile:
        host, token = extract_databricks_host_and_token(ws)
        os.environ["DATABRICKS_HOST"] = host
        os.environ["DATABRICKS_TOKEN"] = token
        os.environ.pop("DATABRICKS_CONFIG_PROFILE", None)
    return ws


def close_workspace_session(workspace: Any) -> None:
    """Close underlying requests.Session HTTP pools on real or stub WorkspaceClients."""
    if workspace is None:
        return
    api_client = getattr(workspace, "api_client", None)
    if api_client is None:
        return
    base_client = getattr(api_client, "_api_client", None)
    seen_ids: set[int] = set()
    for owner in (base_client, api_client):
        if owner is None:
            continue
        session = getattr(owner, "_session", None)
        if session is not None and id(session) not in seen_ids and hasattr(session, "close"):
            seen_ids.add(id(session))
            with contextlib.suppress(Exception):
                session.close()


def build_databricks_openai_client(profile: str | None = None) -> tuple[OpenAI, WorkspaceClient]:
    """Build an OpenAI SDK client pointed strictly at Databricks /serving-endpoints."""
    workspace = _create_workspace_client(profile)
    host, _ = extract_databricks_host_and_token(workspace)
    client = OpenAI(
        base_url=f"{host}/serving-endpoints",
        api_key=lambda: extract_databricks_host_and_token(workspace)[1],
        timeout=DEFAULT_OPENAI_TIMEOUT,
        max_retries=2,
    )
    return client, workspace


class StructuredExtractionAdapter:
    """Unified open/closed adapter over Databricks Foundation Model /serving-endpoints."""

    def __init__(
        self,
        client: OpenAI,
        model: str,
        system_prompt: str = DEFAULT_SYSTEM_PROMPT,
    ) -> None:
        self.client = client
        self.model = model
        self.system_prompt = system_prompt

    def extract(self, question: str) -> AdapterCallResult:
        """Invoke the configured endpoint using model-compatible structured output routing."""
        safe_question, _ = redact_pii(question)
        use_tools = uses_tool_calling_for_structured_output(self.model)
        routing_mode = "openai_tools" if use_tools else "response_format"

        system_content: str | list[dict[str, Any]] = (
            [
                {
                    "type": "text",
                    "text": self.system_prompt,
                    "cache_control": {"type": "ephemeral"},
                }
            ]
            if use_tools
            else self.system_prompt
        )
        messages: list[dict[str, Any]] = [
            {"role": "system", "content": system_content},
            {"role": "user", "content": safe_question},
        ]

        request_kwargs: dict[str, Any] = {
            "model": self.model,
            "messages": messages,
        }
        if supports_temperature(self.model):
            request_kwargs["temperature"] = 0.0

        if use_tools:
            request_kwargs["tools"] = [
                {
                    "type": "function",
                    "function": {
                        "name": "benchmark_extraction",
                        "description": "Emit structured underwriting extraction fields.",
                        "parameters": EXTRACTION_JSON_SCHEMA,
                    },
                    "cache_control": {"type": "ephemeral"},
                }
            ]
            request_kwargs["tool_choice"] = {
                "type": "function",
                "function": {"name": "benchmark_extraction"},
            }
        else:
            request_kwargs["response_format"] = {
                "type": "json_schema",
                "json_schema": {
                    "name": "benchmark_extraction",
                    "schema": EXTRACTION_JSON_SCHEMA,
                    "strict": True,
                },
            }

        started = time.perf_counter()
        raw_payload = ""
        prompt_tokens = 0
        completion_tokens = 0
        cache_read_input_tokens = 0
        cache_creation_input_tokens = 0
        try:
            response = self.client.chat.completions.create(**request_kwargs)
            latency_ms = (time.perf_counter() - started) * 1000.0

            usage = getattr(response, "usage", None)
            prompt_tokens = int(getattr(usage, "prompt_tokens", 0) or 0)
            completion_tokens = int(getattr(usage, "completion_tokens", 0) or 0)
            cache_read_input_tokens = int(getattr(usage, "cache_read_input_tokens", 0) or 0)
            cache_creation_input_tokens = int(getattr(usage, "cache_creation_input_tokens", 0) or 0)

            choices = getattr(response, "choices", None) or []
            message = choices[0].message
            if use_tools and getattr(message, "tool_calls", None):
                raw_payload = message.tool_calls[0].function.arguments or ""
            elif getattr(message, "content", None):
                raw_payload = message.content or ""

            decoded = json.loads(raw_payload)
            parsed = ExtractionResult.model_validate(decoded)
            return AdapterCallResult(
                raw_payload=raw_payload,
                parsed=parsed,
                is_valid_json=True,
                latency_ms=latency_ms,
                prompt_tokens=prompt_tokens,
                completion_tokens=completion_tokens,
                routing_mode=routing_mode,
                cache_read_input_tokens=cache_read_input_tokens,
                cache_creation_input_tokens=cache_creation_input_tokens,
            )
        except (APIError, json.JSONDecodeError, ValidationError, TypeError, IndexError) as exc:
            latency_ms = (time.perf_counter() - started) * 1000.0
            return AdapterCallResult(
                raw_payload=raw_payload,
                parsed=None,
                is_valid_json=False,
                latency_ms=latency_ms,
                prompt_tokens=prompt_tokens,
                completion_tokens=completion_tokens,
                routing_mode=routing_mode,
                error=str(exc),
                cache_read_input_tokens=cache_read_input_tokens,
                cache_creation_input_tokens=cache_creation_input_tokens,
            )


def load_eval_set(
    path: Path = DEFAULT_EVAL_SET_PATH,
    max_cases: int | None = None,
) -> list[dict[str, Any]]:
    """Load the golden evaluation fixtures from disk."""
    cases = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(cases, list):
        raise ValueError(f"Expected JSON list in {path}")
    if max_cases is not None:
        return cases[:max_cases]
    return cases


def estimate_cost_usd(
    model: str,
    prompt_tokens: int,
    completion_tokens: int,
    *,
    cache_read_tokens: int = 0,
    cache_creation_tokens: int = 0,
) -> float:
    """Estimate USD inference cost using static Foundation Model per-1M-token reference rates."""
    rates = STATIC_MODEL_PRICING_PER_1M_USD.get(model, {"input": 0.0, "output": 0.0})
    uncached_input = max(0, prompt_tokens - cache_read_tokens - cache_creation_tokens)
    input_cost = (
        (uncached_input + (0.1 * cache_read_tokens) + (1.25 * cache_creation_tokens)) / 1_000_000.0
    ) * rates["input"]
    output_cost = (completion_tokens / 1_000_000.0) * rates["output"]
    return round(input_cost + output_cost, 6)


def _norm_id(value: str | None) -> str | None:
    if value is None:
        return None
    cleaned = value.strip()
    if cleaned.lower() in _NULL_STRINGS:
        return None
    return cleaned.upper()


def _norm_amount(value: str | int | float | Decimal | None) -> Decimal | None:
    if value is None:
        return None
    if isinstance(value, str) and value.strip().lower() in _NULL_STRINGS:
        return None
    return parse_decimal(value)


def score_extraction(
    predicted: ExtractionResult | None,
    expected: dict[str, Any],
) -> tuple[int, int, dict[str, bool]]:
    """Score extracted fields against normalized golden expectations."""
    fields = (
        "policy_id",
        "claim_id",
        "incurred_amount",
        "action_category",
        "requires_senior_uw_approval",
    )
    if predicted is None:
        matches = {field: False for field in fields}
        return 0, len(fields), matches

    matches = {
        "policy_id": _norm_id(predicted.policy_id) == _norm_id(expected.get("policy_id")),
        "claim_id": _norm_id(predicted.claim_id) == _norm_id(expected.get("claim_id")),
        "incurred_amount": _norm_amount(predicted.incurred_amount)
        == _norm_amount(expected.get("incurred_amount")),
        "action_category": (
            predicted.action_category.strip().lower()
            == str(expected.get("action_category", "")).strip().lower()
        ),
        "requires_senior_uw_approval": (
            bool(predicted.requires_senior_uw_approval)
            is bool(expected.get("requires_senior_uw_approval"))
        ),
    }
    return sum(1 for matched in matches.values() if matched), len(fields), matches


def evaluate_model(
    adapter: StructuredExtractionAdapter,
    eval_cases: list[dict[str, Any]],
    *,
    max_workers: int = DEFAULT_MAX_WORKERS,
) -> tuple[BenchmarkSummary, list[CaseBenchmarkRecord]]:
    """Run one model across all golden cases and aggregate accuracy, latency, and cost."""
    if not eval_cases:
        raise ValueError("eval_cases must contain at least one case")

    routing_mode = (
        "openai_tools"
        if uses_tool_calling_for_structured_output(adapter.model)
        else "response_format"
    )

    def _run_case(case: dict[str, Any]) -> CaseBenchmarkRecord:
        expectations = case["expectations"]
        expected_fields = expectations["structured_expected"]
        question = case["inputs"]["question"]

        call_result = adapter.extract(question)
        matched, total, field_matches = score_extraction(call_result.parsed, expected_fields)
        return CaseBenchmarkRecord(
            case_id=expectations["case_id"],
            category=expectations["category"],
            is_valid_json=call_result.is_valid_json,
            matched_fields=matched,
            total_fields=total,
            field_matches=field_matches,
            latency_ms=round(call_result.latency_ms, 2),
            prompt_tokens=call_result.prompt_tokens,
            completion_tokens=call_result.completion_tokens,
            expected=expected_fields,
            predicted=call_result.parsed.model_dump() if call_result.parsed else None,
            error=call_result.error,
            cache_read_input_tokens=call_result.cache_read_input_tokens,
            cache_creation_input_tokens=call_result.cache_creation_input_tokens,
        )

    if max_workers > 1 and len(eval_cases) > 1:
        if uses_tool_calling_for_structured_output(adapter.model):
            first = _run_case(eval_cases[0])
            with ThreadPoolExecutor(max_workers=min(max_workers, len(eval_cases) - 1)) as pool:
                rest = list(pool.map(_run_case, eval_cases[1:]))
            records = [first, *rest]
        else:
            with ThreadPoolExecutor(max_workers=min(max_workers, len(eval_cases))) as pool:
                records = list(pool.map(_run_case, eval_cases))
    else:
        records = [_run_case(case) for case in eval_cases]

    n = len(records)

    latencies = [r.latency_ms for r in records]
    total_prompt_tokens = sum(r.prompt_tokens for r in records)
    total_completion_tokens = sum(r.completion_tokens for r in records)
    total_cache_read_tokens = sum(r.cache_read_input_tokens for r in records)
    total_cache_creation_tokens = sum(r.cache_creation_input_tokens for r in records)
    total_matched = sum(r.matched_fields for r in records)
    total_possible = sum(r.total_fields for r in records)
    exact_cases = sum(1 for r in records if r.matched_fields == r.total_fields)

    summary = BenchmarkSummary(
        model=adapter.model,
        routing_mode=routing_mode,
        cases_evaluated=n,
        json_validity_rate=round(sum(1 for r in records if r.is_valid_json) / n, 4),
        field_exact_match_rate=round(total_matched / total_possible, 4),
        case_exact_match_rate=round(exact_cases / n, 4),
        mean_latency_ms=round(float(np.mean(latencies)), 2),
        p95_latency_ms=round(float(np.percentile(latencies, 95)), 2),
        total_prompt_tokens=total_prompt_tokens,
        total_completion_tokens=total_completion_tokens,
        estimated_cost_usd=estimate_cost_usd(
            adapter.model,
            total_prompt_tokens,
            total_completion_tokens,
            cache_read_tokens=total_cache_read_tokens,
            cache_creation_tokens=total_cache_creation_tokens,
        ),
        total_cache_read_tokens=total_cache_read_tokens,
        total_cache_creation_tokens=total_cache_creation_tokens,
    )
    return summary, records


def _default_experiment_name(workspace: WorkspaceClient) -> str:
    env_name = os.environ.get("MLFLOW_EXPERIMENT_NAME")
    if env_name:
        return env_name
    user_name = workspace.current_user.me().user_name
    return f"/Users/{user_name}/insureops_benchmark"


def log_benchmark_to_mlflow(
    summaries: list[BenchmarkSummary],
    records_by_model: dict[str, list[CaseBenchmarkRecord]],
    *,
    experiment_name: str,
    profile: str | None = None,
    workspace: WorkspaceClient | None = None,
) -> str:
    """Log parent comparison run and per-model child runs to Databricks MLflow 3."""
    auth_ws = configure_databricks_mlflow_auth(profile, workspace=workspace)
    try:
        mlflow.set_tracking_uri("databricks")
        mlflow.set_experiment(experiment_name)

        timestamp = datetime.now(UTC).strftime("%Y%m%d_%H%M%S")
        with mlflow.start_run(run_name=f"insureops_llm_benchmark_{timestamp}") as parent_run:
            mlflow.set_tags(
                {
                    "milestone": "M4",
                    "benchmark_type": "open_vs_closed_structured_extraction",
                    "models": ",".join(s.model for s in summaries),
                }
            )
            for summary in summaries:
                with mlflow.start_run(run_name=summary.model, nested=True):
                    mlflow.log_params(
                        {
                            "model": summary.model,
                            "routing_mode": summary.routing_mode,
                            "cases_evaluated": summary.cases_evaluated,
                            "pricing_source": "static_reference_per_1m_usd",
                        }
                    )
                    mlflow.log_metrics(
                        {
                            "json_validity_rate": summary.json_validity_rate,
                            "field_exact_match_rate": summary.field_exact_match_rate,
                            "case_exact_match_rate": summary.case_exact_match_rate,
                            "mean_latency_ms": summary.mean_latency_ms,
                            "p95_latency_ms": summary.p95_latency_ms,
                            "total_prompt_tokens": float(summary.total_prompt_tokens),
                            "total_completion_tokens": float(summary.total_completion_tokens),
                            "total_cache_read_tokens": float(summary.total_cache_read_tokens),
                            "total_cache_creation_tokens": float(
                                summary.total_cache_creation_tokens
                            ),
                            "estimated_cost_usd": summary.estimated_cost_usd,
                        }
                    )
                    case_payload = [
                        asdict(record) for record in records_by_model.get(summary.model, [])
                    ]
                    mlflow.log_dict(
                        {"summary": asdict(summary), "cases": case_payload},
                        "case_results.json",
                    )
            return parent_run.info.run_id
    finally:
        if workspace is None:
            close_workspace_session(auth_ws)


def format_comparison_table(summaries: list[BenchmarkSummary]) -> str:
    """Render a readable comparison table of open vs. closed benchmark results."""
    lines = [
        (
            "| Model | Routing | Cases | JSON Valid | Field Match | "
            "Case Match | Mean ms | P95 ms | Prompt Tok | Comp Tok | Est USD |"
        ),
        "| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |",
    ]
    for s in summaries:
        lines.append(
            f"| {s.model} | {s.routing_mode} | {s.cases_evaluated} | "
            f"{s.json_validity_rate:.2%} | {s.field_exact_match_rate:.2%} | "
            f"{s.case_exact_match_rate:.2%} | {s.mean_latency_ms:.1f} | "
            f"{s.p95_latency_ms:.1f} | {s.total_prompt_tokens} | "
            f"{s.total_completion_tokens} | ${s.estimated_cost_usd:.6f} |"
        )
    return "\n".join(lines)


def _parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Benchmark open vs. closed Databricks Foundation Models",
    )
    parser.add_argument("--eval-set", type=Path, default=DEFAULT_EVAL_SET_PATH)
    parser.add_argument(
        "--models",
        nargs="+",
        default=[DEFAULT_OPEN_MODEL, DEFAULT_CLOSED_MODEL],
        help="Databricks serving endpoint names to compare",
    )
    parser.add_argument("--experiment-name", default=None)
    parser.add_argument("--profile", default=None, help="Databricks CLI profile name")
    parser.add_argument("--max-cases", type=int, default=None)
    parser.add_argument("--max-workers", type=int, default=DEFAULT_MAX_WORKERS)
    parser.add_argument("--no-mlflow", action="store_true", help="Skip MLflow logging")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    """CLI entrypoint running side-by-side LLM benchmark over curated golden cases."""
    args = _parse_args(argv)
    eval_cases = load_eval_set(args.eval_set, max_cases=args.max_cases)
    client, workspace = build_databricks_openai_client(profile=args.profile)
    try:

        def _run_model(model: str) -> tuple[str, BenchmarkSummary, list[CaseBenchmarkRecord]]:
            adapter = StructuredExtractionAdapter(client=client, model=model)
            summary, records = evaluate_model(
                adapter,
                eval_cases,
                max_workers=max(1, args.max_workers),
            )
            return model, summary, records

        if len(args.models) > 1:
            with ThreadPoolExecutor(max_workers=len(args.models)) as model_pool:
                results = list(model_pool.map(_run_model, args.models))
        else:
            results = [_run_model(model) for model in args.models]

        summaries = [summary for _, summary, _ in results]
        records_by_model = {model: records for model, _, records in results}

        print(format_comparison_table(summaries))

        if not args.no_mlflow:
            experiment_name = args.experiment_name or _default_experiment_name(workspace)
            run_id = log_benchmark_to_mlflow(
                summaries,
                records_by_model,
                experiment_name=experiment_name,
                profile=args.profile,
                workspace=workspace,
            )
            print(f"Logged MLflow parent run {run_id} in experiment {experiment_name}")

        return 0
    finally:
        with contextlib.suppress(Exception):
            client.close()
        close_workspace_session(workspace)


if __name__ == "__main__":
    rc = main()
    if rc != 0:
        raise SystemExit(rc)
