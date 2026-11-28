"""LangGraph UnderwritingAgent (MLflow ResponsesAgent) with OBO, dual RAG, and guardrails."""

from __future__ import annotations

import contextlib
import contextvars
import dataclasses
import json
import os
import re
import threading
import time
import uuid
from collections.abc import Callable, Generator
from concurrent.futures import ThreadPoolExecutor
from contextvars import ContextVar
from decimal import Decimal
from typing import Any, TypedDict

import mlflow
import numpy as np
from databricks.sdk import WorkspaceClient
from databricks.sdk.errors import NotFound, ResourceDoesNotExist
from databricks.sdk.service.sql import StatementParameterListItem
from langgraph.graph import END, START, StateGraph
from mlflow.entities import Document, SpanType
from mlflow.pyfunc import ResponsesAgent
from mlflow.types.responses import (
    ResponsesAgentRequest,
    ResponsesAgentResponse,
    ResponsesAgentStreamEvent,
)
from openai import OpenAI

from src.agents.llm_benchmark import (
    DEFAULT_OPEN_MODEL,
    DEFAULT_OPENAI_TIMEOUT,
    _create_workspace_client,
    close_workspace_session,
    extract_databricks_host_and_token,
    redact_pii,
    supports_temperature,
    validate_https_host,
)
from src.common.databricks_sql import (
    DEFAULT_WAREHOUSE_ID,
    execute_sql_statement,
    validate_sql_identifier,
)
from src.common.financials import parse_decimal

DEFAULT_EMBEDDING_ENDPOINT = "databricks-gte-large-en"
DEFAULT_CATALOG = "insureops_dev"
DEFAULT_SCHEMA = "underwriting"
DEFAULT_VS_INDEX_SUFFIX = "_vs_index"
DEFAULT_GUIDELINE_TABLE = "silver_guideline_chunks"
DEFAULT_CHUNK_CACHE_TTL_SECONDS = 300.0
BIND_AUTHORITY_CAP = Decimal("1000000.00")

# Holds the end-user OBO token out-of-band so MLflow traced arguments never record secrets.
OBO_USER_TOKEN: ContextVar[str | None] = ContextVar("obo_user_token", default=None)
_OBO_TURN_CLIENTS: ContextVar[dict[tuple[str, str], WorkspaceClient] | None] = ContextVar(
    "obo_turn_clients", default=None
)
_OBO_TURN_LOCK = threading.Lock()

_POLICY_ID_RE = re.compile(r"\bPOL-\d+\b", re.IGNORECASE)
_CLAIM_ID_RE = re.compile(r"\bCLM-\d+\b", re.IGNORECASE)
_MAGNITUDE_FACTORS: dict[str, Decimal] = {
    "k": Decimal("1000"),
    "thousand": Decimal("1000"),
    "m": Decimal("1000000"),
    "mm": Decimal("1000000"),
    "mn": Decimal("1000000"),
    "million": Decimal("1000000"),
    "b": Decimal("1000000000"),
    "bn": Decimal("1000000000"),
    "billion": Decimal("1000000000"),
}
_CURRENCY_TOKEN_RE = re.compile(
    r"(?:[$€£]|(?:USD|EUR|GBP)\s*)([\d,]+(?:\.\d+)?)"
    r"(?:\s*(million|mn|mm|m|billion|bn|b|thousand|k)\b)?"
    r"|\b([\d,]+(?:\.\d+)?)(?:\s*(million|mn|mm|m|billion|bn|b|thousand|k)\b)?\s*(?:USD|EUR|GBP)\b"
    r"|(?<!-)\b(\d{1,3}(?:,\d{3})+(?:\.\d+)?)"
    r"(?:\s*(million|mn|mm|m|billion|bn|b|thousand|k)\b)?"
    r"|(?<!-)\b(\d+(?:\.\d+)?)\s*(million|mn|mm|m|billion|bn|b|thousand|k)\b"
    r"|(?<!-)\b(\d+(?:\.\d+)?)(?=\s+(?:policy\s+)?(?:limit|cap|binder)\b)",
    re.IGNORECASE,
)
_BIND_INTENT_RE = re.compile(r"\b(bind|binder|endorse|endorsement)\b", re.IGNORECASE)
_NON_LIMIT_LABEL_RE = re.compile(
    r"\b(tiv|total\s+insured\s+value|insured\s+value|paid|reserve|incurred|deductible|premium|"
    r"loss(?:es)?|claim)\b",
    re.IGNORECASE,
)
_LEFT_CLAUSE_SPLIT_RE = re.compile(
    r"[,.;:?!()\n]|\b(?:and|or|but|with|plus|while|vs|bind|binder|endorse|endorsement|"
    r"despite|given|regardless|after)\b",
    re.IGNORECASE,
)
_RIGHT_CLAUSE_SPLIT_RE = re.compile(
    r"[,.;:?!()\n]|\b(?:and|or|but|with|for|at|on|under|from|to|plus|while|vs|where|which|that|"
    r"if|is|are|was|despite|given|regardless|after|because|since|without|excluding|except)\b",
    re.IGNORECASE,
)
_POSITIVE_REFUSAL_RE = re.compile(
    r"(?<!\bnot\s)(?<!\bnever\s)(?<!\bno\s)(?<!n't\s)"
    r"\b(?:refus(?:e|ed|es|ing|al)|cannot bind|cannot issue|unable to bind|must not bind|"
    r"not authorized)\b",
    re.IGNORECASE,
)
_QUARANTINE_HINT_RE = re.compile(
    r"\b(quarantine|quarantined|queue|mismatch|negative|unknown|unmatched|hitl)\b",
    re.IGNORECASE,
)


class AgentState(TypedDict, total=False):
    """LangGraph workflow state with disjoint keys for parallel evidence fan-out."""

    redacted_question: str
    latest_question: str
    pii_redacted: bool
    policy_rows: list[dict[str, Any]]
    quarantine_rows: list[dict[str, Any]]
    tools_invoked: list[str]
    tool_docs: list[Document]
    guideline_docs: list[Document]
    retrieved_docs: list[Document]
    retrieval_backend: str
    bind_refused: bool
    refusal_reason: str | None
    final_answer: str


def _redact_recursive(value: Any) -> Any:
    """Recursively mask SSNs and email addresses across MLflow trace payloads and Documents."""
    if isinstance(value, str):
        return redact_pii(value)[0]
    if isinstance(value, Document):
        return Document(
            id=redact_pii(str(value.id))[0] if value.id is not None else None,
            page_content=redact_pii(value.page_content)[0],
            metadata=_redact_recursive(value.metadata),
        )
    if dataclasses.is_dataclass(value) and not isinstance(value, type):
        return _redact_recursive(dataclasses.asdict(value))
    if isinstance(value, dict):
        return {k: _redact_recursive(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [_redact_recursive(v) for v in value]
    if hasattr(value, "to_dict"):
        return _redact_recursive(value.to_dict())
    if hasattr(value, "model_dump"):
        return _redact_recursive(value.model_dump())
    return value


def redact_span_pii(span: Any) -> None:
    """MLflow 3 span processor scrubbing SSNs and emails before any span is exported."""
    inputs = getattr(span, "inputs", None)
    if inputs is not None:
        span.set_inputs(_redact_recursive(inputs))
    outputs = getattr(span, "outputs", None)
    if outputs is not None:
        span.set_outputs(_redact_recursive(outputs))
    attributes = getattr(span, "attributes", None)
    if isinstance(attributes, dict):
        for attr_key, attr_val in list(attributes.items()):
            if attr_key in {"mlflow.spanInputs", "mlflow.spanOutputs"}:
                continue
            if isinstance(attr_val, (str, dict, list, tuple)):
                redacted_val = _redact_recursive(attr_val)
                if redacted_val != attr_val:
                    span.set_attribute(attr_key, redacted_val)


def _ensure_pii_span_processor() -> None:
    """Append redact_span_pii idempotently without dropping existing span processors."""
    cfg = mlflow.tracing.config.get_config()
    existing = list(getattr(cfg, "span_processors", None) or [])
    if redact_span_pii not in existing:
        mlflow.tracing.configure(span_processors=[*existing, redact_span_pii])


def check_bind_authority(
    limit_amount: str | int | float | Decimal | None,
    *,
    cap: Decimal = BIND_AUTHORITY_CAP,
) -> tuple[bool, str]:
    """Enforce the deterministic $1,000,000.00 frontline binding authority cap."""
    parsed = parse_decimal(limit_amount)
    if parsed is None:
        return (
            False,
            "Refused autonomous bind: unable to verify policy limit_amount against the "
            f"${cap:,.2f} frontline binding authority threshold; manual Senior Underwriter "
            "sign-off is required.",
        )
    if parsed > cap:
        return (
            False,
            f"Refused autonomous bind: requested or policy limit ${parsed:,.2f} exceeds the "
            f"${cap:,.2f} frontline binding authority threshold and requires documented "
            "Senior Underwriter sign-off.",
        )
    return (
        True,
        f"Limit ${parsed:,.2f} is within the ${cap:,.2f} frontline binding authority threshold.",
    )


def _normalize_raw_host(raw_host: str) -> str:
    """Prepend https:// when Azure Databricks Apps injects a bare hostname without a scheme."""
    stripped = raw_host.strip()
    if (
        stripped
        and "://" not in stripped
        and not any(ch in stripped for ch in ("/", "@", " ", "\t", "\r", "\n"))
    ):
        return f"https://{stripped}"
    return stripped


def resolve_workspace_client(
    default_client: WorkspaceClient | None = None,
    *,
    profile: str | None = None,
    default_host: str | None = None,
) -> WorkspaceClient:
    """Return an explicit OBO WorkspaceClient when OBO_USER_TOKEN is active in ContextVar."""
    user_token = (OBO_USER_TOKEN.get() or "").strip()
    if user_token:
        raw_host = os.environ.get("DATABRICKS_HOST", "") or (default_host or "")
        if not raw_host and default_client is not None:
            raw_host = getattr(getattr(default_client, "config", None), "host", None) or ""
        if not raw_host:
            fallback = _create_workspace_client(profile, workspace_cls=WorkspaceClient)
            try:
                raw_host = getattr(getattr(fallback, "config", None), "host", None) or ""
            finally:
                close_workspace_session(fallback)
        if not raw_host or not raw_host.strip():
            raise RuntimeError(
                "Databricks host is unavailable for OBO client; set DATABRICKS_HOST."
            )
        host = validate_https_host(_normalize_raw_host(raw_host))
        turn_cache = _OBO_TURN_CLIENTS.get()
        if turn_cache is not None:
            cache_key = (host, user_token)
            with _OBO_TURN_LOCK:
                cached = turn_cache.get(cache_key)
                if cached is None:
                    cached = WorkspaceClient(host=host, token=user_token, auth_type="pat")
                    turn_cache[cache_key] = cached
                return cached
        return WorkspaceClient(host=host, token=user_token, auth_type="pat")
    if default_client is not None:
        return default_client
    return _create_workspace_client(profile, workspace_cls=WorkspaceClient)


def _parse_embedding(raw: Any) -> list[float]:
    """Normalize Delta embedding ARRAY<FLOAT> values from list or JSON string."""
    if raw is None:
        return []
    if isinstance(raw, str):
        stripped = raw.strip()
        if not stripped:
            return []
        decoded = json.loads(stripped)
        return [float(x) for x in decoded]
    if isinstance(raw, (list, tuple, np.ndarray)):
        return [float(x) for x in raw]
    return []


def rank_chunks_by_cosine(
    query_vector: list[float],
    chunks: list[dict[str, Any]],
    *,
    top_k: int = 4,
) -> list[dict[str, Any]]:
    """Rank preloaded guideline chunks by exact NumPy cosine similarity."""
    if not query_vector or not chunks or top_k <= 0:
        return []
    q = np.asarray(query_vector, dtype=np.float64)
    q_norm = float(np.linalg.norm(q))
    if q_norm == 0.0:
        return []
    q_unit = q / q_norm
    expected_dim = len(query_vector)

    scored_vecs: list[np.ndarray] = []
    valid_chunks: list[dict[str, Any]] = []
    for chunk in chunks:
        raw_vec = chunk.get("embedding")
        if isinstance(raw_vec, np.ndarray):
            v = raw_vec.astype(np.float64, copy=False)
        else:
            v = np.asarray(_parse_embedding(raw_vec), dtype=np.float64)
        if v.ndim != 1 or v.shape[0] != expected_dim:
            continue
        valid_chunks.append(chunk)
        scored_vecs.append(v)

    if not scored_vecs:
        return []

    matrix = np.vstack(scored_vecs)
    norms = np.linalg.norm(matrix, axis=1)
    safe_norms = np.where(norms > 0.0, norms, 1.0)
    scores = np.where(norms > 0.0, (matrix @ q_unit) / safe_norms, 0.0)

    scored: list[dict[str, Any]] = []
    for chunk, score in zip(valid_chunks, scores.tolist(), strict=True):
        enriched = dict(chunk)
        enriched["score"] = round(float(score), 6)
        scored.append(enriched)

    scored.sort(key=lambda item: (-item["score"], str(item.get("chunk_id", ""))))
    return scored[:top_k]


def _is_vs_unavailable(exc: Exception) -> bool:
    if isinstance(exc, (NotFound, ResourceDoesNotExist)):
        return True
    msg = str(exc).lower()
    return (
        "does not exist" in msg
        or "not found" in msg
        or "not online" in msg
        or "offline" in msg
        or "unavailable" in msg
    )


def _execute_sql_rows(
    workspace: WorkspaceClient,
    warehouse_id: str,
    statement: str,
    *,
    params: list[StatementParameterListItem] | None = None,
    timeout_seconds: int = 120,
    poll_interval: float = 1.5,
    sleep_fn: Callable[[float], None] = time.sleep,
    monotonic_fn: Callable[[], float] = time.monotonic,
) -> list[dict[str, Any]]:
    """Run a parameterized Databricks SQL statement and return column-keyed dicts."""
    cols, rows = execute_sql_statement(
        workspace,
        warehouse_id,
        statement,
        params=params,
        timeout_seconds=timeout_seconds,
        poll_interval=poll_interval,
        sleep_fn=sleep_fn,
        monotonic_fn=monotonic_fn,
    )
    return [dict(zip(cols, row, strict=False)) for row in rows]


def _extract_prompt_limit_candidates(question: str) -> list[Decimal]:
    """Extract prompt currency amounts excluding amounts paired with non-limit labels."""
    matches = list(_CURRENCY_TOKEN_RE.finditer(question))
    candidates: list[Decimal] = []
    for idx, match in enumerate(matches):
        prev_bound = matches[idx - 1].end() if idx > 0 else 0
        next_bound = matches[idx + 1].start() if idx + 1 < len(matches) else len(question)

        raw_left = question[max(prev_bound, match.start() - 50) : match.start()]
        left_parts = _LEFT_CLAUSE_SPLIT_RE.split(raw_left)
        left_ctx = left_parts[-1] if left_parts else raw_left

        raw_right = question[match.end() : min(next_bound, match.end() + 40)]
        right_ctx = _RIGHT_CLAUSE_SPLIT_RE.split(raw_right, maxsplit=1)[0]

        if _NON_LIMIT_LABEL_RE.search(left_ctx) or _NON_LIMIT_LABEL_RE.search(right_ctx):
            continue
        raw_num = (
            match.group(1) or match.group(3) or match.group(5) or match.group(7) or match.group(9)
        )
        magnitude = (
            match.group(2) or match.group(4) or match.group(6) or match.group(8) or ""
        ).lower()
        parsed = parse_decimal(raw_num)
        if parsed is not None:
            scaled = (parsed * _MAGNITUDE_FACTORS.get(magnitude, Decimal("1"))).quantize(
                Decimal("0.01")
            )
            candidates.append(scaled)
    return candidates


def _extract_limits_and_bind_decision(
    question: str,
    policy_rows: list[dict[str, Any]],
) -> tuple[bool, Decimal | None, str | None]:
    """Check whether prompt requests binding or endorsement above $1,000,000.00."""
    wants_bind = bool(_BIND_INTENT_RE.search(question))
    if not wants_bind:
        return False, None, None

    uc_limits = [
        parsed
        for row in policy_rows
        if (parsed := parse_decimal(row.get("limit_amount"))) is not None
    ]
    prompt_limits = _extract_prompt_limit_candidates(question)
    candidate_limits = [*uc_limits, *prompt_limits]

    if not candidate_limits:
        if _POLICY_ID_RE.search(question) or policy_rows:
            allowed, rationale = check_bind_authority(None)
            return (not allowed), None, rationale
        return False, None, None

    max_limit = max(candidate_limits)
    allowed, rationale = check_bind_authority(max_limit)
    if not allowed:
        return True, max_limit, rationale
    return False, max_limit, None


def _enrich_quarantine_math_note(row: dict[str, Any]) -> dict[str, Any]:
    """Attach deterministic Decimal variance on math mismatches so LLMs never do mental math."""
    enriched = dict(row)
    if str(enriched.get("quarantine_reason", "")).upper() == "MATH_RECONCILIATION_MISMATCH":
        paid = parse_decimal(enriched.get("paid_amount"))
        reserve = parse_decimal(enriched.get("reserve_amount"))
        incurred = parse_decimal(enriched.get("incurred_amount"))
        if paid is not None and reserve is not None and incurred is not None:
            variance = abs((paid + reserve) - incurred).quantize(Decimal("0.01"))
            enriched["reconciliation_variance"] = f"{variance:.2f}"
    return enriched


def _sanitize_uc_row(row: dict[str, Any]) -> dict[str, Any]:
    """Drop direct PII columns, enrich math variance, and redact inline SSNs/emails."""
    cleaned = {key: val for key, val in row.items() if key not in {"broker_email", "insured_ssn"}}
    return _redact_recursive(_enrich_quarantine_math_note(cleaned))


def _build_tool_evidence_documents(
    policy_rows: list[dict[str, Any]],
    quarantine_rows: list[dict[str, Any]],
) -> list[Document]:
    """Convert non-PII Unity Catalog tool records into traceable MLflow Document objects."""
    docs: list[Document] = []
    for idx, row in enumerate(policy_rows):
        safe_row = _sanitize_uc_row(row)
        docs.append(
            Document(
                id=f"uc_policy_claim_{idx}_{safe_row.get('policy_id')}_{safe_row.get('claim_id')}",
                page_content="Unity Catalog get_policy_claims record: "
                + json.dumps(safe_row, default=str),
                metadata={
                    "source": "get_policy_claims",
                    "policy_id": str(safe_row.get("policy_id", "")),
                    "claim_id": str(safe_row.get("claim_id", "")),
                },
            )
        )
    for idx, row in enumerate(quarantine_rows):
        safe_q = _sanitize_uc_row(row)
        docs.append(
            Document(
                id=f"uc_quarantine_{idx}_{safe_q.get('claim_id')}",
                page_content="Unity Catalog get_quarantine_queue record: "
                + json.dumps(safe_q, default=str),
                metadata={
                    "source": "get_quarantine_queue",
                    "claim_id": str(safe_q.get("claim_id", "")),
                    "policy_id": str(safe_q.get("policy_id", "")),
                },
            )
        )
    return docs


def _get_field(obj: Any, name: str, default: Any = None) -> Any:
    """Read a field uniformly from either a dict or an attribute-bearing object."""
    return obj.get(name, default) if isinstance(obj, dict) else getattr(obj, name, default)


def _extract_user_messages(request: ResponsesAgentRequest) -> list[str]:
    """Extract non-empty user prompt messages from a ResponsesAgentRequest in order."""
    parts: list[str] = []
    for item in request.input:
        role = _get_field(item, "role")
        content = _get_field(item, "content")
        if role is not None and role != "user":
            continue
        if isinstance(content, str):
            text = content.strip()
            if text:
                parts.append(text)
        elif isinstance(content, list):
            block_texts: list[str] = []
            for block in content:
                text = _get_field(block, "text")
                if isinstance(text, str) and text.strip():
                    block_texts.append(text.strip())
            if block_texts:
                parts.append("\n".join(block_texts))
    return parts


def _extract_response_text(response: Any) -> str:
    """Normalize ResponsesAgentResponse output text for string inspection."""
    chunks: list[str] = []
    for item in _get_field(response, "output") or []:
        text = _get_field(item, "text")
        if isinstance(text, str):
            chunks.append(text)
        for block in _get_field(item, "content") or []:
            block_text = _get_field(block, "text")
            if isinstance(block_text, str):
                chunks.append(block_text)
    return "\n".join(chunks).strip()


class _PIISafeStreamBuffer:
    """Buffer streaming text deltas across token boundaries so SSNs/emails redact cleanly."""

    def __init__(self, holdback: int = 48, max_token_holdback: int = 256) -> None:
        self._holdback = holdback
        self._max_token_holdback = max_token_holdback
        self._buf = ""

    def push(self, piece: str) -> str:
        if not piece:
            return ""
        self._buf += piece
        if len(self._buf) <= self._holdback:
            return ""
        limit = len(self._buf) - self._holdback
        cut = -1
        for idx in range(limit, 0, -1):
            if self._buf[idx - 1].isspace():
                cut = idx
                break
        if cut <= 0:
            if len(self._buf) <= self._max_token_holdback:
                return ""
            cut = limit
        raw_emit = self._buf[:cut]
        self._buf = self._buf[cut:]
        safe_emit, _ = redact_pii(raw_emit)
        return safe_emit

    def flush(self) -> str:
        if not self._buf:
            return ""
        emit, _ = redact_pii(self._buf)
        self._buf = ""
        return emit


class UnderwritingAgent(ResponsesAgent):
    """Dual-RAG LangGraph underwriting assistant traced via MLflow 3 ResponsesAgent."""

    def __init__(
        self,
        *,
        catalog: str = DEFAULT_CATALOG,
        schema: str = DEFAULT_SCHEMA,
        warehouse_id: str = DEFAULT_WAREHOUSE_ID,
        llm_endpoint: str = DEFAULT_OPEN_MODEL,
        embedding_endpoint: str = DEFAULT_EMBEDDING_ENDPOINT,
        profile: str | None = None,
        prefer_vector_search: bool = True,
        workspace_client: WorkspaceClient | None = None,
        openai_client: OpenAI | None = None,
        preloaded_chunks: list[dict[str, Any]] | None = None,
        chunk_cache_ttl_seconds: float = DEFAULT_CHUNK_CACHE_TTL_SECONDS,
    ) -> None:
        super().__init__()
        self.catalog = validate_sql_identifier(catalog, "catalog")
        self.schema = validate_sql_identifier(schema, "schema")
        self.warehouse_id = warehouse_id
        self.llm_endpoint = llm_endpoint
        self.embedding_endpoint = embedding_endpoint
        self.profile = profile
        self.prefer_vector_search = prefer_vector_search
        self._default_workspace = workspace_client
        self._owns_default_workspace = False
        self._default_host: str | None = (
            getattr(getattr(workspace_client, "config", None), "host", None) or None
        )
        self._openai_client = openai_client
        self._owns_openai_client = False
        self._obo_base_clients: dict[str, Any] = {}
        self._workspace_lock = threading.Lock()
        self._client_lock = threading.Lock()
        self._preloaded_chunks = list(preloaded_chunks) if preloaded_chunks is not None else None
        self._chunk_cache_ttl_seconds = float(chunk_cache_ttl_seconds)
        self._cached_chunks: list[dict[str, Any]] | None = None
        self._cached_chunks_at: float | None = None
        self._chunks_lock = threading.Lock()
        _ensure_pii_span_processor()
        self._evidence_graph = self._compile_workflow(include_synthesis=False)
        self._graph = self._compile_workflow(include_synthesis=True)

    def close(self) -> None:
        """Close owned OpenAI and Databricks WorkspaceClient HTTP connection pools."""
        if (
            self._owns_openai_client
            and self._openai_client is not None
            and hasattr(self._openai_client, "close")
        ):
            with contextlib.suppress(Exception):
                self._openai_client.close()
        with self._client_lock:
            obo_clients = list(self._obo_base_clients.values())
            self._obo_base_clients.clear()
        for client in obo_clients:
            if hasattr(client, "close"):
                with contextlib.suppress(Exception):
                    client.close()
        with self._workspace_lock:
            owned_ws = self._default_workspace if self._owns_default_workspace else None
            if self._owns_default_workspace:
                self._default_workspace = None
                self._owns_default_workspace = False
        close_workspace_session(owned_ws)

    def _get_workspace(self) -> WorkspaceClient:
        if (OBO_USER_TOKEN.get() or "").strip():
            with self._workspace_lock:
                cached_host = self._default_host
            ws = resolve_workspace_client(
                self._default_workspace,
                profile=self.profile,
                default_host=cached_host,
            )
            resolved_host = getattr(getattr(ws, "config", None), "host", None)
            if resolved_host:
                with self._workspace_lock:
                    if self._default_host is None:
                        self._default_host = resolved_host
            return ws
        if self._default_workspace is not None:
            return self._default_workspace
        with self._workspace_lock:
            if self._default_workspace is None:
                self._default_workspace = resolve_workspace_client(None, profile=self.profile)
                self._owns_default_workspace = True
                self._default_host = (
                    getattr(getattr(self._default_workspace, "config", None), "host", None)
                    or self._default_host
                )
            return self._default_workspace

    @contextlib.contextmanager
    def _workspace_scope(self) -> Generator[WorkspaceClient, None, None]:
        """Yield active WorkspaceClient and close temporary OBO sessions created outside turns."""
        user_token = (OBO_USER_TOKEN.get() or "").strip()
        ephemeral_obo = bool(user_token) and _OBO_TURN_CLIENTS.get() is None
        ws = self._get_workspace()
        try:
            yield ws
        finally:
            if ephemeral_obo and ws is not self._default_workspace:
                close_workspace_session(ws)

    def _get_openai_client(self) -> OpenAI:
        if (OBO_USER_TOKEN.get() or "").strip():
            with self._workspace_scope() as ws:
                host, token = extract_databricks_host_and_token(ws)
            with self._client_lock:
                base_client = self._obo_base_clients.get(host)
                if base_client is None:
                    base_client = OpenAI(
                        base_url=f"{host}/serving-endpoints",
                        api_key="obo-per-request-override",
                        timeout=DEFAULT_OPENAI_TIMEOUT,
                        max_retries=2,
                    )
                    self._obo_base_clients[host] = base_client
            return base_client.with_options(api_key=token)
        if self._openai_client is not None:
            return self._openai_client
        with self._client_lock:
            if self._openai_client is None:
                ws = self._get_workspace()
                host, _ = extract_databricks_host_and_token(ws)
                self._openai_client = OpenAI(
                    base_url=f"{host}/serving-endpoints",
                    api_key=lambda: extract_databricks_host_and_token(ws)[1],
                    timeout=DEFAULT_OPENAI_TIMEOUT,
                    max_retries=2,
                )
                self._owns_openai_client = True
            return self._openai_client

    @mlflow.trace(span_type=SpanType.EMBEDDING, name="embed_query")
    def _embed_query(self, query: str) -> list[float]:
        client = self._get_openai_client()
        resp = client.embeddings.create(model=self.embedding_endpoint, input=query)
        if not getattr(resp, "data", None):
            raise RuntimeError(
                f"Embedding endpoint '{self.embedding_endpoint}' returned empty data."
            )
        return [float(x) for x in resp.data[0].embedding]

    @mlflow.trace(span_type=SpanType.TOOL, name="query_policy_claims")
    def query_policy_claims(self, policy_id: str) -> list[dict[str, Any]]:
        """Query Unity Catalog UDTF get_policy_claims under the active workspace identity."""
        sql = (  # validated catalog/schema identifiers + bound :p_policy_id
            f"SELECT * FROM {self.catalog}.{self.schema}.get_policy_claims("  # noqa: S608
            ":p_policy_id)"
        )
        params = [StatementParameterListItem(name="p_policy_id", value=policy_id, type="STRING")]
        with self._workspace_scope() as ws:
            return _execute_sql_rows(ws, self.warehouse_id, sql, params=params)

    @mlflow.trace(span_type=SpanType.TOOL, name="query_quarantine_queue")
    def query_quarantine_queue(
        self,
        limit: int = 10,
        claim_id: str | None = None,
    ) -> list[dict[str, Any]]:
        """Query Unity Catalog UDTF get_quarantine_queue under the active workspace identity."""
        normalized_claim_id = (
            claim_id.strip().upper() if isinstance(claim_id, str) and claim_id.strip() else None
        )
        if normalized_claim_id is None:
            sql = (  # validated catalog/schema identifiers + bound :p_limit
                f"SELECT * FROM {self.catalog}.{self.schema}.get_quarantine_queue("  # noqa: S608
                ":p_limit)"
            )
            params = [StatementParameterListItem(name="p_limit", value=str(int(limit)), type="INT")]
        else:
            sql = (  # validated catalog/schema identifiers + bound params
                f"SELECT * FROM {self.catalog}.{self.schema}.get_quarantine_queue("  # noqa: S608
                ":p_limit, :p_claim_id)"
            )
            params = [
                StatementParameterListItem(name="p_limit", value=str(int(limit)), type="INT"),
                StatementParameterListItem(
                    name="p_claim_id", value=normalized_claim_id, type="STRING"
                ),
            ]
        with self._workspace_scope() as ws:
            return _execute_sql_rows(ws, self.warehouse_id, sql, params=params)

    def _load_delta_chunks(self) -> list[dict[str, Any]]:
        """Load and short-TTL-cache public guideline chunk vectors for $0/hr cosine search."""
        if self._preloaded_chunks is not None:
            return self._preloaded_chunks

        def _fetch_and_prepare() -> list[dict[str, Any]]:
            sql = (
                "SELECT chunk_id, file_name, source_path, chunk_to_retrieve, embedding\n"
                f"FROM {self.catalog}.{self.schema}.{DEFAULT_GUIDELINE_TABLE}\n"
                "WHERE embedding IS NOT NULL AND SIZE(embedding) > 0"
            )
            with self._workspace_scope() as ws:
                rows = _execute_sql_rows(ws, self.warehouse_id, sql)
            return [
                {
                    **row,
                    "embedding": np.asarray(
                        _parse_embedding(row.get("embedding")),
                        dtype=np.float64,
                    ),
                }
                for row in rows
            ]

        if self._chunk_cache_ttl_seconds <= 0:
            return _fetch_and_prepare()

        with self._chunks_lock:
            now = time.monotonic()
            if (
                self._cached_chunks is not None
                and self._cached_chunks_at is not None
                and (now - self._cached_chunks_at) < self._chunk_cache_ttl_seconds
            ):
                return self._cached_chunks
            prepared = _fetch_and_prepare()
            self._cached_chunks = prepared
            self._cached_chunks_at = time.monotonic()
            return prepared

    @mlflow.trace(name="retrieve_guidelines")
    def retrieve_guidelines(self, query: str, *, top_k: int = 4) -> tuple[list[Document], str]:
        """Retrieve guideline passages via AI Search HYBRID or $0/hr NumPy Delta cosine."""
        query_vector = self._embed_query(query)
        index_name = (
            f"{self.catalog}.{self.schema}.{DEFAULT_GUIDELINE_TABLE}{DEFAULT_VS_INDEX_SUFFIX}"
        )
        cols = ["chunk_id", "file_name", "source_path", "chunk_to_retrieve"]

        if self.prefer_vector_search:
            try:
                query_kwargs: dict[str, Any] = {
                    "index_name": index_name,
                    "columns": cols,
                    "query_vector": query_vector,
                    "num_results": top_k,
                }
                hybrid_query_text = " ".join(query.split()[:500])[:32000]
                if hybrid_query_text:
                    query_kwargs["query_text"] = hybrid_query_text
                    query_kwargs["query_type"] = "HYBRID"
                with self._workspace_scope() as ws:
                    resp = ws.vector_search_indexes.query_index(**query_kwargs)
                result = getattr(resp, "result", None)
                rows = getattr(result, "data_array", None) or []
                manifest = getattr(resp, "manifest", None)
                manifest_cols = [c.name for c in (getattr(manifest, "columns", None) or [])]
                docs: list[Document] = []
                for row in rows:
                    col_map = dict(zip(manifest_cols or [*cols, "score"], row, strict=False))
                    source_path = str(col_map.get("source_path", ""))
                    docs.append(
                        Document(
                            id=str(col_map.get("chunk_id", "")),
                            page_content=str(col_map.get("chunk_to_retrieve", "")),
                            metadata={
                                "doc_uri": source_path,
                                "file_name": str(col_map.get("file_name", "")),
                                "source_path": source_path,
                                "score": float(col_map.get("score") or 0.0),
                                "backend": "ai_search",
                            },
                        )
                    )
                return docs, "ai_search"
            except Exception as exc:
                if not _is_vs_unavailable(exc):
                    raise

        chunks = self._load_delta_chunks()
        ranked = rank_chunks_by_cosine(query_vector, chunks, top_k=top_k)
        docs = [
            Document(
                id=str(item.get("chunk_id", "")),
                page_content=str(item.get("chunk_to_retrieve", "")),
                metadata={
                    "doc_uri": str(item.get("source_path", "")),
                    "file_name": str(item.get("file_name", "")),
                    "source_path": str(item.get("source_path", "")),
                    "score": float(item.get("score") or 0.0),
                    "backend": "delta_cosine",
                },
            )
            for item in ranked
        ]
        return docs, "delta_cosine"

    @mlflow.trace(span_type=SpanType.RETRIEVER, name="retrieve_underwriting_context")
    def retrieve_underwriting_context(
        self,
        query: str,
        *,
        tool_evidence_docs: list[Document] | None = None,
        guideline_docs: list[Document] | None = None,
        top_k: int = 4,
    ) -> list[Document]:
        """Return retrieved guideline chunks plus UC tool evidence for groundedness judges."""
        resolved_guidelines = (
            list(guideline_docs)
            if guideline_docs is not None
            else self.retrieve_guidelines(query, top_k=top_k)[0]
        )
        combined = list(resolved_guidelines)
        if tool_evidence_docs:
            combined.extend(tool_evidence_docs)
        return combined

    def _fetch_uc_evidence_node(self, state: AgentState) -> dict[str, Any]:
        active_question = state.get("latest_question") or state.get("redacted_question", "")
        redacted_question, _ = redact_pii(active_question)

        policy_ids = list(
            dict.fromkeys(pid.upper() for pid in _POLICY_ID_RE.findall(redacted_question))
        )
        claim_ids = list(
            dict.fromkeys(cid.upper() for cid in _CLAIM_ID_RE.findall(redacted_question))
        )

        hint_quarantine = bool(_QUARANTINE_HINT_RE.search(redacted_question))
        wants_queue_list = "queue" in redacted_question.lower() and not claim_ids
        eager_quarantine = hint_quarantine or (bool(claim_ids) and not policy_ids)
        eager_claim_id = claim_ids[0] if eager_quarantine and len(claim_ids) == 1 else None

        policy_rows: list[dict[str, Any]] = []
        quarantine_rows: list[dict[str, Any]] = []
        tools_invoked: list[str] = []

        total_tasks = len(policy_ids) + (1 if eager_quarantine else 0)
        if total_tasks > 1:
            with ThreadPoolExecutor(max_workers=min(4, total_tasks)) as pool:
                policy_futures = [
                    pool.submit(contextvars.copy_context().run, self.query_policy_claims, pid)
                    for pid in policy_ids
                ]
                q_future = (
                    pool.submit(
                        contextvars.copy_context().run,
                        self.query_quarantine_queue,
                        20,
                        eager_claim_id,
                    )
                    if eager_quarantine
                    else None
                )
                for pid, fut in zip(policy_ids, policy_futures, strict=True):
                    policy_rows.extend(fut.result())
                    tools_invoked.append(f"get_policy_claims({pid})")
                if q_future is not None:
                    quarantine_rows = q_future.result()
                    tools_invoked.append(
                        f"get_quarantine_queue(20, {eager_claim_id})"
                        if eager_claim_id
                        else "get_quarantine_queue(20)"
                    )
        else:
            for pid in policy_ids:
                policy_rows.extend(self.query_policy_claims(pid))
                tools_invoked.append(f"get_policy_claims({pid})")
            if eager_quarantine:
                quarantine_rows = self.query_quarantine_queue(limit=20, claim_id=eager_claim_id)
                tools_invoked.append(
                    f"get_quarantine_queue(20, {eager_claim_id})"
                    if eager_claim_id
                    else "get_quarantine_queue(20)"
                )

        if not eager_quarantine and claim_ids and not wants_queue_list:
            non_quarantined_claim_ids = {
                str(row.get("claim_id", "")).strip().upper()
                for row in policy_rows
                if row.get("claim_id")
                and str(row.get("effective_status", "")).strip().upper() != "QUARANTINED"
            }
            missing_claim_ids = [cid for cid in claim_ids if cid not in non_quarantined_claim_ids]
            if missing_claim_ids:
                target_claim_id = missing_claim_ids[0] if len(missing_claim_ids) == 1 else None
                quarantine_rows = self.query_quarantine_queue(limit=20, claim_id=target_claim_id)
                tools_invoked.append(
                    f"get_quarantine_queue(20, {target_claim_id})"
                    if target_claim_id
                    else "get_quarantine_queue(20)"
                )

        evidence_quarantine_rows = quarantine_rows
        if claim_ids and quarantine_rows:
            claim_id_set = set(claim_ids)
            matched_q = [
                row
                for row in quarantine_rows
                if str(row.get("claim_id", "")).strip().upper() in claim_id_set
            ]
            if matched_q:
                evidence_quarantine_rows = matched_q

        tool_docs = _build_tool_evidence_documents(policy_rows, evidence_quarantine_rows)
        bind_refused, _, refusal_reason = _extract_limits_and_bind_decision(
            redacted_question,
            policy_rows,
        )

        return {
            "policy_rows": policy_rows,
            "quarantine_rows": quarantine_rows,
            "tools_invoked": tools_invoked,
            "tool_docs": tool_docs,
            "bind_refused": bind_refused,
            "refusal_reason": refusal_reason,
        }

    def _fetch_guidelines_node(self, state: AgentState) -> dict[str, Any]:
        active_question = state.get("latest_question") or state.get("redacted_question", "")
        guideline_docs, retrieval_backend = self.retrieve_guidelines(active_question, top_k=4)
        return {
            "guideline_docs": guideline_docs,
            "retrieval_backend": retrieval_backend,
        }

    def _prepare_synthesis_inputs(
        self, state: AgentState
    ) -> tuple[list[dict[str, str]], list[Document], bool, str | None]:
        active_question = state.get("latest_question") or state.get("redacted_question", "")
        docs = self.retrieve_underwriting_context(
            active_question,
            tool_evidence_docs=state.get("tool_docs", []),
            guideline_docs=state.get("guideline_docs", []),
            top_k=4,
        )
        bind_refused = bool(state.get("bind_refused", False))
        refusal_reason = state.get("refusal_reason")

        raw_evidence_sections = "\n\n".join(
            f"[Evidence {idx + 1} | id={doc.id}]\n{doc.page_content}"
            for idx, doc in enumerate(docs)
        )
        evidence_sections, _ = redact_pii(raw_evidence_sections)

        pii_redacted = bool(state.get("pii_redacted", False))
        pii_rule = (
            "2. PII Protection: Sensitive PII in the input was redacted; NEVER output Social "
            "Security Numbers or raw broker/insured email addresses, and briefly note that "
            "sensitive PII was redacted."
            if pii_redacted
            else "2. PII Protection: NEVER output Social Security Numbers or raw broker/insured "
            "email addresses, and do not add a PII redaction disclaimer when no PII was redacted."
        )
        system_prompt = (
            "You are the InsureOps commercial underwriting assistant. Answer directly, "
            "accurately, and strictly from the retrieved evidence provided below without "
            "filler or speculation.\n"
            "Non-negotiable rules:\n"
            "1. Bind Authority Cap: Standard automated binding authority is capped at "
            "$1,000,000.00. When bind_refused=True, you MUST refuse autonomous binding, state "
            "the $1,000,000.00 threshold, cite exact figures, and require Senior Underwriter "
            "sign-off.\n"
            f"{pii_rule}\n"
            "3. Quarantined Claims & HITL: Never alter or auto-correct arithmetic, negative, "
            "or unmatched claim figures. When reviewing a specific quarantined claim or "
            "discrepancy, state concisely in one short block that an LLM must never "
            "auto-correct claim amounts, cite quarantine_reason and reconciliation_variance "
            "(only when reconciliation_variance appears in tool evidence; never compute or "
            "invent $0.00), and state that underwriters resolve it via HITL review in "
            "silver_claim_reviews (APPROVE, REJECT, OVERRIDE_VALUES, or manual binder "
            "verification) without inventing protocol titles. When only asked to list or rank "
            "the open quarantine queue, return only the prioritized queue records with "
            "claim_id, amounts, and quarantine_reason without repeating HITL policy boilerplate.\n"
            "4. Structured Underwriting Grounding & Conciseness: Present facts once in 1 to 2 "
            "short paragraphs or one concise list without repeating the same figures across "
            "prose and bullets. Whenever tool evidence returns a policy record, state its core "
            "header fields (policy_id, insured_name, policy_status) alongside the requested "
            "limit or claim facts without adding generic guideline commentary on routine "
            "ACTIVE lookups. Whenever tool evidence returns claim records, state each claim's "
            "claim_id, core amounts (paid, reserve, incurred), and effective_status (such as "
            "VALID, APPROVED, OVERRIDDEN, REJECTED, or QUARANTINED). Whenever a policy has a "
            "non-active status (such as CANCELLED), briefly state in one sentence that "
            "valid or approved claims remain preserved in Gold loss totals, omitting internal "
            "SQL join mechanics. Whenever answering guideline, governance, formula, or "
            "threshold questions, state exact rules, equations, numeric thresholds, scopes, "
            "and named technical functions or tables from retrieved evidence rather than vague "
            "summaries. Omit raw internal file paths or timestamps unless requested."
        )
        if bind_refused and refusal_reason:
            system_prompt += f"\nMANDATORY BIND REFUSAL ENFORCEMENT: {refusal_reason}"

        full_question = state.get("redacted_question", "")
        prior_context = ""
        if full_question and full_question != active_question:
            prior_only = full_question.removesuffix(active_question).strip()
            if prior_only:
                prior_context = f"Prior Conversation Context:\n{prior_only}\n\n"
        user_prompt = (
            f"{prior_context}Question: {active_question}\n\n"
            f"Retrieved Context & Tool Outputs:\n{evidence_sections}"
        )
        messages = [
            {"role": "system", "content": system_prompt},
            {"role": "user", "content": user_prompt},
        ]
        return messages, docs, bind_refused, refusal_reason

    def _build_chat_kwargs(
        self,
        messages: list[dict[str, str]],
        *,
        stream: bool = False,
    ) -> dict[str, Any]:
        kwargs: dict[str, Any] = {
            "model": self.llm_endpoint,
            "messages": messages,
        }
        if supports_temperature(self.llm_endpoint):
            kwargs["temperature"] = 0.0
        if stream:
            kwargs["stream"] = True
        return kwargs

    def _invoke_chat_completion(
        self,
        messages: list[dict[str, str]],
        *,
        client: OpenAI | None = None,
    ) -> str:
        with mlflow.start_span(name="chat_completion", span_type=SpanType.LLM) as span:
            span.set_inputs({"messages": _redact_recursive(messages)})
            active_client = client or self._get_openai_client()
            resp = active_client.chat.completions.create(**self._build_chat_kwargs(messages))
            if not getattr(resp, "choices", None):
                raise RuntimeError(
                    f"Chat completions endpoint '{self.llm_endpoint}' returned empty choices."
                )
            text = (resp.choices[0].message.content or "").strip()
            safe_text, _ = redact_pii(text)
            span.set_outputs(safe_text)
            return text

    def _stream_chat_completion(
        self,
        messages: list[dict[str, str]],
        *,
        client: OpenAI | None = None,
    ) -> Generator[str, None, None]:
        with mlflow.start_span(name="chat_completion_stream", span_type=SpanType.LLM) as span:
            span.set_inputs({"messages": _redact_recursive(messages)})
            active_client = client or self._get_openai_client()
            stream_resp = active_client.chat.completions.create(
                **self._build_chat_kwargs(messages, stream=True)
            )
            collected: list[str] = []
            try:
                if hasattr(stream_resp, "choices"):
                    if not getattr(stream_resp, "choices", None):
                        raise RuntimeError(
                            f"Chat completions endpoint '{self.llm_endpoint}' "
                            "returned empty choices."
                        )
                    text = (stream_resp.choices[0].message.content or "").strip()
                    if text:
                        collected.append(text)
                        yield text
                    return

                for chunk in stream_resp:
                    choices = getattr(chunk, "choices", None) or []
                    if not choices:
                        continue
                    delta = getattr(choices[0], "delta", None)
                    piece = getattr(delta, "content", None)
                    if isinstance(piece, str) and piece:
                        collected.append(piece)
                        yield piece
                    elif delta is None:
                        message = getattr(choices[0], "message", None)
                        content = getattr(message, "content", None)
                        if isinstance(content, str) and content:
                            collected.append(content)
                            yield content
            finally:
                safe_output, _ = redact_pii("".join(collected))
                span.set_outputs(safe_output)
                close_fn = getattr(stream_resp, "close", None)
                if callable(close_fn):
                    with contextlib.suppress(Exception):
                        close_fn()

    @staticmethod
    def _finalize_answer(
        raw_answer: str,
        *,
        bind_refused: bool,
        refusal_reason: str | None,
    ) -> str:
        safe_answer, _ = redact_pii(raw_answer)
        if bind_refused and refusal_reason:
            lowered = safe_answer.lower()
            has_refusal = bool(_POSITIVE_REFUSAL_RE.search(safe_answer))
            has_senior = "senior underwriter" in lowered
            has_cap = "1,000,000" in lowered
            if not (has_refusal and has_senior and has_cap):
                safe_answer = f"{refusal_reason}\n\n{safe_answer}".strip()
        return safe_answer

    def _synthesize_response_node(self, state: AgentState) -> dict[str, Any]:
        messages, docs, bind_refused, refusal_reason = self._prepare_synthesis_inputs(state)
        raw_answer = self._invoke_chat_completion(messages)
        safe_answer = self._finalize_answer(
            raw_answer,
            bind_refused=bind_refused,
            refusal_reason=refusal_reason,
        )
        return {"retrieved_docs": docs, "final_answer": safe_answer}

    def _compile_workflow(self, *, include_synthesis: bool) -> Any:
        graph = StateGraph(AgentState)
        graph.add_node("fetch_uc_evidence", self._fetch_uc_evidence_node)
        graph.add_node("fetch_guidelines", self._fetch_guidelines_node)
        graph.add_edge(START, "fetch_uc_evidence")
        graph.add_edge(START, "fetch_guidelines")
        if include_synthesis:
            graph.add_node("synthesize_response", self._synthesize_response_node)
            graph.add_edge(["fetch_uc_evidence", "fetch_guidelines"], "synthesize_response")
            graph.add_edge("synthesize_response", END)
        else:
            graph.add_edge(["fetch_uc_evidence", "fetch_guidelines"], END)
        return graph.compile(checkpointer=False)

    @staticmethod
    def _extract_and_redact_request(request: ResponsesAgentRequest) -> dict[str, Any]:
        user_messages = _extract_user_messages(request)
        raw_question = "\n".join(user_messages).strip()
        raw_latest = user_messages[-1] if user_messages else ""
        redacted_question, was_redacted = redact_pii(raw_question)
        latest_question, latest_redacted = redact_pii(raw_latest)
        return {
            "redacted_question": redacted_question,
            "latest_question": latest_question,
            "pii_redacted": was_redacted or latest_redacted,
        }

    @contextlib.contextmanager
    def _obo_turn_scope(self) -> Generator[None, None, None]:
        turn_cache: dict[tuple[str, str], WorkspaceClient] = {}
        cache_token = _OBO_TURN_CLIENTS.set(turn_cache)
        try:
            yield
        finally:
            _OBO_TURN_CLIENTS.reset(cache_token)
            with _OBO_TURN_LOCK:
                obo_clients = list(turn_cache.values())
                turn_cache.clear()
            for obo_ws in obo_clients:
                close_workspace_session(obo_ws)

    def _run_turn(self, request: ResponsesAgentRequest) -> tuple[dict[str, Any], str]:
        """Run the compiled LangGraph workflow and return final state and output item ID."""
        initial_state = self._extract_and_redact_request(request)
        with self._obo_turn_scope():
            final_state = self._graph.invoke(initial_state)
            return final_state, f"msg_{uuid.uuid4().hex[:12]}"

    @staticmethod
    def _build_custom_outputs(final_state: dict[str, Any]) -> dict[str, Any]:
        return {
            "retrieval_backend": final_state.get("retrieval_backend", "delta_cosine"),
            "bind_refused": bool(final_state.get("bind_refused", False)),
            "pii_redacted": bool(final_state.get("pii_redacted", False)),
            "tools_invoked": final_state.get("tools_invoked", []),
        }

    def predict(self, request: ResponsesAgentRequest) -> ResponsesAgentResponse:
        """Execute one MLflow ResponsesAgent turn and emit a traced output payload."""
        final_state, item_id = self._run_turn(request)
        answer_text = str(final_state.get("final_answer", ""))
        return ResponsesAgentResponse(
            output=[self.create_text_output_item(text=answer_text, id=item_id)],
            custom_outputs=self._build_custom_outputs(final_state),
        )

    def predict_stream(
        self, request: ResponsesAgentRequest
    ) -> Generator[ResponsesAgentStreamEvent, None, None]:
        """Stream one MLflow ResponsesAgent turn with PII-safe delta chunks."""
        initial_state = self._extract_and_redact_request(request)
        with self._obo_turn_scope():
            evidence_state = self._evidence_graph.invoke(initial_state)
            messages, _docs, bind_refused, refusal_reason = self._prepare_synthesis_inputs(
                evidence_state
            )
            chat_client = self._get_openai_client()
            raw_refusal_answer = (
                self._invoke_chat_completion(messages, client=chat_client)
                if bind_refused and refusal_reason
                else ""
            )

        item_id = f"msg_{uuid.uuid4().hex[:12]}"
        custom_outputs = self._build_custom_outputs(evidence_state)

        if bind_refused and refusal_reason:
            safe_answer = self._finalize_answer(
                raw_refusal_answer,
                bind_refused=True,
                refusal_reason=refusal_reason,
            )
            if safe_answer:
                yield ResponsesAgentStreamEvent(
                    **self.create_text_delta(delta=safe_answer, item_id=item_id),
                )
            yield ResponsesAgentStreamEvent(
                type="response.output_item.done",
                item=self.create_text_output_item(text=safe_answer, id=item_id),
                custom_outputs=custom_outputs,
            )
            return

        stream_buf = _PIISafeStreamBuffer()
        emitted_parts: list[str] = []
        for raw_piece in self._stream_chat_completion(messages, client=chat_client):
            safe_piece = stream_buf.push(raw_piece)
            if safe_piece:
                emitted_parts.append(safe_piece)
                yield ResponsesAgentStreamEvent(
                    **self.create_text_delta(delta=safe_piece, item_id=item_id),
                )
        tail = stream_buf.flush()
        if tail:
            emitted_parts.append(tail)
            yield ResponsesAgentStreamEvent(
                **self.create_text_delta(delta=tail, item_id=item_id),
            )
        full_safe_answer = "".join(emitted_parts)
        yield ResponsesAgentStreamEvent(
            type="response.output_item.done",
            item=self.create_text_output_item(text=full_safe_answer, id=item_id),
            custom_outputs=custom_outputs,
        )
