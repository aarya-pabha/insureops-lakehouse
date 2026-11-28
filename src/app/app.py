"""FastAPI HITL Quarantine Workbench and OBO ResponsesAgent server for Databricks Apps."""

from __future__ import annotations

import contextlib
import hashlib
import json
import os
import re
import threading
import time
import uuid
from collections import OrderedDict
from collections.abc import AsyncGenerator, Callable, Generator, Mapping
from contextlib import asynccontextmanager
from dataclasses import dataclass
from decimal import Decimal
from pathlib import Path
from typing import Annotated, Any, Literal

import anyio
import mlflow
import uvicorn
from databricks.sdk import WorkspaceClient
from databricks.sdk.errors import PermissionDenied, Unauthenticated
from databricks.sdk.service.sql import StatementParameterListItem
from fastapi import FastAPI, HTTPException, Query, Request
from fastapi.responses import FileResponse, JSONResponse, StreamingResponse
from fastapi.staticfiles import StaticFiles
from mlflow.types.responses import ResponsesAgentRequest
from pydantic import BaseModel, ConfigDict, Field, field_validator
from starlette.datastructures import MutableHeaders

from src.agents.llm_benchmark import DEFAULT_OPEN_MODEL, close_workspace_session, redact_pii
from src.agents.underwriting_agent import (
    DEFAULT_CATALOG,
    DEFAULT_EMBEDDING_ENDPOINT,
    DEFAULT_SCHEMA,
    DEFAULT_WAREHOUSE_ID,
    OBO_USER_TOKEN,
    UnderwritingAgent,
    _enrich_quarantine_math_note,
    _extract_user_messages,
    resolve_workspace_client,
)
from src.common.databricks_sql import execute_sql_statement, validate_sql_identifier
from src.common.financials import parse_decimal, reconcile_amounts

_STATIC_DIR = Path(__file__).resolve().parent / "static"
_CLAIM_ID_INPUT_RE = re.compile(r"^[A-Za-z0-9_-]{1,64}$")
_SECRET_TOKEN_RE = re.compile(
    r"(?i)(?:\bBearer\s+[A-Za-z0-9._~+/=-]{8,}"
    r"|\bdapi[0-9a-f]{16,}(?:-\d+)?"
    r"|\beyJ[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]{8,})"
)
_CONCURRENCY_ERROR_MARKERS = (
    "concurrentappendexception",
    "concurrentmodificationexception",
    "concurrenttransactionexception",
    "delta_concurrent_append",
    "delta_concurrent_modification",
    "delta_concurrent_transaction",
)
_LOG_ALLOWLIST = frozenset(
    {
        "ts",
        "event",
        "request_id",
        "method",
        "path",
        "status_code",
        "latency_ms",
        "claim_id",
        "policy_id",
        "decision",
        "review_id",
        "effective_status",
        "count",
        "stream",
        "retrieval_backend",
        "bind_refused",
        "pii_redacted",
        "error_code",
        "error",
    }
)
_SECURITY_HEADERS: tuple[tuple[str, str], ...] = (
    (
        "Content-Security-Policy",
        "default-src 'self'; script-src 'self'; style-src 'self'; font-src 'self'; "
        "img-src 'self' data:; connect-src 'self'; object-src 'none'; "
        "base-uri 'none'; frame-ancestors 'none'; form-action 'self'; "
        "require-trusted-types-for 'script'",
    ),
    ("X-Content-Type-Options", "nosniff"),
    ("X-Frame-Options", "DENY"),
    ("Referrer-Policy", "strict-origin-when-cross-origin"),
    ("Cross-Origin-Opener-Policy", "same-origin-allow-popups"),
    ("Cross-Origin-Resource-Policy", "same-origin"),
    ("Permissions-Policy", "camera=(), geolocation=(), microphone=()"),
)
_EFFECTIVE_STATUS_BY_DECISION = {
    "APPROVE": "APPROVED",
    "REJECT": "REJECTED",
    "OVERRIDE_VALUES": "OVERRIDDEN",
}


@dataclass(frozen=True)
class AppSettings:
    """Resolved Unity Catalog, serving, and OBO settings for the Databricks App."""

    catalog: str
    schema: str
    warehouse_id: str
    llm_endpoint: str
    embedding_endpoint: str
    require_obo: bool
    prefer_vector_search: bool
    profile: str | None = None


def _parse_bool_env(env: Mapping[str, str], key: str, default: bool) -> bool:
    raw = (env.get(key) or "").strip().lower()
    if not raw:
        return default
    if raw in {"1", "true", "yes", "on"}:
        return True
    if raw in {"0", "false", "no", "off"}:
        return False
    return default


def _split_three_part_name(raw_table: str) -> tuple[str, str] | None:
    stripped = raw_table.strip()
    if not stripped:
        return None
    parts = [part.strip().strip("`").strip() for part in stripped.split(".")]
    if len(parts) == 3 and parts[0] and parts[1] and parts[2]:
        return parts[0], parts[1]
    return None


def load_settings(environ: Mapping[str, str] | None = None) -> AppSettings:
    """Resolve app settings cleanly without hardcoding target catalog names."""
    env = os.environ if environ is None else environ

    derived = _split_three_part_name(
        env.get("INSUREOPS_GUIDELINE_TABLE") or env.get("INSUREOPS_REVIEWS_TABLE") or ""
    )
    default_cat = derived[0] if derived else DEFAULT_CATALOG
    default_schema = derived[1] if derived else DEFAULT_SCHEMA

    catalog = validate_sql_identifier(
        (env.get("INSUREOPS_CATALOG") or "").strip() or default_cat,
        "catalog",
    )
    schema = validate_sql_identifier(
        (env.get("INSUREOPS_SCHEMA") or "").strip() or default_schema,
        "schema",
    )
    warehouse_id = (
        (env.get("DATABRICKS_WAREHOUSE_ID") or "").strip()
        or (env.get("INSUREOPS_WAREHOUSE_ID") or "").strip()
        or DEFAULT_WAREHOUSE_ID
    )
    llm_endpoint = (env.get("INSUREOPS_LLM_ENDPOINT") or "").strip() or DEFAULT_OPEN_MODEL
    embedding_endpoint = (
        env.get("INSUREOPS_EMBEDDING_ENDPOINT") or ""
    ).strip() or DEFAULT_EMBEDDING_ENDPOINT
    app_runtime_active = bool((env.get("DATABRICKS_APP_NAME") or "").strip())
    require_obo = _parse_bool_env(env, "INSUREOPS_REQUIRE_OBO", app_runtime_active)
    prefer_vector_search = _parse_bool_env(env, "INSUREOPS_PREFER_VECTOR_SEARCH", False)
    profile = (env.get("DATABRICKS_PROFILE") or "").strip() or None

    return AppSettings(
        catalog=catalog,
        schema=schema,
        warehouse_id=warehouse_id,
        llm_endpoint=llm_endpoint,
        embedding_endpoint=embedding_endpoint,
        require_obo=require_obo,
        prefer_vector_search=prefer_vector_search,
        profile=profile,
    )


def _sanitize_error_message(
    raw: Any,
    *,
    secret_token: str | None = None,
) -> str:
    safe = str(raw)
    tok = (secret_token or OBO_USER_TOKEN.get() or "").strip()
    if tok:
        safe = safe.replace(tok, "[REDACTED_TOKEN]")
    safe = _SECRET_TOKEN_RE.sub("[REDACTED_TOKEN]", safe)
    safe, _ = redact_pii(safe)
    return safe[:240]


def _log_event(
    event: str,
    *,
    _secret_token: str | None = None,
    **fields: Any,
) -> None:
    """Emit structured allowlisted stdout JSON logs with zero secrets or PII."""
    payload: dict[str, Any] = {"ts": round(time.time(), 3), "event": event}
    for key, val in fields.items():
        if key not in _LOG_ALLOWLIST or val is None:
            continue
        if key == "error":
            payload[key] = _sanitize_error_message(val, secret_token=_secret_token)
        else:
            payload[key] = val
    print(json.dumps(payload, sort_keys=True, default=str), flush=True)


class HitlDecisionRequest(BaseModel):
    """Validated payload submitted by the HITL review modal."""

    model_config = ConfigDict(extra="forbid")

    claim_id: str
    decision: Literal["APPROVE", "REJECT", "OVERRIDE_VALUES"]
    override_paid: Decimal | str | int | float | None = None
    override_reserve: Decimal | str | int | float | None = None
    override_incurred: Decimal | str | int | float | None = None
    rationale: str

    @field_validator("claim_id")
    @classmethod
    def _validate_claim_id(cls, value: str) -> str:
        normalized = value.strip().upper()
        if not _CLAIM_ID_INPUT_RE.fullmatch(normalized):
            raise ValueError("claim_id must match ^[A-Za-z0-9_-]{1,64}$.")
        return normalized

    @field_validator("rationale")
    @classmethod
    def _validate_rationale(cls, value: str) -> str:
        trimmed = value.strip()
        if len(trimmed) < 3 or len(trimmed) > 2000:
            raise ValueError("rationale must be between 3 and 2000 characters.")
        return trimmed


class InvocationRequest(BaseModel):
    """MLflow ResponsesAgent /api/invocations request payload."""

    model_config = ConfigDict(extra="forbid")

    input: list[dict[str, Any]] = Field(min_length=1, max_length=20)
    stream: bool = False


def _append_vary_header(headers: MutableHeaders, token: str) -> None:
    """Append a header name to Vary without clobbering existing directives."""
    existing: list[str] = []
    for raw in headers.getlist("Vary"):
        existing.extend(part.strip() for part in raw.split(",") if part.strip())
    if not any(part.lower() == token.lower() for part in existing):
        existing.append(token)
    headers["Vary"] = ", ".join(existing)


class _SecurityHeadersMiddleware:
    """Pure ASGI middleware enforcing Fetch Metadata checks and static headers."""

    _MUTATING_METHODS = frozenset({"POST", "PUT", "PATCH", "DELETE"})

    def __init__(self, asgi_app: Any) -> None:
        self.app = asgi_app

    async def __call__(self, scope: dict[str, Any], receive: Any, send: Any) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return

        method = str(scope.get("method") or "").upper()
        if method in self._MUTATING_METHODS:
            sec_fetch_site = ""
            for key, val in scope.get("headers") or ():
                if key.lower() == b"sec-fetch-site":
                    sec_fetch_site = val.decode("latin-1").strip().lower()
                    break
            if sec_fetch_site and sec_fetch_site not in {"same-origin", "none"}:
                resp = JSONResponse(
                    status_code=403,
                    content={"detail": f"Cross-site {method} blocked by Fetch Metadata policy."},
                )
                for h_name, h_val in _SECURITY_HEADERS:
                    resp.headers.setdefault(h_name, h_val)
                _append_vary_header(resp.headers, "Sec-Fetch-Site")
                await resp(scope, receive, send)
                return

        async def send_with_headers(message: dict[str, Any]) -> None:
            if message["type"] == "http.response.start":
                headers = MutableHeaders(scope=message)
                for h_name, h_val in _SECURITY_HEADERS:
                    if h_name.lower() not in headers:
                        headers[h_name] = h_val
                _append_vary_header(headers, "Sec-Fetch-Site")
            await send(message)

        await self.app(scope, receive, send_with_headers)


@contextlib.contextmanager
def obo_token_scope(token: str | None) -> Generator[None, None, None]:
    """Bind the caller OBO access token strictly inside the active execution ContextVar."""
    ctx_token = OBO_USER_TOKEN.set(token)
    try:
        yield
    finally:
        OBO_USER_TOKEN.reset(ctx_token)


class _OboWorkspaceCache:
    """Thread-safe, bounded short-TTL cache of OBO WorkspaceClients keyed by token hash."""

    def __init__(self, *, ttl_seconds: float = 60.0, max_entries: int = 64) -> None:
        self._ttl_seconds = ttl_seconds
        self._max_entries = max_entries
        self._lock = threading.Lock()
        self._entries: OrderedDict[str, tuple[float, WorkspaceClient]] = OrderedDict()

    @staticmethod
    def _cache_key(token: str) -> str:
        return hashlib.sha256(token.encode("utf-8")).hexdigest()

    def get_or_create(
        self,
        token: str,
        factory: Callable[[], WorkspaceClient],
    ) -> WorkspaceClient:
        key = self._cache_key(token)
        now = time.monotonic()
        stale: list[WorkspaceClient] = []

        with self._lock:
            expired_keys = [
                k
                for k, (created_at, _) in self._entries.items()
                if now - created_at >= self._ttl_seconds
            ]
            for k in expired_keys:
                _, ws = self._entries.pop(k)
                stale.append(ws)
            existing = self._entries.get(key)
            if existing is not None:
                self._entries.move_to_end(key)
                cached_ws = existing[1]
            else:
                cached_ws = None

        for ws in stale:
            close_workspace_session(ws)

        if cached_ws is not None:
            return cached_ws

        created_ws = factory()
        evicted: list[WorkspaceClient] = []
        chosen_ws = created_ws
        with self._lock:
            existing_after = self._entries.get(key)
            if (
                existing_after is not None
                and (time.monotonic() - existing_after[0]) < self._ttl_seconds
            ):
                self._entries.move_to_end(key)
                chosen_ws = existing_after[1]
                evicted.append(created_ws)
            else:
                self._entries[key] = (time.monotonic(), created_ws)
                while len(self._entries) > self._max_entries:
                    _, old_ws = self._entries.popitem(last=False)
                    evicted.append(old_ws)

        for ws in evicted:
            if ws is not chosen_ws:
                close_workspace_session(ws)
        return chosen_ws

    def close_all(self) -> None:
        with self._lock:
            clients = [ws for _, ws in self._entries.values()]
            self._entries.clear()
        for ws in clients:
            close_workspace_session(ws)


@contextlib.contextmanager
def _obo_sql_workspace(
    token: str | None,
    settings: AppSettings,
    fallback_ws: WorkspaceClient | None = None,
    cache: _OboWorkspaceCache | None = None,
) -> Generator[WorkspaceClient, None, None]:
    """Yield an OBO-scoped WorkspaceClient, reusing short-TTL cached OBO sessions."""
    with obo_token_scope(token):
        if token and cache is not None:
            ws = cache.get_or_create(
                token,
                lambda: resolve_workspace_client(fallback_ws, profile=settings.profile),
            )
            yield ws
            return

        ws = resolve_workspace_client(fallback_ws, profile=settings.profile)
        try:
            yield ws
        finally:
            if ws is not fallback_ws:
                close_workspace_session(ws)


def _extract_obo_token(request: Request, settings: AppSettings) -> str | None:
    token = (request.headers.get("x-forwarded-access-token") or "").strip()
    if not token and settings.require_obo:
        raise HTTPException(
            status_code=401,
            detail="Missing x-forwarded-access-token OBO header.",
        )
    return token or None


def _is_concurrency_conflict(exc: Exception) -> bool:
    haystack = f"{type(exc).__name__} {exc}".lower()
    return any(marker in haystack for marker in _CONCURRENCY_ERROR_MARKERS)


def _map_upstream_error(
    exc: Exception,
    request_id: str,
    *,
    secret_token: str | None = None,
    **ctx: Any,
) -> HTTPException:
    if isinstance(exc, HTTPException):
        return exc
    if isinstance(exc, TimeoutError):
        _log_event(
            "upstream_timeout",
            _secret_token=secret_token,
            request_id=request_id,
            status_code=504,
            error=str(exc),
            **ctx,
        )
        return HTTPException(status_code=504, detail="Databricks SQL or model request timed out.")
    msg_lower = str(exc).lower()
    if (
        isinstance(exc, (PermissionDenied, Unauthenticated))
        or "permission_denied" in msg_lower
        or "permission denied" in msg_lower
        or "unauthenticated" in msg_lower
        or "not authorized" in msg_lower
        or "insufficient privileges" in msg_lower
    ):
        _log_event(
            "upstream_permission_denied",
            _secret_token=secret_token,
            request_id=request_id,
            status_code=403,
            error_code=type(exc).__name__,
            error=str(exc),
            **ctx,
        )
        return HTTPException(
            status_code=403,
            detail="Caller lacks Unity Catalog or endpoint permission for this operation.",
        )
    _log_event(
        "upstream_error",
        _secret_token=secret_token,
        request_id=request_id,
        status_code=502,
        error_code=type(exc).__name__,
        error=str(exc),
        **ctx,
    )
    return HTTPException(status_code=502, detail="Upstream Databricks service error.")


def _resolve_reviewer_principal(
    request: Request,
    ws: WorkspaceClient,
    settings: AppSettings,
) -> str:
    for header_name in (
        "x-forwarded-email",
        "x-forwarded-preferred-username",
        "x-forwarded-user",
    ):
        header_val = (request.headers.get(header_name) or "").strip()
        if header_val:
            return header_val[:255]

    me_user: Any = None
    try:
        current_user = getattr(ws, "current_user", None)
        if current_user is not None:
            me_user = current_user.me()
    except (PermissionDenied, Unauthenticated):
        raise
    except Exception:
        me_user = None

    user_name = (getattr(me_user, "user_name", None) or "").strip() if me_user is not None else ""
    if user_name:
        return user_name[:255]
    if settings.require_obo:
        raise HTTPException(
            status_code=401,
            detail="Unable to resolve authenticated reviewer identity.",
        )
    return "local_dev_reviewer"


def _parse_merge_inserted_rows(cols: list[str], rows: list[list[Any]]) -> int:
    if not rows:
        raise RuntimeError("MERGE returned no metrics row.")
    first_row = rows[0]
    lower_cols = [c.lower() for c in cols]
    if "num_inserted_rows" in lower_cols:
        raw_inserted = first_row[lower_cols.index("num_inserted_rows")]
    elif len(first_row) >= 4:
        raw_inserted = first_row[3]
    elif len(first_row) == 1:
        raw_inserted = first_row[0]
    else:
        raise RuntimeError(f"Unexpected MERGE metrics columns: {cols!r}")
    if raw_inserted is None:
        raise RuntimeError("MERGE returned NULL num_inserted_rows.")
    return int(raw_inserted)


def _normalize_optional_claim_id(claim_id: str | None) -> str | None:
    if claim_id is None or not claim_id.strip():
        return None
    candidate = claim_id.strip().upper()
    if not _CLAIM_ID_INPUT_RE.fullmatch(candidate):
        raise HTTPException(
            status_code=422,
            detail="claim_id filter must match ^[A-Za-z0-9_-]{1,64}$.",
        )
    return candidate


def _aggregate_portfolio_rows(policies: list[dict[str, Any]]) -> list[dict[str, Any]]:
    grouped: dict[tuple[str, str, str], dict[str, Any]] = {}
    for pol in policies:
        region = str(pol.get("region") or "UNKNOWN")
        status = str(pol.get("policy_status") or "ACTIVE")
        currency = str(pol.get("currency") or "USD").strip().upper() or "USD"
        key = (region, status, currency)
        bucket = grouped.setdefault(
            key,
            {
                "region": region,
                "policy_status": status,
                "currency": currency,
                "policy_count": 0,
                "_premium": Decimal("0.00"),
                "_tiv": Decimal("0.00"),
                "_incurred": Decimal("0.00"),
                "claim_count": 0,
            },
        )
        bucket["policy_count"] += 1
        bucket["_premium"] += parse_decimal(pol.get("written_premium")) or Decimal("0.00")
        bucket["_tiv"] += parse_decimal(pol.get("tiv_amount")) or Decimal("0.00")
        bucket["_incurred"] += parse_decimal(pol.get("total_incurred")) or Decimal("0.00")
        bucket["claim_count"] += int(pol.get("claim_count") or 0)

    ordered = sorted(
        grouped.values(),
        key=lambda item: (
            -item["_incurred"],
            item["region"],
            item["currency"],
            item["policy_status"],
        ),
    )
    return [
        {
            "region": item["region"],
            "policy_status": item["policy_status"],
            "currency": item["currency"],
            "policy_count": item["policy_count"],
            "total_premium": f"{item['_premium']:.2f}",
            "total_tiv": f"{item['_tiv']:.2f}",
            "total_incurred": f"{item['_incurred']:.2f}",
            "claim_count": item["claim_count"],
        }
        for item in ordered
    ]


def _build_default_agent(
    settings: AppSettings,
    workspace_client: WorkspaceClient | None,
) -> UnderwritingAgent:
    return UnderwritingAgent(
        catalog=settings.catalog,
        schema=settings.schema,
        warehouse_id=settings.warehouse_id,
        llm_endpoint=settings.llm_endpoint,
        embedding_endpoint=settings.embedding_endpoint,
        profile=settings.profile,
        prefer_vector_search=settings.prefer_vector_search,
        workspace_client=workspace_client,
    )


def _get_or_init_agent(fastapi_app: FastAPI) -> UnderwritingAgent:
    active_agent: UnderwritingAgent | None = fastapi_app.state.agent
    if active_agent is None:
        active_agent = _build_default_agent(
            fastapi_app.state.settings,
            fastapi_app.state.workspace_client,
        )
        fastapi_app.state.agent = active_agent
        fastapi_app.state._owns_agent = True
    if fastapi_app.state.workspace_client is None:
        default_ws = getattr(active_agent, "_default_workspace", None)
        if default_ws is None and not fastapi_app.state.settings.require_obo:
            get_ws = getattr(active_agent, "_get_workspace", None)
            if callable(get_ws):
                with contextlib.suppress(Exception):
                    default_ws = get_ws()
        if isinstance(default_ws, WorkspaceClient):
            fastapi_app.state.workspace_client = default_ws
    return active_agent


def create_app(
    *,
    settings: AppSettings | None = None,
    agent: UnderwritingAgent | None = None,
    workspace_client: WorkspaceClient | None = None,
) -> FastAPI:
    """Create the configured FastAPI application for InsureOps HITL + OBO Agent Desk."""
    resolved_settings = settings or load_settings()

    @asynccontextmanager
    async def lifespan(fastapi_app: FastAPI) -> AsyncGenerator[None, None]:
        tracing_cfg = getattr(mlflow, "config", None)
        if hasattr(tracing_cfg, "enable_async_logging"):
            with contextlib.suppress(Exception):
                tracing_cfg.enable_async_logging()
        _get_or_init_agent(fastapi_app)
        try:
            yield
        finally:
            fastapi_app.state._obo_ws_cache.close_all()
            if fastapi_app.state._owns_agent and fastapi_app.state.agent is not None:
                fastapi_app.state.agent.close()
                fastapi_app.state.agent = None
                fastapi_app.state._owns_agent = False
            if hasattr(mlflow, "flush_trace_async_logging"):
                with contextlib.suppress(Exception):
                    mlflow.flush_trace_async_logging()

    fastapi_app = FastAPI(
        title="InsureOps Underwriting & HITL Workbench",
        version="2.0.0",
        openapi_url=None if resolved_settings.require_obo else "/openapi.json",
        lifespan=lifespan,
    )
    fastapi_app.state.settings = resolved_settings
    fastapi_app.state.workspace_client = workspace_client
    fastapi_app.state.agent = agent
    fastapi_app.state._owns_agent = agent is None
    fastapi_app.state._obo_ws_cache = _OboWorkspaceCache()

    fastapi_app.add_middleware(_SecurityHeadersMiddleware)
    if _STATIC_DIR.exists():
        fastapi_app.mount("/static", StaticFiles(directory=str(_STATIC_DIR)), name="static")

    @fastapi_app.get("/", response_class=FileResponse)
    async def serve_workbench() -> FileResponse:
        index_path = _STATIC_DIR / "index.html"
        if not index_path.is_file():
            raise HTTPException(status_code=404, detail="Workbench UI asset missing.")
        return FileResponse(
            index_path,
            media_type="text/html; charset=utf-8",
            headers={"Cache-Control": "no-store"},
        )

    @fastapi_app.get("/health")
    async def health() -> dict[str, Any]:
        return {
            "status": "ok",
            "catalog": resolved_settings.catalog,
            "schema": resolved_settings.schema,
            "require_obo": resolved_settings.require_obo,
        }

    @fastapi_app.get("/hitl/quarantine")
    def get_quarantine(
        request: Request,
        limit: Annotated[int, Query(ge=1, le=200)] = 20,
        claim_id: Annotated[str | None, Query(max_length=64)] = None,
    ) -> dict[str, Any]:
        request_id = (request.headers.get("x-request-id") or uuid.uuid4().hex)[:64]
        started = time.monotonic()
        user_token = _extract_obo_token(request, resolved_settings)
        normalized_claim = _normalize_optional_claim_id(claim_id)

        fq_fn = f"{resolved_settings.catalog}.{resolved_settings.schema}.get_quarantine_queue"
        if normalized_claim is None:
            sql = f"SELECT * FROM {fq_fn}(:p_limit)"  # noqa: S608
            params = [StatementParameterListItem(name="p_limit", value=str(limit), type="INT")]
        else:
            sql = f"SELECT * FROM {fq_fn}(:p_limit, :p_claim_id)"  # noqa: S608
            params = [
                StatementParameterListItem(name="p_limit", value=str(limit), type="INT"),
                StatementParameterListItem(
                    name="p_claim_id", value=normalized_claim, type="STRING"
                ),
            ]

        try:
            with _obo_sql_workspace(
                user_token,
                resolved_settings,
                fallback_ws=fastapi_app.state.workspace_client,
                cache=fastapi_app.state._obo_ws_cache,
            ) as ws:
                cols, rows = execute_sql_statement(
                    ws,
                    resolved_settings.warehouse_id,
                    sql,
                    params=params,
                )
        except Exception as exc:
            raise _map_upstream_error(
                exc,
                request_id,
                secret_token=user_token,
                method="GET",
                path="/hitl/quarantine",
                claim_id=normalized_claim,
            ) from exc

        items = [_enrich_quarantine_math_note(dict(zip(cols, row, strict=False))) for row in rows]
        _log_event(
            "hitl_quarantine_loaded",
            request_id=request_id,
            method="GET",
            path="/hitl/quarantine",
            status_code=200,
            count=len(items),
            claim_id=normalized_claim,
            latency_ms=round((time.monotonic() - started) * 1000, 1),
        )
        return {"items": items, "count": len(items)}

    @fastapi_app.get("/hitl/policy/{policy_id}")
    def get_policy_context(
        request: Request,
        policy_id: str,
    ) -> dict[str, Any]:
        request_id = (request.headers.get("x-request-id") or uuid.uuid4().hex)[:64]
        started = time.monotonic()
        user_token = _extract_obo_token(request, resolved_settings)

        normalized_policy = policy_id.strip().upper()
        if not _CLAIM_ID_INPUT_RE.fullmatch(normalized_policy):
            raise HTTPException(
                status_code=422,
                detail="policy_id must match ^[A-Za-z0-9_-]{1,64}$.",
            )

        fq_fn = f"{resolved_settings.catalog}.{resolved_settings.schema}.get_policy_claims"
        sql = f"SELECT * FROM {fq_fn}(:p_policy_id)"  # noqa: S608
        params = [
            StatementParameterListItem(name="p_policy_id", value=normalized_policy, type="STRING")
        ]

        try:
            with _obo_sql_workspace(
                user_token,
                resolved_settings,
                fallback_ws=fastapi_app.state.workspace_client,
                cache=fastapi_app.state._obo_ws_cache,
            ) as ws:
                cols, rows = execute_sql_statement(
                    ws,
                    resolved_settings.warehouse_id,
                    sql,
                    params=params,
                )
        except Exception as exc:
            raise _map_upstream_error(
                exc,
                request_id,
                secret_token=user_token,
                method="GET",
                path=f"/hitl/policy/{normalized_policy}",
                policy_id=normalized_policy,
            ) from exc

        parsed_rows = [dict(zip(cols, row, strict=False)) for row in rows]
        policy_summary: dict[str, Any] | None = None
        claims: list[dict[str, Any]] = []
        if parsed_rows:
            first = parsed_rows[0]
            policy_summary = {
                "policy_id": first.get("policy_id"),
                "insured_name": first.get("insured_name"),
                "broker_name": first.get("broker_name"),
                "region": first.get("region"),
                "policy_year": first.get("policy_year"),
                "coverage_line": first.get("coverage_line"),
                "written_premium": first.get("written_premium"),
                "tiv_amount": first.get("tiv_amount"),
                "limit_amount": first.get("limit_amount"),
                "currency": first.get("currency"),
                "policy_status": first.get("policy_status"),
            }
            for row_dict in parsed_rows:
                if row_dict.get("claim_id"):
                    claims.append(
                        _enrich_quarantine_math_note(
                            {
                                "claim_id": row_dict.get("claim_id"),
                                "claim_date": row_dict.get("claim_date"),
                                "paid_amount": row_dict.get("paid_amount"),
                                "reserve_amount": row_dict.get("reserve_amount"),
                                "incurred_amount": row_dict.get("incurred_amount"),
                                "effective_paid_amount": row_dict.get("effective_paid_amount"),
                                "effective_reserve_amount": row_dict.get(
                                    "effective_reserve_amount"
                                ),
                                "effective_incurred_amount": row_dict.get(
                                    "effective_incurred_amount"
                                ),
                                "validation_status": row_dict.get("validation_status"),
                                "effective_status": row_dict.get("effective_status"),
                                "quarantine_reason": row_dict.get("quarantine_reason"),
                                "loss_description": row_dict.get("loss_description"),
                            }
                        )
                    )

        _log_event(
            "hitl_policy_loaded",
            request_id=request_id,
            method="GET",
            path=f"/hitl/policy/{normalized_policy}",
            status_code=200,
            policy_id=normalized_policy,
            count=len(claims),
            latency_ms=round((time.monotonic() - started) * 1000, 1),
        )
        return {
            "policy_id": normalized_policy,
            "policy": policy_summary,
            "claims": claims,
            "count": len(claims),
        }

    @fastapi_app.get("/hitl/history")
    def get_review_history(
        request: Request,
        limit: Annotated[int, Query(ge=1, le=200)] = 30,
        claim_id: Annotated[str | None, Query(max_length=64)] = None,
    ) -> dict[str, Any]:
        request_id = (request.headers.get("x-request-id") or uuid.uuid4().hex)[:64]
        started = time.monotonic()
        user_token = _extract_obo_token(request, resolved_settings)
        normalized_claim = _normalize_optional_claim_id(claim_id)

        fq_effective = f"{resolved_settings.catalog}.{resolved_settings.schema}.v_effective_claims"
        params = [StatementParameterListItem(name="p_limit", value=str(limit), type="INT")]
        claim_filter = ""
        if normalized_claim is not None:
            claim_filter = "AND UPPER(claim_id) = UPPER(:p_claim_id) "
            params.append(
                StatementParameterListItem(name="p_claim_id", value=normalized_claim, type="STRING")
            )
        sql = (
            "SELECT claim_id, policy_id, region, "  # noqa: S608
            "CAST(claim_date AS STRING) AS claim_date, "
            "paid_amount, reserve_amount, incurred_amount, "
            "effective_paid_amount, effective_reserve_amount, effective_incurred_amount, "
            "validation_status, effective_status, quarantine_reason, loss_description, "
            "review_id, review_decision, reviewer_principal, review_rationale, "
            "CAST(reviewed_at AS STRING) AS reviewed_at "
            f"FROM {fq_effective} "
            f"WHERE review_decision IS NOT NULL {claim_filter}"
            "ORDER BY reviewed_at DESC, claim_id ASC "
            "LIMIT :p_limit"
        )

        try:
            with _obo_sql_workspace(
                user_token,
                resolved_settings,
                fallback_ws=fastapi_app.state.workspace_client,
                cache=fastapi_app.state._obo_ws_cache,
            ) as ws:
                cols, rows = execute_sql_statement(
                    ws,
                    resolved_settings.warehouse_id,
                    sql,
                    params=params,
                )
        except Exception as exc:
            raise _map_upstream_error(
                exc,
                request_id,
                secret_token=user_token,
                method="GET",
                path="/hitl/history",
                claim_id=normalized_claim,
            ) from exc

        items = [_enrich_quarantine_math_note(dict(zip(cols, row, strict=False))) for row in rows]
        _log_event(
            "hitl_history_loaded",
            request_id=request_id,
            method="GET",
            path="/hitl/history",
            status_code=200,
            count=len(items),
            claim_id=normalized_claim,
            latency_ms=round((time.monotonic() - started) * 1000, 1),
        )
        return {"items": items, "count": len(items)}

    @fastapi_app.get("/hitl/portfolio")
    def get_portfolio_summary(
        request: Request,
        limit: Annotated[int, Query(ge=1, le=100)] = 25,
    ) -> dict[str, Any]:
        request_id = (request.headers.get("x-request-id") or uuid.uuid4().hex)[:64]
        started = time.monotonic()
        user_token = _extract_obo_token(request, resolved_settings)

        fq_gold = (
            f"{resolved_settings.catalog}.{resolved_settings.schema}.gold_underwriting_summary"
        )
        fq_effective = f"{resolved_settings.catalog}.{resolved_settings.schema}.v_effective_claims"
        live_claims_cte = (
            "WITH live_claims_agg AS ("  # noqa: S608
            "  SELECT policy_id, "
            "  MAX(region) AS claim_region, "
            "  COALESCE(YEAR(MIN(claim_date)), 0) AS claim_year, "
            "  CAST(COALESCE(SUM(effective_incurred_amount), 0) AS DECIMAL(12, 2)) "
            "    AS total_incurred, "
            "  COUNT(*) AS claim_count "
            f"  FROM {fq_effective} "
            "  WHERE effective_status IN ('VALID', 'APPROVED', 'OVERRIDDEN') "
            "    AND policy_id IS NOT NULL "
            "  GROUP BY policy_id"
            "), merged_gold AS ("
            "  SELECT "
            "    COALESCE(g.policy_id, lc.policy_id) AS policy_id, "
            "    COALESCE(g.region, lc.claim_region, 'UNKNOWN') AS region, "
            "    COALESCE(g.policy_year, lc.claim_year, 0) AS policy_year, "
            "    COALESCE(g.coverage_line, 'UNKNOWN') AS coverage_line, "
            "    COALESCE(g.currency, 'USD') AS currency, "
            "    CAST(COALESCE(g.written_premium, 0) AS DECIMAL(12, 2)) AS written_premium, "
            "    CAST(COALESCE(g.tiv_amount, 0) AS DECIMAL(12, 2)) AS tiv_amount, "
            "    CAST(COALESCE(g.sov_total_insured, 0) AS DECIMAL(12, 2)) AS sov_total_insured, "
            "    CAST(COALESCE(lc.total_incurred, 0) AS DECIMAL(12, 2)) AS total_incurred, "
            "    CAST(COALESCE(lc.claim_count, 0) AS BIGINT) AS claim_count, "
            "    COALESCE(g.policy_status, 'ORPHAN_CLAIM') AS policy_status "
            f"  FROM {fq_gold} AS g "
            "  FULL OUTER JOIN live_claims_agg AS lc ON g.policy_id = lc.policy_id "
            "  WHERE COALESCE(g.policy_status, 'ORPHAN_CLAIM') <> 'ORPHAN_CLAIM' "
            "    OR lc.policy_id IS NOT NULL"
            ") "
        )
        policies_sql = (
            f"{live_claims_cte}"  # noqa: S608
            "SELECT g.policy_id, g.region, g.policy_year, g.coverage_line, g.currency, "
            "g.written_premium, g.tiv_amount, g.sov_total_insured, "
            "g.total_incurred, g.claim_count, g.policy_status "
            "FROM merged_gold AS g "
            "ORDER BY total_incurred DESC, g.policy_id ASC "
            "LIMIT :p_limit"
        )
        agg_sql = (
            f"{live_claims_cte}"  # noqa: S608
            "SELECT g.region, g.policy_status, g.currency, COUNT(*) AS policy_count, "
            "CAST(COALESCE(SUM(g.written_premium), 0) AS DECIMAL(12, 2)) AS total_premium, "
            "CAST(COALESCE(SUM(g.tiv_amount), 0) AS DECIMAL(12, 2)) AS total_tiv, "
            "CAST(COALESCE(SUM(g.total_incurred), 0) AS DECIMAL(12, 2)) AS total_incurred, "
            "CAST(COALESCE(SUM(g.claim_count), 0) AS BIGINT) AS claim_count "
            "FROM merged_gold AS g "
            "GROUP BY g.region, g.policy_status, g.currency "
            "ORDER BY total_incurred DESC, g.region ASC, g.currency ASC"
        )

        try:
            with _obo_sql_workspace(
                user_token,
                resolved_settings,
                fallback_ws=fastapi_app.state.workspace_client,
                cache=fastapi_app.state._obo_ws_cache,
            ) as ws:
                pol_cols, pol_rows = execute_sql_statement(
                    ws,
                    resolved_settings.warehouse_id,
                    policies_sql,
                    params=[
                        StatementParameterListItem(name="p_limit", value=str(limit), type="INT")
                    ],
                )
                policies = [dict(zip(pol_cols, row, strict=False)) for row in pol_rows]
                if len(policies) >= limit:
                    agg_cols, agg_rows = execute_sql_statement(
                        ws,
                        resolved_settings.warehouse_id,
                        agg_sql,
                    )
                    aggregates = [dict(zip(agg_cols, row, strict=False)) for row in agg_rows]
                else:
                    aggregates = _aggregate_portfolio_rows(policies)
        except Exception as exc:
            raise _map_upstream_error(
                exc,
                request_id,
                secret_token=user_token,
                method="GET",
                path="/hitl/portfolio",
            ) from exc

        total_policies = 0
        total_claims = 0
        by_currency: dict[str, dict[str, Any]] = {}
        for row_dict in aggregates:
            currency = str(row_dict.get("currency") or "USD").strip().upper() or "USD"
            bucket = by_currency.setdefault(
                currency,
                {
                    "policy_count": 0,
                    "claim_count": 0,
                    "total_premium": Decimal("0.00"),
                    "total_tiv": Decimal("0.00"),
                    "total_incurred": Decimal("0.00"),
                },
            )
            pol_cnt = int(row_dict.get("policy_count") or 0)
            clm_cnt = int(row_dict.get("claim_count") or 0)
            prem = parse_decimal(row_dict.get("total_premium")) or Decimal("0.00")
            tiv = parse_decimal(row_dict.get("total_tiv")) or Decimal("0.00")
            inc = parse_decimal(row_dict.get("total_incurred")) or Decimal("0.00")

            total_policies += pol_cnt
            total_claims += clm_cnt
            bucket["policy_count"] += pol_cnt
            bucket["claim_count"] += clm_cnt
            bucket["total_premium"] += prem
            bucket["total_tiv"] += tiv
            bucket["total_incurred"] += inc

        totals_by_currency: list[dict[str, Any]] = []
        for cur in sorted(by_currency):
            bucket = by_currency[cur]
            cur_prem = bucket["total_premium"]
            cur_inc = bucket["total_incurred"]
            cur_lr = (
                ((cur_inc / cur_prem) * Decimal("100")).quantize(Decimal("0.1"))
                if cur_prem > Decimal("0.00")
                else Decimal("0.0")
            )
            totals_by_currency.append(
                {
                    "currency": cur,
                    "policy_count": bucket["policy_count"],
                    "claim_count": bucket["claim_count"],
                    "total_premium": f"{cur_prem:.2f}",
                    "total_tiv": f"{bucket['total_tiv']:.2f}",
                    "total_incurred": f"{cur_inc:.2f}",
                    "loss_ratio_pct": f"{cur_lr:.1f}",
                }
            )

        if len(totals_by_currency) == 1:
            only_cur = totals_by_currency[0]
            totals: dict[str, Any] = {
                "currency": only_cur["currency"],
                "is_mixed_currency": False,
                "policy_count": total_policies,
                "claim_count": total_claims,
                "total_premium": only_cur["total_premium"],
                "total_tiv": only_cur["total_tiv"],
                "total_incurred": only_cur["total_incurred"],
                "loss_ratio_pct": only_cur["loss_ratio_pct"],
            }
        elif len(totals_by_currency) > 1:
            totals = {
                "currency": "MIXED",
                "is_mixed_currency": True,
                "policy_count": total_policies,
                "claim_count": total_claims,
                "total_premium": None,
                "total_tiv": None,
                "total_incurred": None,
                "loss_ratio_pct": None,
            }
        else:
            totals = {
                "currency": "USD",
                "is_mixed_currency": False,
                "policy_count": 0,
                "claim_count": 0,
                "total_premium": "0.00",
                "total_tiv": "0.00",
                "total_incurred": "0.00",
                "loss_ratio_pct": "0.0",
            }
        _log_event(
            "hitl_portfolio_loaded",
            request_id=request_id,
            method="GET",
            path="/hitl/portfolio",
            status_code=200,
            count=len(policies),
            latency_ms=round((time.monotonic() - started) * 1000, 1),
        )
        return {
            "totals": totals,
            "totals_by_currency": totals_by_currency,
            "aggregates": aggregates,
            "policies": policies,
        }

    @fastapi_app.post("/hitl/decision")
    def submit_hitl_decision(
        request: Request,
        payload: HitlDecisionRequest,
    ) -> dict[str, Any]:
        request_id = (request.headers.get("x-request-id") or uuid.uuid4().hex)[:64]
        started = time.monotonic()
        user_token = _extract_obo_token(request, resolved_settings)

        paid: Decimal | None = None
        reserve: Decimal | None = None
        incurred: Decimal | None = None
        if payload.decision == "OVERRIDE_VALUES":
            paid = parse_decimal(payload.override_paid)
            reserve = parse_decimal(payload.override_reserve)
            incurred = parse_decimal(payload.override_incurred)
            if (
                paid is None
                or reserve is None
                or incurred is None
                or paid < Decimal("0.00")
                or reserve < Decimal("0.00")
                or incurred < Decimal("0.00")
            ):
                raise HTTPException(
                    status_code=422,
                    detail=(
                        "OVERRIDE_VALUES requires finite, non-negative DECIMAL(12, 2) "
                        "amounts for override_paid, override_reserve, and override_incurred."
                    ),
                )
            ok, diff = reconcile_amounts(paid, reserve, incurred, tolerance=Decimal("0.01"))
            if not ok:
                raise HTTPException(
                    status_code=422,
                    detail=(
                        "Override amounts fail reconciliation: |paid + reserve - incurred| "
                        f"variance is ${diff:.2f} (tolerance $0.01)."
                    ),
                )

        fq_effective = f"{resolved_settings.catalog}.{resolved_settings.schema}.v_effective_claims"
        fq_reviews = f"{resolved_settings.catalog}.{resolved_settings.schema}.silver_claim_reviews"
        lookup_sql = (
            "SELECT claim_id, validation_status, effective_status, "  # noqa: S608
            "CAST(source_extracted_at AS STRING) AS source_extracted_at "
            f"FROM {fq_effective} "
            "WHERE UPPER(claim_id) = UPPER(:p_claim_id) "
            "LIMIT 1"
        )
        merge_sql = (
            f"MERGE INTO {fq_reviews} AS target\n"  # noqa: S608
            "USING (\n"
            "  SELECT\n"
            "    :p_review_id AS review_id,\n"
            "    :p_claim_id AS claim_id,\n"
            "    :p_decision AS decision,\n"
            "    CASE WHEN :p_override_paid = '' THEN NULL "
            "ELSE CAST(:p_override_paid AS DECIMAL(12, 2)) END AS override_paid,\n"
            "    CASE WHEN :p_override_reserve = '' THEN NULL "
            "ELSE CAST(:p_override_reserve AS DECIMAL(12, 2)) END AS override_reserve,\n"
            "    CASE WHEN :p_override_incurred = '' THEN NULL "
            "ELSE CAST(:p_override_incurred AS DECIMAL(12, 2)) END AS override_incurred,\n"
            "    :p_reviewer_principal AS reviewer_principal,\n"
            "    :p_rationale AS rationale,\n"
            "    CASE WHEN :p_source_extracted_at = '' THEN NULL "
            "ELSE CAST(:p_source_extracted_at AS TIMESTAMP) END AS source_extracted_at\n"
            ") AS src\n"
            "ON target.claim_id = src.claim_id\n"
            "   AND (src.source_extracted_at IS NULL "
            "OR target.reviewed_at >= src.source_extracted_at)\n"
            "WHEN NOT MATCHED THEN\n"
            "  INSERT (\n"
            "    review_id, claim_id, decision, override_paid, override_reserve,\n"
            "    override_incurred, reviewer_principal, rationale, reviewed_at\n"
            "  )\n"
            "  VALUES (\n"
            "    src.review_id, src.claim_id, src.decision, src.override_paid,\n"
            "    src.override_reserve, src.override_incurred, src.reviewer_principal,\n"
            "    src.rationale,\n"
            "    GREATEST(CURRENT_TIMESTAMP(), "
            "COALESCE(src.source_extracted_at, CURRENT_TIMESTAMP()))\n"
            "  )"
        )

        review_id = f"rev_{uuid.uuid4().hex}"
        canonical_claim_id = payload.claim_id
        effective_status_after = _EFFECTIVE_STATUS_BY_DECISION[payload.decision]

        try:
            with _obo_sql_workspace(
                user_token,
                resolved_settings,
                fallback_ws=fastapi_app.state.workspace_client,
                cache=fastapi_app.state._obo_ws_cache,
            ) as ws:
                cols, rows = execute_sql_statement(
                    ws,
                    resolved_settings.warehouse_id,
                    lookup_sql,
                    params=[
                        StatementParameterListItem(
                            name="p_claim_id", value=payload.claim_id, type="STRING"
                        )
                    ],
                )
                if not rows:
                    raise HTTPException(
                        status_code=404,
                        detail=f"Claim '{payload.claim_id}' not found.",
                    )
                claim_row = dict(zip(cols, rows[0], strict=False))
                canonical_claim_id = str(claim_row.get("claim_id") or payload.claim_id).strip()
                validation_status = str(claim_row.get("validation_status") or "").strip().upper()
                effective_status = str(claim_row.get("effective_status") or "").strip().upper()
                source_extracted_at = str(claim_row.get("source_extracted_at") or "").strip()

                if effective_status != "QUARANTINED":
                    if validation_status == "VALID" and effective_status == "VALID":
                        raise HTTPException(
                            status_code=409,
                            detail=(
                                f"Claim '{canonical_claim_id}' is already VALID and does not "
                                "require HITL review."
                            ),
                        )
                    raise HTTPException(
                        status_code=409,
                        detail=(
                            f"Claim '{canonical_claim_id}' has already been reviewed "
                            f"(effective_status={effective_status})."
                        ),
                    )

                reviewer_principal = _resolve_reviewer_principal(request, ws, resolved_settings)

                merge_params = [
                    StatementParameterListItem(name="p_review_id", value=review_id, type="STRING"),
                    StatementParameterListItem(
                        name="p_claim_id", value=canonical_claim_id, type="STRING"
                    ),
                    StatementParameterListItem(
                        name="p_decision", value=payload.decision, type="STRING"
                    ),
                    StatementParameterListItem(
                        name="p_override_paid",
                        value=f"{paid:.2f}" if paid is not None else "",
                        type="STRING",
                    ),
                    StatementParameterListItem(
                        name="p_override_reserve",
                        value=f"{reserve:.2f}" if reserve is not None else "",
                        type="STRING",
                    ),
                    StatementParameterListItem(
                        name="p_override_incurred",
                        value=f"{incurred:.2f}" if incurred is not None else "",
                        type="STRING",
                    ),
                    StatementParameterListItem(
                        name="p_reviewer_principal", value=reviewer_principal, type="STRING"
                    ),
                    StatementParameterListItem(
                        name="p_rationale", value=payload.rationale, type="STRING"
                    ),
                    StatementParameterListItem(
                        name="p_source_extracted_at",
                        value=source_extracted_at,
                        type="STRING",
                    ),
                ]
                try:
                    merge_cols, merge_rows = execute_sql_statement(
                        ws,
                        resolved_settings.warehouse_id,
                        merge_sql,
                        params=merge_params,
                    )
                except Exception as merge_exc:
                    if _is_concurrency_conflict(merge_exc):
                        _log_event(
                            "hitl_decision_conflict",
                            request_id=request_id,
                            method="POST",
                            path="/hitl/decision",
                            status_code=409,
                            claim_id=canonical_claim_id,
                            decision=payload.decision,
                            error_code=type(merge_exc).__name__,
                        )
                        raise HTTPException(
                            status_code=409,
                            detail=(
                                f"Concurrent HITL review conflict for claim '{canonical_claim_id}'."
                            ),
                        ) from merge_exc
                    raise

                inserted_rows = _parse_merge_inserted_rows(merge_cols, merge_rows)
                if inserted_rows == 0:
                    _log_event(
                        "hitl_decision_duplicate",
                        request_id=request_id,
                        method="POST",
                        path="/hitl/decision",
                        status_code=409,
                        claim_id=canonical_claim_id,
                        decision=payload.decision,
                    )
                    raise HTTPException(
                        status_code=409,
                        detail=(
                            f"Claim '{canonical_claim_id}' was already reviewed for this "
                            "extraction cycle."
                        ),
                    )
        except Exception as exc:
            raise _map_upstream_error(
                exc,
                request_id,
                secret_token=user_token,
                method="POST",
                path="/hitl/decision",
                claim_id=canonical_claim_id,
                decision=payload.decision,
            ) from exc

        _log_event(
            "hitl_decision_recorded",
            request_id=request_id,
            method="POST",
            path="/hitl/decision",
            status_code=200,
            review_id=review_id,
            claim_id=canonical_claim_id,
            decision=payload.decision,
            effective_status=effective_status_after,
            latency_ms=round((time.monotonic() - started) * 1000, 1),
        )
        return {
            "status": "recorded",
            "review_id": review_id,
            "claim_id": canonical_claim_id,
            "decision": payload.decision,
            "effective_status": effective_status_after,
            "override_paid": f"{paid:.2f}" if paid is not None else None,
            "override_reserve": f"{reserve:.2f}" if reserve is not None else None,
            "override_incurred": f"{incurred:.2f}" if incurred is not None else None,
            "reviewer_principal": reviewer_principal,
        }

    @fastapi_app.post("/api/invocations")
    async def invocations(
        request: Request,
        payload: InvocationRequest,
    ) -> Any:
        request_id = (request.headers.get("x-request-id") or uuid.uuid4().hex)[:64]
        user_token = _extract_obo_token(request, resolved_settings)
        agent_req = ResponsesAgentRequest(input=payload.input)
        user_messages = _extract_user_messages(agent_req)
        if not user_messages:
            raise HTTPException(
                status_code=422,
                detail="At least one non-empty user message is required.",
            )

        active_agent = _get_or_init_agent(fastapi_app)

        if not payload.stream:
            started = time.monotonic()

            def _run_sync_predict() -> dict[str, Any]:
                with obo_token_scope(user_token):
                    resp = active_agent.predict(agent_req)
                return resp.model_dump(exclude_none=True)

            try:
                result = await anyio.to_thread.run_sync(_run_sync_predict)
            except Exception as exc:
                raise _map_upstream_error(
                    exc,
                    request_id,
                    secret_token=user_token,
                    method="POST",
                    path="/api/invocations",
                    stream=False,
                ) from exc

            custom = (
                result.get("custom_outputs")
                if isinstance(result.get("custom_outputs"), dict)
                else {}
            )
            _log_event(
                "agent_invocation",
                request_id=request_id,
                method="POST",
                path="/api/invocations",
                status_code=200,
                stream=False,
                latency_ms=round((time.monotonic() - started) * 1000, 1),
                retrieval_backend=custom.get("retrieval_backend"),
                bind_refused=custom.get("bind_refused"),
                pii_redacted=custom.get("pii_redacted"),
            )
            return result

        def _sse_sync_stream() -> Generator[str, None, None]:
            started = time.monotonic()
            custom_meta: dict[str, Any] = {}
            stream_status = "ok"
            yield ": stream-open\n\n"
            stream_iter: Any = None
            try:
                with obo_token_scope(user_token):
                    stream_iter = active_agent.predict_stream(agent_req)
                while True:
                    with obo_token_scope(user_token):
                        try:
                            event = next(stream_iter)
                        except StopIteration:
                            break
                    payload_dict = (
                        event.model_dump(exclude_none=True)
                        if hasattr(event, "model_dump")
                        else dict(event)
                    )
                    if isinstance(payload_dict.get("custom_outputs"), dict):
                        custom_meta = payload_dict["custom_outputs"]
                    yield f"data: {json.dumps(payload_dict)}\n\n"
                yield "data: [DONE]\n\n"
            except GeneratorExit:
                stream_status = "cancelled"
                raise
            except Exception as exc:
                stream_status = "error"
                safe_msg = _sanitize_error_message(exc, secret_token=user_token)
                _log_event(
                    "agent_stream_error",
                    _secret_token=user_token,
                    request_id=request_id,
                    method="POST",
                    path="/api/invocations",
                    stream=True,
                    error_code=type(exc).__name__,
                    error=safe_msg,
                )
                err_json = json.dumps({"type": "error", "message": safe_msg or "Stream error"})
                yield f"event: error\ndata: {err_json}\n\n"
                yield "data: [DONE]\n\n"
            finally:
                if stream_iter is not None:
                    close_fn = getattr(stream_iter, "close", None)
                    if callable(close_fn):
                        with obo_token_scope(user_token), contextlib.suppress(Exception):
                            close_fn()
                logged_status = (
                    200 if stream_status == "ok" else (499 if stream_status == "cancelled" else 500)
                )
                _log_event(
                    "agent_invocation",
                    request_id=request_id,
                    method="POST",
                    path="/api/invocations",
                    status_code=logged_status,
                    stream=True,
                    latency_ms=round((time.monotonic() - started) * 1000, 1),
                    retrieval_backend=custom_meta.get("retrieval_backend"),
                    bind_refused=custom_meta.get("bind_refused"),
                    pii_redacted=custom_meta.get("pii_redacted"),
                )

        return StreamingResponse(
            _sse_sync_stream(),
            media_type="text/event-stream",
            headers={
                "Cache-Control": "no-cache, no-transform",
                "X-Accel-Buffering": "no",
            },
        )

    return fastapi_app


app = create_app()


if __name__ == "__main__":
    app_port = int(os.environ.get("DATABRICKS_APP_PORT", "8000"))
    uvicorn.run(
        app,
        host="0.0.0.0",  # noqa: S104  # Databricks Apps container proxy listen
        port=app_port,
        proxy_headers=True,
        forwarded_allow_ips="*",
        access_log=False,
    )
