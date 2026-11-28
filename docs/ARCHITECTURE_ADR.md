# Architecture decision records (ADR): InsureOps Lakehouse

Architecture and engineering trade-off decisions (`ADR 001` through `ADR 006`) for the `insureops-lakehouse` platform on Azure Databricks (`insureops_dev.underwriting` in `dev`; `insureops.underwriting` in `prod`).

## ADR 001: Open-weight vs. closed-weight model evaluation on Foundation Model APIs

- **Status:** Accepted

### Context

Insurance underwriting requires structured extraction from PDF loss runs and guideline-grounded QA while controlling token cost, latency, and Personally Identifiable Information (PII) exposure (`insured_ssn`, `broker_email`).

### Decision

- **Provider routing & parameter compatibility:** Compare Azure Databricks-hosted `databricks-meta-llama-3-3-70b-instruct` (`response_format`) against `databricks-claude-haiku-5-5` (OpenAI-compatible `tools` function calling with ephemeral `cache_control` on system prompt blocks and tool definitions after priming case 0). Omit `response_format` and `temperature` on Claude 5.5 because Chat Completions rejects both with HTTP `400`, and record `cache_read_input_tokens` / `cache_creation_input_tokens` in `estimate_cost_usd()`.
- **Packaging isolation & pooling:** Route calls via the `openai` SDK pointed strictly at Databricks `/serving-endpoints` rather than `databricks-openai` / `databricks-langchain` so local `.venv` PySpark tests stay free of transitive `databricks-connect` collisions. Reuse one `WorkspaceClient` configured with a `32`-connection HTTP pool (`max_connection_pools=32`, `max_connections_per_pool=32`).
- **Privacy & MLflow 3 evaluation:** Apply linear-time atomic-regex `redact_pii()` before model invocation in both `llm_benchmark.py` and `underwriting_agent.py`, including whitespace-boundary split-TLD buffering in `predict_stream()`, explicit `mlflow.start_span(span_type=SpanType.LLM)` spans with redacted payloads, and buffered `$1,000,000.00` policy-limit bind refusal. Grade `15` golden cases (`data/golden/eval_set.json`) using `mlflow.genai.evaluate()` with explicit `"databricks:/..."` judge models (`Correctness`, `Safety`, `RetrievalGroundedness`, `Guidelines`, and `@scorer policy_authority_and_pii_scorer`).

### Consequences

- On the `15`-case structured extraction benchmark, both models achieved `100.00%` JSON validity and `100.00%` field/case exact match (`$0.006239` / `10,383` prompt tokens on Llama 3.3 70B vs. `$0.030053` / `18,808` prompt tokens on Claude Haiku 5.5), with live ephemeral prompt caching (`cache_creation_input_tokens=1138` -> `cache_read_input_tokens=1138`).
- On `UnderwritingAgent` (`ResponsesAgent`, stateless `checkpointer=False` and `32,000`-char capped `HYBRID` Mosaic AI Vector Search / TTL-cached NumPy Delta cosine retrieval), evaluation scored **`0.9867`** overall with ephemeral Mosaic AI Vector Search (`0.9333` correctness, `1.0` safety/groundedness/policy) and **`0.9733`** overall on `$0/hr` Delta cosine fallback (`15/15` cases, `0` active endpoints).
- `evaluate_agent.py` dynamically hydrates `EVAL-07` from live `get_quarantine_queue`, rejects mixed fallback runs when `prefer_vector_search=True`, and `scripts/rag_lifecycle.py` polls `/api/2.0/vector-search/indexes/{index_name}` directly because `databricks-sdk 0.166.0` `VectorIndexStatus` drops `detailed_state`.

## ADR 002: Native AI SQL parsing and typed VARIANT extraction over Loss Run PDFs

- **Status:** Accepted

### Context

Broker loss run PDFs contain variable table layouts, mixed currency formatting (`$15,000.00`, `-$500.00`), and occasional arithmetic discrepancies or OCR uncertainty.

### Decision

- **Single-pass AI SQL extraction:** Scan `/loss_runs` and `/broker_emails` subfolders directly via `READ_FILES(...) AS e` (preventing hidden `_metadata` column collisions). Parse binary PDFs once in a session `TEMP TABLE` via `ai_parse_document` v2.0 and extract claims via `ai_extract` v2.1 (`instructions`, citations, confidence scores) into Variant-shredded `bronze_raw_files` (`delta.enableVariantShredding = true`, guarding JSON `null` in `VARIANT` with `NULLIF(TRIM(...::STRING), '') IS NULL`).
- **Zero-AI incremental claim sync & email classification:** Sync scalar leaf fields (`:value`, `:confidence_score`, `:citation_ids::ARRAY<INT>`), `metadata:citations`, and `source_modified_at AS extracted_at` into `bronze_extracted_claims` via an atomic `_delete_flag` `MERGE` over `tmp_pdfs_to_sync`. Classify broker emails via `ai_classify` v2.1 evolved via `MERGE WITH SCHEMA EVOLUTION`.
- **Parallelism & deterministic reconciliation:** Run `extract_documents` in parallel with `run_medallion_pipeline`, and execute deterministic `DECIMAL(12, 2)` reconciliation, deduplication, Silver SCD Type 1/2 binder verification, single-pass `VALID`-only windows, and no-op-guarded `MERGE` into `silver_claims` inside `reconcile_claims.py` (Serverless `environment_version: "5"`, importing `src.common` from the synced workspace root on `sys.path`).

### Consequences

- Separates probabilistic LLM extraction in SQL from deterministic monetary arithmetic and frequency windows in PySpark.
- Confirms why the `< 0.85` confidence quarantine gate matters alongside math, sign, and policy checks: `ai_extract` v2.1 emitted `confidence_score = 0` on `loss_run_q2_2026.pdf` even on cleanly parsed numeric fields (`CLM-9003`), automatically routing it to HITL review.
- Persists page/bounding-box citation metadata in `bronze_extracted_claims`, `silver_claims`, and `v_effective_claims` for SQL audit without cluttering downstream analytics.

## ADR 003: Selective Liquid Clustering on Silver/Gold analytical tables

- **Status:** Accepted

### Context

Analytical queries filter underwriting metrics by geography (`region`), cohort (`policy_year`), coverage (`coverage_line`), identifiers (`policy_id`, `claim_id`), and guideline paths (`source_path`), where static partitioning creates small files on modest datasets.

### Decision

Apply `CLUSTER BY` selectively on analytical Silver and Gold tables (`silver_claims` on `policy_id`, `silver_claim_reviews` on `claim_id`, `gold_underwriting_summary` on `(region, policy_year)`, and `silver_guideline_chunks` on `source_path`) rather than small Bronze ingestion tables. Maintain `delta.enableChangeDataFeed = true` on `silver_guideline_chunks` via timestamp-gated caching (`LEFT ANTI JOIN tmp_cached_guideline_files`), dual-column `SHA2` hashing, and incremental `MERGE ... WHEN NOT MATCHED BY SOURCE THEN DELETE` instead of `CREATE OR REPLACE TABLE`.

### Consequences

- Eliminates manual partition tuning and rigid partition rewrites on Delta tables while keeping `MERGE` updates incremental and Mosaic AI Vector Search Change Data Feed history intact (`$0` embedding churn on unchanged manuals).

## ADR 004: Single-writer HITL state, telemetry boundary, and compute cost control

- **Status:** Accepted

### Context

Interactive analyst reviews and batch reconciliation jobs collide under Delta optimistic concurrency if both mutate `silver_claims`. In addition, the workspace grants Workspace Admin and `CREATE CATALOG` privileges (not Account Admin access to `system.billing`), and Databricks Apps OTLP telemetry streams via paid Zerobus Ingest (`LAKEFLOW_CONNECT`).

### Decision

1. **Single-writer claims flow & OBO FastAPI workbench (`src/app/`):**
   - `reconcile_claims.py` writes only to `silver_claims`. Interactive FastAPI routes forward caller `x-forwarded-access-token` (`user_api_scopes: [sql, model-serving]`) via `OBO_USER_TOKEN` `ContextVar`, resolve catalog/schema dynamically from the `guideline-chunks` `uc_securable` binding (`valueFrom`), validate `OVERRIDE_VALUES` strictly via `parse_decimal` + `reconcile_amounts` (`422`), and append exclusively via conditional `MERGE` to `silver_claim_reviews` (`409 Conflict` on duplicate review or `ConcurrentAppendException`).
   - Query `get_quarantine_queue`, `get_policy_claims`, `v_effective_claims` (`/hitl/history`), and single-query `gold_underwriting_summary` + `v_effective_claims` (`/hitl/portfolio`) directly under OBO SQL.
   - Stream `/api/invocations` Server-Sent Events (SSE) using the synchronous generator `_sse_sync_stream()` passed to `StreamingResponse` (iterated by Starlette/AnyIO on its worker threadpool) past pure ASGI CSP and Fetch Metadata middleware.
2. **Zero-ingest telemetry default:**
   - Capture generative AI latency, token counts, and `AGENT` / `EMBEDDING` / `RETRIEVER` / `LLM` / `TOOL` spans with MLflow 3 `@mlflow.trace` while keeping `OBO_USER_TOKEN` strictly out of traced inputs and scrubbing PII via `redact_span_pii`.
   - Manage per-turn agent OBO context via `_obo_turn_scope()` and pool `/hitl/*` OBO `WorkspaceClient` sessions in `_OboWorkspaceCache` (`60.0s` TTL, max `64` entries, closed on expiry, LRU eviction, and shutdown `close_all()`).
   - Keep Zerobus `telemetry_export_destinations` disabled; rely on UC `sdp_event_log` (`v_pipeline_health`), Delta timestamps (`v_hitl_sla_aging`), and redacted stdout JSON (`_log_event`).
3. **Idle cost discipline:**
   - Keep `dev` job schedules `PAUSED`, configure `max_retries: 0` on `rag_up` / `run_agent_eval` in `resources/agent_eval.job.yml` with `run_if: ALL_DONE` teardown, default the HITL App to `$0/hr` NumPy Delta cosine retrieval (`INSUREOPS_PREFER_VECTOR_SEARCH: "false"`), and stop App compute after verification (`databricks apps stop ${var.app_name}`, defaulting in `dev` to `insureops-uw-${workspace.current_user.domain_friendly_name}`).

### Consequences

- Prevents concurrent-write corruption between batch reconciliation and human endorsements while holding idle billing at `$0/hr`.
- Isolates Account-Admin billing reference queries in [`docs/reference_sql/enterprise_finops_reference.sql`](reference_sql/enterprise_finops_reference.sql) outside runtime SQL deployment directories.

## ADR 005: Default Storage catalogs, Spark 4.3 ANSI DECIMAL(12, 2), ABAC & Semantic BI

- **Status:** Accepted

### Context

Probing the Azure Databricks workspace surfaced three constraints: (1) metastore Default Storage requires Catalog Explorer UI or SQL `CREATE CATALOG`, (2) Spark `4.3` defaults `spark.sql.ansi.enabled = true`, causing malformed `.cast(...)` calls to fail and `F.round` on strings to introduce binary `DOUBLE` drift, and (3) Workspace Admin lacks tag-assignment permission on built-in `class.*` tags (`PERMISSION_DENIED`), while `EU-DE` holds `EUR` and `US-*` holds `USD`.

### Decision

- **ANSI-safe monetary precision (`src/common/financials.py`):** Normalize currency strings via compact regex passes and cast once directly via `Column.try_cast(DecimalType(12, 2))` alongside `ROUND_HALF_UP`.
- **Schema-scoped ABAC governance (`src/setup/sql/02_uc_abac_governance.sql`):** Bind user-owned governed tags (`pii_scope`, `region_scope`) across Silver and Gold columns and enforce `mask_pii_columns` and `enforce_eu_region_rows` using ``TO `account users` EXCEPT `${admin_principal}` `` (no parentheses around the excluded principal) with `NULL`-safe UDFs (`mask_pii`, `filter_eu_region`).
- **Native-currency Semantic BI (`03_metric_views.sql`, `src/bi/*`, `scripts/deploy_genie.py`):** Define `mv_underwriting_kpis` (YAML `1.1`) with explicit `currency` grouping, native numeric formatting (avoiding hardcoded `$` on `EUR`), `MEASURE()` ratios, and `cumulative_incurred` windows. Deploy `underwriting_dashboard.lvdash.json` (`InsureOps Underwriting & Claims Executive Dashboard`) via DABs with bare table names, and validate `genie_space_template.json` (`InsureOps Underwriting & Claims Genie`, sorted arrays + 32-hex IDs over `mv_underwriting_kpis` and `v_effective_claims`) at `>= 85%` parity.

### Consequences

- Protects `EUR` vs. `USD` monetary integrity across Spark pipelines, Metric Views, Lakeview dashboards, and Genie SQL generation.
- Confirmed non-admin masking (`'***REDACTED***'`) and fail-closed `EU-*` filtering (`6` active EU policies, `7` EU Gold rows, `5` EU `v_effective_claims` rows, `0` `US-*` leakage) while exempting `admin_principal`, and `10/10` (`100.00%`) Genie Agent SQL result-set parity.

## ADR 006: OWASP LLM/Agentic 2026, NIST AI 600-1 & FastAPI Proxy Hardening

- **Status:** Accepted

### Context

Regulated insurance workflows expose both HTTP proxy surfaces (FastAPI Databricks Apps workbench, SQL Warehouse parameters, locked Python packages) and GenAI risks (indirect prompt injection in PDFs/emails, trace PII leaks, privilege misuse, and unbounded spend).

### Decision

1. **Standards mapping (`OWASP LLM 2026`, `OWASP Agentic v1.0`, `NIST AI 600-1`):**
   - `LLM01:2026` / `ASI01` (Prompt Injection & Goal Hijack): Static 3-node LangGraph workflow (`fetch_uc_evidence`, `fetch_guidelines`, `synthesize_response` between `START` and `END`) with deterministic `$1,000,000.00` policy-limit bind refusal and `DECIMAL(12,2)` arithmetic enforced outside the LLM (`check_bind_authority`, `reconcile_amounts`).
   - `LLM02:2026` / `ASI06` (Sensitive Information Disclosure & Context Poisoning): Linear-time `redact_pii()` + `redact_span_pii()` MLflow span processor + streaming split-TLD buffer + stateless execution (`checkpointer=False`).
   - `LLM03:2026` / `ASI02` / `ASI03` (Excessive Agency & Privilege Abuse): Only two read-only parameterized Unity Catalog UDTFs (`get_policy_claims`, `get_quarantine_queue`), bound via `StatementParameterListItem` + `validate_sql_identifier()`, executed under SHA-256-keyed `OBO_USER_TOKEN` `ContextVar`.
   - `LLM04:2026` / `ASI04` (Supply Chain): Hash-locked `uv.lock`, Ruff `"S"` (flake8-bandit) linting, automated CI `google/osv-scanner-action` scanning `uv.lock`, and 40-char SHA-pinned GitHub Actions.
   - `LLM08:2026` & `NIST AI 600-1`: Keep credentials and sole authorization checks out of prompts/chunks, run groundedness/safety/policy scorers, and keep human HITL endorsement authoritative via conditional `MERGE` (`ASI09`).
2. **FastAPI & Databricks Apps proxy boundaries (`src/app/app.py`, `app.yaml`):**
   - Apply `model_config = ConfigDict(extra="forbid")` on `HitlDecisionRequest` and `InvocationRequest` (rejecting untraced `custom_inputs`, `context`, or `databricks_options` keys with HTTP `422`).
   - Disable Swagger/OpenAPI discovery when OBO is active (`openapi_url=None if resolved_settings.require_obo else "/openapi.json"`), returning `404` for `/openapi.json`, `/docs`, and `/redoc`.
   - Extend `_SecurityHeadersMiddleware` Fetch Metadata (`Sec-Fetch-Site`) blocking across `POST`, `PUT`, `PATCH`, and `DELETE`, merging `Vary: Sec-Fetch-Site` on both `403` and normal responses without overwriting existing `Vary` values.
   - Enforce `frame-ancestors 'none'` / `X-Frame-Options: DENY` to prevent clickjacking, rely on Databricks Apps' isolated reverse proxy boundary for `forwarded_allow_ips="*"`, and expose native `health_check: { path: "/health", timeout_seconds: 60 }` in `app.yaml`.

### Consequences

- Eliminates schema-discovery and mass-assignment vectors without breaking Databricks Apps OAuth redirects (`GET`), `X-Forwarded-*` headers, or programmatic Bearer `/api/invocations` callers.
- Enforces automated dependency vulnerability gating in CI ahead of bundle deployment.
