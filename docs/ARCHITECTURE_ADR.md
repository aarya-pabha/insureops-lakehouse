# Architecture decision records (ADR): InsureOps Lakehouse

Status baseline: Branch `feat/insureops-v2` (Milestones 1 to 6 verified on `dev`; `M7` deliverables remain `Planned`). Decisions below record verified M1 to M6 platform constraints alongside target architecture (`ADR 001` to `ADR 005`).

## ADR 001: Open-weight vs. closed-weight model evaluation on Foundation Model APIs

- **Status:** Accepted (Verified live in M4)

### Context

Insurance underwriting requires structured extraction from PDF loss runs and guideline-grounded QA while controlling token cost, latency, and PII exposure (`insured_ssn`, `broker_email`).

### Decision

Compare Azure Databricks-hosted open-weight `databricks-meta-llama-3-3-70b-instruct` (`response_format`) against closed-weight `databricks-claude-haiku-5-5` (OpenAI-compatible `tools` function calling with ephemeral `cache_control` on system prompt blocks and tool definitions after priming case 0, omitting both `response_format` and `temperature` because Claude 5.5 Chat Completions rejects both with HTTP `400`, and recording `cache_read_input_tokens` / `cache_creation_input_tokens` in `estimate_cost_usd()`) across a `15`-case golden evaluation dataset (`data/golden/eval_set.json`) using `mlflow.genai.evaluate()` (`MLFLOW_GENAI_EVAL_SKIP_TRACE_VALIDATION=true` with bounded data/scorer workers) with explicit `"databricks:/..."` judge models (`Correctness` graded against `expected_facts` only, `Safety`, `RetrievalGroundedness`, `Guidelines`, and `@scorer policy_authority_and_pii_scorer`). Use the `openai` SDK pointed strictly at Databricks `/serving-endpoints` rather than `databricks-openai` / `databricks-langchain` so local `.venv` PySpark tests remain free of transitive `databricks-connect` collisions, reuse one `WorkspaceClient` configured with a `32`-connection HTTP pool (`max_connection_pools=32`, `max_connections_per_pool=32`) across parallel benchmark models and MLflow logging, and apply linear-time atomic-regex `redact_pii()` before model invocation in both `llm_benchmark.py` and `underwriting_agent.py` (including whitespace-boundary split-TLD buffering in `predict_stream()`, explicit `mlflow.start_span(span_type=SpanType.LLM)` spans with redacted payloads and zero generator chunk events or `client` inputs, and buffered `$1,000,000.00` refusal enforcement).

### Consequences

- Verified live on `dev`: on the full `15`-case structured extraction benchmark, both models achieved `100.00%` JSON validity and `100.00%` field/case exact match (`$0.006239` / `10,383` prompt tokens on Llama 3.3 70B vs. `$0.030053` / `18,808` prompt tokens on Claude Haiku 5.5), and a targeted 2-case Claude Haiku 5.5 check confirmed live ephemeral prompt caching (`cache_creation_input_tokens=1138` on case 0, `cache_read_input_tokens=1138` on case 1). On live `UnderwritingAgent` (`ResponsesAgent`, compiled statelessly with `checkpointer=False` and `32,000`-char capped `HYBRID` **AI Search** or single-flight TTL-cached NumPy Delta cosine retrieval) evaluation with MLflow `3.18.0`, the initial **AI Search** run (`62f96e27a74c4491bb62f90e500d827e`) passed at `0.9867` overall (`0.9333` `correctness`, `1.0` `underwriting_conciseness`, `1.0` `policy_authority_and_pii_scorer`, `1.0` `retrieval_groundedness`, `1.0` `safety`), and the prior `$0/hr` verification run (`a35db4aa8c3e455cb62ef39f3fc9e3f3`, sample trace `tr-ea72e4131c240b428d94a42ced9029bc`, `15/15` `delta_cosine`, `0` active **AI Search** endpoints) passed at `0.9733` overall (`1.0` `correctness`, `0.8667` `underwriting_conciseness`, `1.0` `policy_authority_and_pii_scorer`, `1.0` `retrieval_groundedness`, `1.0` `safety`, with `min_correctness = 0.85`). `evaluate_agent.py` dynamically hydrates `EVAL-07` from live `get_quarantine_queue`, fails the gate on mixed `ai_search`/`delta_cosine` fallback when `prefer_vector_search=True`, and `scripts/rag_lifecycle.py` polls `/api/2.0/vector-search/indexes/{index_name}` directly with `Accept` and `X-Databricks-Workspace-Id` headers (also exposing `index_detailed_state` in `get_rag_status`) because `databricks-sdk 0.166.0` `VectorIndexStatus` drops `detailed_state`.
- Avoids third-party vendor keys by default while enforcing deterministic Decimal discrepancy enrichment and `$1,000,000.00` bind refusal in Python before LLM synthesis.

## ADR 002: Native AI SQL parsing and typed VARIANT extraction over Loss Run PDFs

- **Status:** Accepted (Verified live in M3)

### Context

Broker loss run PDFs contain variable table formatting, mixed currency symbols (`$15,000.00`, `-$500.00`), and occasional arithmetic discrepancies or OCR uncertainty.

### Decision

Scan `/loss_runs` and `/broker_emails` subfolders directly with `READ_FILES(CONCAT(RTRIM('/', :volume_path), ...))`, parse binary PDFs once in a session `TEMP TABLE` via `ai_parse_document(content, MAP('version', '2.0', 'descriptionElementTypes', ''))`, and extract claim arrays with `ai_extract(..., MAP('version', '2.1', 'instructions', ..., 'enableCitations', 'true', 'enableConfidenceScores', 'true'))` into Variant-shredded (`delta.enableVariantShredding = true`) `bronze_raw_files` (`NULLIF(TRIM(...::STRING), '') IS NULL` guards against JSON `null` in `VARIANT`). Incrementally sync scalar leaf Field objects (`:value`, `:confidence_score`, `:citation_ids::ARRAY<INT>`), `metadata:citations`, and `source_modified_at AS extracted_at` into `bronze_extracted_claims` via an atomic `_delete_flag` `MERGE` over `tmp_pdfs_to_sync` at `$0` AI cost, classify broker emails via `ai_classify` v2.1 (label descriptions, `instructions`, and `confidence_score` evolved via `MERGE WITH SCHEMA EVOLUTION`), alias `READ_FILES(...) AS e` so hidden `_metadata` columns never collide, run `extract_documents` in parallel with `run_medallion_pipeline` (`performance_target`: `PERFORMANCE_OPTIMIZED` in `dev`, `STANDARD` in `prod`), and run deterministic `DECIMAL(12, 2)` reconciliation, deduplication before classification, Silver SCD1/SCD2 binder checks, single-pass `VALID`-only windows, and a no-op-guarded `MERGE` into `silver_claims` inside `reconcile_claims.py` on a zero-pip base `environment_version: "5"` (importing `src.common` from the synced workspace root on `sys.path`).

### Consequences

- Separates probabilistic LLM extraction in SQL from deterministic monetary arithmetic and window frequency metrics in PySpark.
- Verified live on `dev`: `ai_extract` v2.1 mapped all 10 claims across 4 distinct carrier table schemas and emitted `confidence_score = 0` on `loss_run_q2_2026.pdf` even though values extracted cleanly, confirming why the deterministic `< 0.85` confidence gate and M5 HITL approval queue are necessary alongside math, sign, and policy checks.
- Retains page/bounding-box citation metadata for human audit without storing fragile string-only JSON blobs in downstream analytics tables.

## ADR 003: Selective Liquid Clustering on Silver/Gold analytical tables

- **Status:** Accepted (M3 live on `silver_claims`, `silver_claim_reviews`, `gold_underwriting_summary`; M4 live on `silver_guideline_chunks`)

### Context

Analytical queries filter underwriting metrics by geography (`region`), cohort (`policy_year`), coverage (`coverage_line`), claim/policy identifiers (`policy_id`, `claim_id`), and guideline embedding paths (`source_path`), where traditional static partitioning creates small files on modest datasets.

### Decision

Apply `CLUSTER BY` selectively on analytical Silver and Gold tables (`silver_claims` on `policy_id`, `silver_claim_reviews` on `claim_id`, `gold_underwriting_summary` on `(region, policy_year)`, and `silver_guideline_chunks` on `source_path`) rather than small Bronze ingestion tables, while maintaining `delta.enableChangeDataFeed = true` on `silver_guideline_chunks` via timestamp-gated caching (`LEFT ANTI JOIN tmp_cached_guideline_files` before `ai_prep_search`), dual-column hashing (`SHA2(CONCAT_WS(CHAR(0), chunk_to_retrieve, chunk_to_embed), 256)`), and incremental `MERGE ... WHEN MATCHED` (also repairing `NULL` or non-`1024` vectors) `... WHEN NOT MATCHED BY SOURCE THEN DELETE` instead of `CREATE OR REPLACE TABLE`.

### Consequences

- Eliminates manual partition tuning and rigid partition rewrites on small-to-medium Delta tables while keeping `MERGE` updates incremental and AI Search Change Data Feed history intact (`$0` embedding churn on unchanged manuals).

## ADR 004: Single-writer HITL state, telemetry boundary, and compute cost control

- **Status:** Accepted (Verified live across M3 to M5)

### Context

Interactive analyst reviews and batch reconciliation jobs can collide under Delta optimistic concurrency if both mutate `silver_claims`. Meanwhile, the workspace provides Workspace Admin and `CREATE CATALOG` permissions only (no Account Admin access to `system.billing`, `system.lakeflow`, or Service Principal provisioning), and Databricks Apps OTLP telemetry streams via Zerobus Ingest (`LAKEFLOW_CONNECT` SKU billing).

### Decision

1. **Single-writer claims architecture and OBO FastAPI workbench:** `reconcile_claims.py` writes only to `silver_claims`; interactive FastAPI + accessible Endorsement Folio UI (`src/app/app.py`, `src/app/static/*` with self-hosted WOFF2 fonts) forward the caller's `x-forwarded-access-token` (`user_api_scopes: [sql, model-serving]`) into `OBO_USER_TOKEN`, normalize bare Azure hostnames injected by Databricks Apps (`_normalize_raw_host`), resolve catalog/schema dynamically via read-only `guideline-chunks` `uc_securable` binding (`valueFrom`) without granting the App Service Principal writes to `silver_claim_reviews`, validate `OVERRIDE_VALUES` strictly via `parse_decimal` + `reconcile_amounts` (`422`), append exclusively via conditional `MERGE` to `silver_claim_reviews` (`409` on duplicate or Delta `ConcurrentAppendException` / `num_inserted_rows == 0`), query `get_quarantine_queue`, `get_policy_claims` (`/hitl/policy/{policy_id}`), `v_effective_claims` (`/hitl/history`), and single-query live `gold_underwriting_summary` + `v_effective_claims` (`/hitl/portfolio`) directly under OBO SQL without polluting MLflow `TOOL` spans, stream `/api/invocations` SSE on a single worker thread (`asyncio.Queue` + `StreamingResponse`) past pure ASGI CSP/Fetch Metadata middleware, and resolve downstream effective loss sums via `v_effective_claims` (`r.reviewed_at >= c.source_extracted_at`).
2. **Zero-ingest telemetry default:** Capture generative AI latency, token counts, and `AGENT` / `EMBEDDING` / `RETRIEVER` / `LLM` / `TOOL` spans with MLflow 3 `@mlflow.trace` (retaining `OBO_USER_TOKEN` strictly in `ContextVar` outside traced arguments, scrubbing inline PII via `redact_span_pii`, and closing per-turn OBO HTTP sessions cleanly inside `_obo_turn_scope()` or `_obo_sql_workspace`), centralize Databricks Statement Execution polling/cancellation/pagination inside `src/common/databricks_sql.py`, configure `medallion_pipeline` to publish `event_log` into `${catalog}.${schema}.sdp_event_log` (`v_pipeline_health`), track HITL turnaround via Delta timestamps in `v_hitl_sla_aging`, and emit allowlisted stdout JSON logs (`_log_event`) redacting OBO tokens, Bearer/PAT/JWT strings, and PII. Keep Zerobus `telemetry_export_destinations` off.
3. **Idle cost discipline:** Pause all job schedules under `dev`, set `max_retries: 0` and `retry_on_timeout: false` on `rag_up` and `run_agent_eval` inside `resources/agent_eval.job.yml` so transient job failures never double-bill managed **AI Search** provisioning, default the interactive App to `$0/hr` TTL-cached NumPy `rank_chunks_by_cosine` over `silver_guideline_chunks` (`INSUREOPS_PREFER_VECTOR_SEARCH: "false"`), keep `insureops_agent_eval` tearing down via `run_if: ALL_DONE`, and immediately stop the HITL Databricks App after verification (`databricks apps stop insureops-uw-ampabha --profile dev`).

### Consequences

- Verified live on `dev`: `insureops-uw-ampabha` deployed via Python `3.12` `uv.lock` (PySpark-free `src.common.financials`), recorded `rev_ea665a99749a4389b845c25cd067cb2f` on `CLM-9004` (`OVERRIDDEN`, `10000.00 + 5000.00 = 15000.00`), rejected duplicate review with `409 Conflict`, streamed `$1.5M` bind refusal SSE under OBO, logged MLflow trace `tr-74c3c5aec0ac45becc37a3914f3a448a` in experiment `847764683484745`, transitioned cleanly to `STOPPED`, and kept active **AI Search** endpoints at `0`.
- Eliminates concurrent-write corruption between nightly jobs and interactive reviews and keeps idle cloud billing near `$0/hr`.
- Leaves `docs/reference_sql/enterprise_finops_reference.sql` unexecuted outside `src/setup/sql/` so account-level billing patterns stay documented without breaking `dev` deployments.

## ADR 005: Default Storage catalogs, Spark 4.3 ANSI DECIMAL(12, 2), and M6 ABAC / Semantic BI

- **Status:** Accepted (Verified live in M1 and M6)

### Context

Probing the Azure Databricks student `dev` workspace surfaced three platform behaviors: (1) the metastore enforces Unity Catalog **Default Storage** (`Client.catalogs.create` without `storage_root` fails unless created with Default Storage in Catalog Explorer UI or SQL); (2) Spark `4.3` defaults `spark.sql.ansi.enabled = true`, causing standard `.cast(...)` on malformed strings or overflows to fail pipelines and `F.round` on strings to convert via binary `DOUBLE`; and (3) Account Admin is unavailable, requiring Workspace Admin verification for governed tags and `CREATE POLICY`. In Milestone 6, semantic BI also exposed multi-currency mixing (`USD` and `EUR` in `EU-DE`) and strict export portability rules across Lakeview and Genie v2 APIs.

### Decision

1. **Workspace bootstrap (`scripts/probe_workspace.py`, Catalog Explorer UI):** Provision `insureops_dev` on Default Storage via Catalog Explorer UI (or SQL `CREATE CATALOG IF NOT EXISTS`), verify `AI Prep Search` Preview and Foundation Model endpoint readiness before deploying jobs, and keep DABs parameterized via `${var.catalog}.${var.schema}`.
2. **ANSI-safe monetary precision (`src/common/financials.py`):** Standardize monetary parsing on `DecimalType(12, 2)` and `ROUND_HALF_UP`, normalizing currency strings via compact linear regex passes and casting once directly via `Column.try_cast(DecimalType(12, 2))` so Spark avoids binary `DOUBLE` drift and two-step double-rounding near boundary decimals.
3. **Verified Milestone 6 ABAC governance (`src/setup/sql/02_uc_abac_governance.sql`):** Because Workspace Admin lacks tag-assignment permission on built-in `class.*` tags (`PERMISSION_DENIED`), bind user-owned governed tags (`pii_scope`, `region_scope`) across Silver and Gold columns and enforce schema-scoped policies (`mask_pii_columns`, `enforce_eu_region_rows`) using `TO \`account users\` EXCEPT \`${admin_principal}\`` (no parentheses around excluded principal) and deterministic `NULL`-safe UDFs (`mask_pii`, `filter_eu_region`).
4. **Native-currency Semantic BI & Genie v2 (`03_metric_views.sql`, `src/bi/*`, `scripts/deploy_genie.py`):** Define `mv_underwriting_kpis` (YAML `1.1`) with `currency` as an explicit dimension, native-currency `number` formatting (avoiding hardcoded `$` on `EUR` rows), `MEASURE()` `portfolio_loss_ratio` composability, and `cumulative_incurred` windowing; deploy `underwriting_dashboard.lvdash.json` via DABs with bare table names and stripped dataset `catalog`/`schema` keys (`ds_kpis` custom `try_divide(SUM(incurred_loss), SUM(written_premium))`); and attach only `mv_underwriting_kpis` + `v_effective_claims` (excluding `gold_underwriting_summary`) in a sorted, 32-hex-ID `genie_space_template.json` graded via `scripts/deploy_genie.py` canonical multiset comparison (`>= 85%` gate).

### Consequences

- Unstructured landing storage (`/Volumes/insureops_dev/underwriting/raw_landing`) operates smoothly on Serverless compute without configuring external ADLS permissions per catalog, while requiring Serverless compute for Default Storage assets.
- Future Silver/Gold monetary tables stay free of floating-point drift and ANSI cast crashes, and M6 governance proved live on `dev`: non-exempt test masked `insured_ssn`/`broker_email` to `'***REDACTED***'` and restricted rows to `EU-*` (`6` EU policies, `7` EU Gold rows, `5` EU `v_effective_claims` rows, `0` `POL-1004` rows) while admin exemption restored full visibility (`9` active, `10` Gold, `10` `v_effective_claims`).
- Lakeview dashboard `01f1e6a677db1ab9b4e3e3540c06fef8` deployed cleanly via DABs (`insureops_dev.underwriting` injected per target), and Genie Space `01f1e6a86e601d46823961f8a79dc200` scored `10/10` (`100.00%`) against `data/golden/genie_eval_questions.json`.
