# Architecture decision records (ADR): InsureOps Lakehouse

Status baseline: Branch `feat/insureops-v2` (Milestones 1 to 2 verified on `dev`; `M3 to M7` deliverables remain `Planned`). Decisions below record verified M1 to M2 platform constraints alongside target architecture (`ADR 001` to `ADR 005`).

## ADR 001: Open-weight vs. closed-weight model evaluation on Foundation Model APIs

- **Status:** Proposed (Target: M4)

### Context

Insurance underwriting requires structured extraction from PDF loss runs and guideline-grounded QA while controlling token cost, latency, and PII exposure (`insured_ssn`, `broker_email`).

### Decision

Compare Azure Databricks-hosted open-weight `databricks-meta-llama-3-3-70b-instruct` (`response_format`) against closed-weight `databricks-claude-haiku-5-5` (OpenAI-compatible `tools` function calling, avoiding `response_format` HTTP `400` on Claude 5.5 Chat Completions) across a `15`-case golden evaluation dataset (`data/golden/eval_set.json`) using `mlflow.genai.evaluate()` with explicit `"databricks:/..."` judge models. Use the `openai` / `langchain-openai` SDKs pointed strictly at Databricks `/serving-endpoints` rather than `databricks-openai` / `databricks-langchain` so local `.venv` PySpark tests remain free of transitive `databricks-connect` collisions, log token usage and static per-1M-token USD cost estimates into MLflow 3, and apply deterministic pre-egress PII redaction before any external endpoint option is invoked.

### Consequences

- Evaluates model accuracy, JSON schema adherence, latency, and estimated token USD side by side within existing workspace billing.
- Avoids third-party vendor keys by default while supporting optional `--external-provider` testing via mocked unit tests or explicit secret-scoped endpoints.

## ADR 002: Native AI SQL parsing and typed VARIANT extraction over Loss Run PDFs

- **Status:** Proposed (Target: M3)

### Context

Broker loss run PDFs contain variable table formatting, mixed currency symbols (`$15,000.00`, `-$500.00`), and occasional arithmetic discrepancies or OCR uncertainty.

### Decision

Parse binary PDFs once via `ai_parse_document(content, MAP('version', '2.0'))` and extract claim arrays with `ai_extract(..., MAP('version', '2.1', 'enableCitations', 'true', 'enableConfidenceScores', 'true'))`. Capture scalar leaf Field objects (`:value`, `:confidence_score`, `:citation_ids`) and `metadata:citations` in `bronze_extracted_claims`, guard against NULL confidence values via `COALESCE`, track only `error_message IS NULL` files in `bronze_raw_files`, and enforce exact `DECIMAL(12, 2)` arithmetic (`paid + reserve == incurred`) downstream in PySpark (`reconcile_claims.py`).

### Consequences

- Separates probabilistic LLM extraction in SQL from deterministic monetary arithmetic and window frequency metrics in PySpark.
- Retains page/bounding-box citation metadata for human audit without storing fragile string-only JSON blobs in downstream analytics tables.

## ADR 003: Selective Liquid Clustering on Silver/Gold analytical tables

- **Status:** Proposed (Target: M3 to M4)

### Context

Analytical queries filter underwriting metrics by geography (`region`), cohort (`policy_year`), coverage (`coverage_line`), review status (`review_id`), and guideline embedding paths (`source_path`), where traditional static partitioning creates small files on modest datasets.

### Decision

Apply `CLUSTER BY` selectively on analytical Silver and Gold tables (`gold_underwriting_summary`, `silver_claim_reviews`, `silver_guideline_chunks`) rather than small Bronze ingestion tables, while maintaining `delta.enableChangeDataFeed = true` on `silver_guideline_chunks` via incremental `MERGE` instead of `CREATE OR REPLACE TABLE`.

### Consequences

- Eliminates manual partition tuning and rigid partition rewrites on small-to-medium Delta tables while keeping `MERGE` updates incremental.

## ADR 004: Single-writer HITL state, telemetry boundary, and compute cost control

- **Status:** Proposed (Target: M3 to M6)

### Context

Interactive analyst reviews and batch reconciliation jobs can collide under Delta optimistic concurrency if both mutate `silver_claims`. Meanwhile, the workspace provides Workspace Admin and `CREATE CATALOG` permissions only (no Account Admin access to `system.billing`, `system.lakeflow`, or Service Principal provisioning), and Databricks Apps OTLP telemetry streams via Zerobus Ingest (`LAKEFLOW_CONNECT` SKU billing).

### Decision

1. **Single-writer claims architecture:** `reconcile_claims.py` writes only to `silver_claims`; human review actions append exclusively via conditional `MERGE` to `silver_claim_reviews`; downstream queries read `v_effective_claims`.
2. **Zero-ingest telemetry default:** Capture generative AI latency, token counts, and `RETRIEVER` / `TOOL` / `AGENT` spans with MLflow 3 `@mlflow.trace`, configure `medallion_pipeline` to publish `event_log` into `${catalog}.${schema}.sdp_event_log` (`v_pipeline_health`), track HITL turnaround via Delta timestamps in `v_hitl_sla_aging`, and emit structured JSON stdout logs excluding tokens and PII. Defer Zerobus `telemetry_export_destinations` unless explicitly enabled for APM infrastructure telemetry.
3. **Idle cost discipline:** Pause all job schedules under `dev`, keep Delta cosine similarity as the `$0/hr` RAG path when managed `STORAGE_OPTIMIZED` Vector Search endpoints are down (`ALL_DONE` teardown), and shut down the HITL Databricks App immediately after M5 interactive verification.

### Consequences

- Eliminates concurrent-write corruption between nightly jobs and interactive reviews and keeps idle cloud billing near `$0/hr`.
- Leaves `docs/reference_sql/enterprise_finops_reference.sql` unexecuted outside `src/setup/sql/` so account-level billing patterns stay documented without breaking `dev` deployments.

## ADR 005: Default Storage catalogs, Spark 4.3 ANSI DECIMAL(12, 2), and verified ABAC path

- **Status:** Accepted (Verified live in M1)

### Context

Probing the Azure Databricks student `dev` workspace surfaced three platform behaviors: (1) the metastore enforces Unity Catalog **Default Storage** (`Client.catalogs.create` without `storage_root` fails unless created with Default Storage in Catalog Explorer UI or SQL); (2) Spark `4.3` defaults `spark.sql.ansi.enabled = true`, causing standard `.cast(...)` on malformed strings or overflows to fail pipelines and `F.round` on strings to convert via binary `DOUBLE`; and (3) Account Admin is unavailable, requiring verification of whether Workspace Admin can create governed tags and `CREATE POLICY`.

### Decision

1. **Workspace bootstrap (`scripts/probe_workspace.py`, Catalog Explorer UI):** Provision `insureops_dev` on Default Storage via Catalog Explorer UI (or SQL `CREATE CATALOG IF NOT EXISTS`), verify `AI Prep Search` Preview and Foundation Model endpoint readiness before deploying jobs, and keep DABs parameterized via `${var.catalog}.${var.schema}`.
2. **ANSI-safe monetary precision (`src/common/financials.py`):** Standardize monetary parsing on `DecimalType(12, 2)` and `ROUND_HALF_UP`, normalizing currency strings via compact linear regex passes and casting once directly via `Column.try_cast(DecimalType(12, 2))` so Spark avoids binary `DOUBLE` drift and two-step double-rounding near boundary decimals.
3. **Confirmed Milestone 6 security mode:** Live SQL validation of `CREATE GOVERNED TAG` and `CREATE POLICY ... TO account users EXCEPT ampabha@iu.edu` succeeded on `insureops_dev`, locking Milestone 6 to the full `ABAC_POLICY` architecture inside `02_uc_abac_governance.sql`.

### Consequences

- Unstructured landing storage (`/Volumes/insureops_dev/underwriting/raw_landing`) operates smoothly on Serverless compute without configuring external ADLS permissions per catalog, while requiring Serverless compute for Default Storage assets.
- Future Silver/Gold monetary tables stay free of floating-point drift and ANSI cast crashes, and Milestone 6 governance can enforce policy-driven masking and EU row filtering without static per-table fallbacks.
