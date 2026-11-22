# InsureOps Lakehouse

Commercial underwriting data engineering and generative AI platform built on Azure Databricks, currently being rebuilt cleanly on branch `feat/insureops-v2` across incremental learning milestones.

## Repository status (Milestone 5 Complete)

Legacy starter stubs from initial commit `c5d8777` are removed on `feat/insureops-v2`, and Milestones 1 through 5 are live and verified on `dev`: Python `3.12` packaging (`pyproject.toml`, `uv.lock`, `.python-version`), GitHub CI templates (`.github/workflows/deploy_bundle.yml`), `221` passing offline unit tests across PySpark `4.3` ANSI, SQL contracts, security hardening, agent guardrails, and the FastAPI HITL Databricks App, workspace capability probing and SQL tooling (`scripts/probe_workspace.py`, `scripts/deploy_sql.py`, `scripts/upload_samples.py`), shared PySpark-optional `DECIMAL(12, 2)` parsing and Databricks SQL polling (`src/common/financials.py`, `src/common/databricks_sql.py`), seeded synthetic fixtures (`data/generate_samples.py`), Unity Catalog namespace and Volume provisioning (`insureops_dev.underwriting.raw_landing`), the Serverless Lakeflow Spark Declarative Pipeline (`src/pipelines/transforms.py`, `src/pipelines/sdp_medallion.py`, `resources/medallion_pipeline.pipeline.yml`) producing `bronze_policy_events` (`18`), `bronze_sov_assets` (`18`), `silver_policy_submissions` (`9` active policies via Auto CDC SCD Type 1), `silver_policy_history` (`15` versioned rows via Auto CDC SCD Type 2), `silver_sov_assets` (`18`), and `sdp_event_log`, the Serverless data pipeline `insureops_data_pipeline` (`resources/insureops_orchestrator.job.yml`, `src/jobs/sql/01_extract_documents.sql`, `src/jobs/python/reconcile_claims.py`, `src/jobs/sql/03_build_gold_summary.sql`, `src/jobs/sql/02_prep_rag_chunks.sql`) producing `bronze_raw_files` (`12`), `bronze_extracted_claims` (`10`), `silver_classified_emails` (`8`), `silver_claims` (`10`), `silver_claim_reviews` (live write/override verified on `CLM-9004` via `rev_ea665a99749a4389b845c25cd067cb2f` + duplicate `409 Conflict` gate, then reset to `0` rows so all `4` open quarantine slips `CLM-9003`, `CLM-9004`, `CLM-9009`, `CLM-9010` remain available for interactive demo review), `v_effective_claims` (`10`), `gold_underwriting_summary` (`10`), and `silver_guideline_chunks` (`4` chunks with `1024`-d `databricks-gte-large-en` vectors, retrieve+embed `content_hash`, vector-repair `MERGE`, and `delta.enableChangeDataFeed = true`), Unity Catalog agent tools and HITL grants (`src/setup/sql/01_uc_agent_tools.sql`: `get_policy_claims`, bounded `1..200` 2-arg `get_quarantine_queue`, `SELECT` on `v_effective_claims`, and `SELECT, MODIFY` on `silver_claim_reviews` for `` `account users` ``), the parallel Open (`databricks-meta-llama-3-3-70b-instruct`) vs. Closed (`databricks-claude-haiku-5-5`) ReDoS-safe structured benchmark (`100.00%` JSON valid / field match on `data/golden/eval_set.json`), idempotent **AI Search** lifecycle CLI (`scripts/rag_lifecycle.py`), stateless LangGraph `ResponsesAgent` (`src/agents/underwriting_agent.py` with single-flight TTL NumPy / `HYBRID` RAG, explicit `mlflow.start_span` LLM spans, whitespace-safe streaming PII buffer, bare-hostname OBO normalization, and `$1,000,000.00` guardrails), MLflow `3.18.0` `mlflow.genai.evaluate()` gate (`src/agents/evaluate_agent.py`: `$0/hr` Delta cosine run `a35db4aa8c3e455cb62ef39f3fc9e3f3` at `0.9733` overall; **AI Search** run `62f96e27a74c4491bb62f90e500d827e` at `0.9867` overall) wired into `insureops_agent_eval` (`rag_up -> run_agent_eval -> rag_down` `ALL_DONE`), and the FastAPI + Endorsement Folio HITL Databricks App (`app.yaml`, `.databricksignore`, `resources/underwriting_app.app.yml`, `src/app/app.py`, `src/app/static/*`: OBO routes `/hitl/quarantine`, `/hitl/policy/{policy_id}`, `/hitl/history`, `/hitl/portfolio`, `/hitl/decision`, and `/api/invocations`, verified live on `insureops-uw-ampabha`, MLflow trace `tr-74c3c5aec0ac45becc37a3914f3a448a` in experiment `847764683484745`, compute verified `STOPPED`, and `0` active **AI Search** endpoints). Milestone 6 and Milestone 7 deliverables remain `Planned` until built incrementally.

## 1. Architecture overview (M1 to M5 live, M6 to M7 planned)

The v2 architecture builds four core Databricks capabilities:

1. **Lakeflow Medallion ingestion (`Complete [M2]`):** Ingest commercial policy submissions, out-of-order endorsements/cancellations (`dp.create_auto_cdc_flow` in dual `SCD Type 1` active + `SCD Type 2` history targets), and Statement of Values (SOV) schedules from Unity Catalog Volumes via Auto Loader and `pyspark.pipelines` with `@dp.expect_all_or_drop` / `@dp.expect_all` data-quality rules and published `sdp_event_log` telemetry.
2. **AI SQL extraction and decimal reconciliation (`Complete [M3]`):** Run `run_medallion_pipeline` and `extract_documents` in parallel (`performance_target`: `PERFORMANCE_OPTIMIZED` in `dev`, `STANDARD` in `prod`), scan `/loss_runs` and `/broker_emails` subfolders directly via `READ_FILES`, parse Loss Run PDFs (`ai_parse_document` v2.0, `ai_extract` v2.1 with `instructions`, confidence scores, and citations) into Variant-shredded `bronze_raw_files`, incrementally sync `bronze_extracted_claims` via atomic `_delete_flag` `MERGE` (`source_modified_at` as `extracted_at`), classify broker emails (`ai_classify` v2.1 with label descriptions, `instructions`, and `confidence_score` evolved via `MERGE WITH SCHEMA EVOLUTION`), reconcile `paid + reserve == incurred` in `DECIMAL(12, 2)` via zero-pip base `environment_version: "5"` (`reconcile_claims.py`) with single-pass `VALID`-only windows and no-op-guarded `MERGE` into `silver_claims`, and materialize `v_effective_claims` (timestamp-guarded reviews) and `gold_underwriting_summary`.
3. **LLM evaluation, retrieval, and interactive OBO HITL App (`Complete [M4 to M5]`):** Pre-compute incremental `1024`-d guideline embeddings (`02_prep_rag_chunks.sql`), expose PII-stripped Unity Catalog SQL UDTFs (`01_uc_agent_tools.sql`), benchmark Databricks-hosted `Llama 3.3 70B` vs `Claude Haiku 5.5` on `/serving-endpoints`, enforce pre-egress PII redaction and `$1,000,000.00` bind refusal in a traced LangGraph `ResponsesAgent` (`underwriting_agent.py`), gate quality in `evaluate_agent.py` via `insureops_agent_eval` (`ALL_DONE` **AI Search** teardown), and host the FastAPI + accessible Vanilla HTML/CSS/JS HITL Databricks App (`src/app/app.py`, `src/app/static/*`) forwarding caller `x-forwarded-access-token` OBO credentials (`sql`, `model-serving`), pure ASGI security headers + Trusted Types CSP, worker-thread SSE streaming, and atomic conditional `MERGE` (`422` math/non-negative checks and `409 Conflict` deduplication) into `silver_claim_reviews`.
4. **Governance, semantic BI, and observability (`Planned [M6 to M7]`):** Protect PII (`insured_ssn`, `broker_email`) and EU/US row scopes via Unity Catalog governance UDFs/policies, define governed KPIs in a YAML `1.1` Metric View (`mv_underwriting_kpis`), build an AI/BI Lakeview dashboard and Genie benchmark suite, and expose pipeline health (`sdp_event_log`) and SLA views.

## 2. Target tech stack (November 2026 baseline)

- Platform and compute: Azure Databricks, Unity Catalog, Serverless SQL Warehouse (`2X-Small PRO`), Serverless Jobs (`environment_version: "5"`), Lakeflow Spark Declarative Pipelines (`pyspark.pipelines`).
- Runtime and packaging: Python `3.12`, Eclipse Temurin JDK `17`, `uv` (`pyproject.toml` + `uv.lock`), PySpark `4.x`, Pydantic `2.x`.
- Generative AI and evaluation: `openai` (OpenAI-compatible client pointed exclusively at Databricks `/serving-endpoints` for both `Claude Haiku 5.5` and `Llama 3.3 70B`, avoiding transitive `databricks-connect` collisions), LangGraph, MLflow 3 (`@mlflow.trace`, `mlflow.genai.evaluate`).
- Hosting, BI, and DevOps: Databricks Apps (`FastAPI` with OBO `user_api_scopes`), Unity Catalog Metric Views (`1.1`), AI/BI Lakeview Dashboards, AI/BI Genie, Databricks Asset Bundles (DABs), GitHub Actions (`ruff`, `pytest`, guarded `databricks bundle validate --strict`).

## 3. Current vs. planned repository layout

Repository files currently on disk at Milestone 5:

```text
insureops-lakehouse/
├── .github/
│   ├── workflows/deploy_bundle.yml       # Python 3.12, Temurin JDK 17, and uv CI workflow
│   ├── dependabot.yml                    # Weekly uv and GitHub Actions dependency updates
│   └── pull_request_template.md          # Lint, test, bundle, and catalog-isolation PR checklist
├── .databricksignore                     # Excludes local caches, samples, tests, and docs from Databricks App sync
├── .gitattributes                        # LF line endings across source/docs (CRLF for *.ps1)
├── .gitignore
├── .python-version                       # Pinned Python 3.12 version for uv and local tooling
├── README.md
├── app.yaml                              # Databricks Apps uv entrypoint, valueFrom resource bindings, and OBO env
├── databricks.yml                        # Cleaned v2 bundle config, dynamic_version wheel build, sync exclusions, and targets
├── pyproject.toml                        # Python 3.12 core deps (incl. fastapi, uvicorn), [dev], and [connect] conflict
├── uv.lock                               # Locked dependency graph for reproducible local, CI, and App installs
├── resources/                            # DABs YAML configs (schemas/volumes, SDP, data + eval jobs, HITL App active; M6 gated)
│   ├── schemas_and_volumes.yml
│   ├── medallion_pipeline.pipeline.yml
│   ├── insureops_orchestrator.job.yml
│   ├── agent_eval.job.yml
│   ├── underwriting_app.app.yml
│   └── underwriting_dashboard.dashboard.yml
├── data/
│   ├── generate_samples.py               # Deterministic seed=42 CSV, fpdf2 PDF, email, and guideline generator
│   ├── golden/
│   │   └── eval_set.json                 # 15 curated golden cases for LLM benchmark and MLflow 3 agent evaluation
│   └── samples/README.md                 # Sample fixture volume upload guide
├── docs/
│   ├── ARCHITECTURE_ADR.md
│   └── DATA_DICTIONARY.md
├── scripts/
│   ├── deploy_sql.py                     # Safe ${var} template renderer, $$ splitter, and SQL polling runner
│   ├── probe_workspace.py                # Pre-flight capability probe (warehouse, endpoints, AI SQL, catalogs)
│   ├── rag_lifecycle.py                  # Ephemeral STORAGE_OPTIMIZED AI Search (Vector Search) CLI (up/status/sync/down)
│   └── upload_samples.py                 # Subdirectory uploader to /Volumes/{catalog}/{schema}/{volume}
├── src/
│   ├── agents/
│   │   ├── __init__.py
│   │   ├── evaluate_agent.py             # MLflow 3 genai.evaluate() gate (live EVAL-07, skip N+1 trace check, mixed guard, >= 0.85)
│   │   ├── llm_benchmark.py              # Parallel Llama 3.3 70B vs. Claude Haiku 5.5 (cache_control) adapter + PII redaction
│   │   └── underwriting_agent.py         # Stateless LangGraph ResponsesAgent (OBO ContextVar, TTL NumPy/HYBRID RAG, streaming PII buffer)
│   ├── app/
│   │   ├── __init__.py
│   │   ├── app.py                        # FastAPI OBO server (/hitl/* read+write routes, pure ASGI headers, SSE, 409 MERGE)
│   │   └── static/
│   │       ├── fonts/                    # Self-hosted Albert Sans, Spectral, and Fira Code WOFF2 assets (CSP font-src 'self')
│   │       ├── shared/workbench_core.js  # Shared API/SSE helpers, accessible validation, tab focus, top-layer toast controller
│   │       ├── index.html                # Endorsement Folio bilateral workbench (spine queue, click-to-expand Gold Book, <dialog>)
│   │       ├── styles.css                # French Ashstone & Dark Oxford Spine contrast tokens, :user-invalid, top-layer popovers
│   │       └── app.js                    # Zero-innerHTML DOM builder, IME-safe SSE streaming, fault callouts, dynamic Copilot chips
│   ├── common/
│   │   ├── __init__.py
│   │   ├── databricks_sql.py             # Shared Databricks Statement Execution polling, cancellation, and chunk pagination
│   │   └── financials.py                 # Shared DECIMAL(12, 2) scalar and Spark 4.3 ANSI Column money helpers
│   ├── jobs/
│   │   ├── __init__.py
│   │   ├── python/
│   │   │   ├── __init__.py
│   │   │   └── reconcile_claims.py       # Deterministic DECIMAL(12, 2) reconciliation, SCD1/SCD2 binders, and VALID-only windows
│   │   └── sql/
│   │       ├── 01_extract_documents.sql  # Single-pass AI SQL PDF extraction (v2.0/v2.1) and broker email classification
│   │       ├── 02_prep_rag_chunks.sql    # Incremental ai_prep_search v2.0 + retrieve/embed hash + 1024-d vectors (CDF=true)
│   │       └── 03_build_gold_summary.sql # silver_claim_reviews DDL, v_effective_claims view, and Gold summary CTAS
│   ├── pipelines/
│   │   ├── __init__.py
│   │   ├── sdp_medallion.py              # Serverless Lakeflow SDP Bronze-to-Silver pipeline and Auto CDC SCD1/SCD2
│   │   └── transforms.py                 # Pure PySpark 4.3 ANSI CSV cleaners and shared expectation rule dicts
│   └── setup/
│       └── sql/
│           └── 01_uc_agent_tools.sql     # Parameterized UC UDTFs + M5 v_effective_claims/silver_claim_reviews OBO grants
└── tests/
    ├── conftest.py                       # Strict offline local[1] PySpark 4.x fixture
    ├── test_agent.py                     # Offline M4 eval set, benchmark adapter, AI Search lifecycle, agent, and SQL tests (57 cases)
    ├── test_claim_reconciliation.py      # Offline M3 extraction, reconciliation, SCD2 binder, window, and Gold SQL tests (8 cases)
    ├── test_environment.py               # Python 3.12, databricks-connect isolation, uv core deps, and Decimal smoke tests (11 cases)
    ├── test_financials.py                # Offline scalar and Spark 4.3 ANSI DECIMAL(12, 2) tests (98 cases)
    ├── test_hitl_app.py                  # Offline M5 FastAPI OBO, SSE, 422/409 MERGE, CSP/Fetch Metadata, and static tests (18 cases)
    ├── test_m1_scripts.py                # Operator script, sample determinism, and Volume upload tests (24 cases)
    └── test_sdp_transforms.py            # Offline SDP cleaner, expectation, and AST contract tests (5 cases)
```

Remaining modules will be added incrementally across Milestones 6 and 7: `src/setup/sql/` (`02_uc_abac_governance.sql`, `03_metric_views.sql`) and `src/bi/` (`M6`), and `04_observability.sql`, `docs/ENABLEMENT_AND_BI_GUIDE.md`, plus `docs/reference_sql/enterprise_finops_reference.sql` (`M7`).

## 4. Environment setup and CLI reference

### Local environment setup (Python 3.12 and JDK 17)

Local unit tests require Python `3.12` (matching Databricks Serverless Compute `3.12.3`) and Eclipse Temurin JDK `17` (`java -version`). Dependencies are pinned in `pyproject.toml` and `uv.lock`:

```powershell
# 1. Sync locked Python 3.12 virtual environment and local Spark test/lint tooling
uv sync --locked --extra dev

# 2. Verify linting, formatting, and unit tests
uv run ruff check .
uv run ruff format --check .
uv run pytest tests/ -v
```

### Databricks Asset Bundles commands

Verify workspace prerequisites (create `insureops_dev` on Default Storage in Catalog Explorer UI or pass `--storage-root`), validate and deploy schema/volume assets via DABs, and generate/upload synthetic fixtures:

```powershell
# Authenticate interactively with dev profile
databricks auth login --profile dev

# Probe dev workspace capabilities (add --skip-sql to avoid waking a stopped SQL warehouse)
uv run --no-sync python -m scripts.probe_workspace --profile dev --catalog insureops_dev --schema underwriting

# Validate bundle config strictly for dev
databricks bundle validate --strict -t dev --profile dev

# Deploy underwriting schema, volume, SDP pipeline, and M3 orchestrator workflow to dev
databricks bundle deploy -t dev --profile dev

# Run the full 5-task Medallion + AI SQL + reconciliation + Gold + RAG workflow on dev
databricks bundle run insureops_data_pipeline -t dev --profile dev

# Generate local seeded samples and upload subdirectories to the Volume
uv run --no-sync python -Wd -m data.generate_samples
uv run --no-sync python -m scripts.upload_samples --profile dev --catalog insureops_dev --schema underwriting --volume raw_landing

# Deploy UC agent tools, run open vs. closed LLM benchmark, and run MLflow 3 agent eval (zero idle AI Search)
uv run --no-sync python -m scripts.deploy_sql --file src/setup/sql/01_uc_agent_tools.sql --catalog insureops_dev --schema underwriting --profile dev
uv run --no-sync python -m src.agents.llm_benchmark --profile dev
uv run --no-sync python -m src.agents.evaluate_agent --no-vector-search --profile dev
uv run --no-sync python -m scripts.rag_lifecycle --action status --catalog insureops_dev --schema underwriting --profile dev

# Deploy and start the OBO HITL Databricks App, verify live, then immediately stop compute
databricks bundle deploy -t dev --profile dev
databricks bundle run insureops_hitl_app -t dev --profile dev
databricks apps stop insureops-uw-ampabha --profile dev
databricks apps get insureops-uw-ampabha --profile dev --output json
```

Always confirm job schedules in `dev` remain `PAUSED` (`pause_status: PAUSED`) and stop optional paid compute endpoints or apps immediately after interactive verification.
