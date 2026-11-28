# Insurance Underwriting & Claims Lakehouse

[![Azure Databricks](https://img.shields.io/badge/Azure_Databricks-Lakehouse-FF3621?logo=databricks&logoColor=white)](databricks.yml)
[![Apache Spark](https://img.shields.io/badge/PySpark-4.0_%7C_SDP-E25A1C?logo=apachespark&logoColor=white)](src/pipelines/sdp_medallion.py)
[![Delta Lake](https://img.shields.io/badge/Delta_Lake-VARIANT_%7C_CDF-00ADD4)](src/pipelines/sdp_medallion.py)
[![Unity Catalog](https://img.shields.io/badge/Unity_Catalog-ABAC_%7C_Metric_Views-059669?logo=databricks&logoColor=white)](src/setup/sql/02_uc_abac_governance.sql)
[![Python 3.12](https://img.shields.io/badge/Python-3.12-3776AB?logo=python&logoColor=white)](pyproject.toml)
[![MLflow 3](https://img.shields.io/badge/MLflow_3-Tracing_%7C_Eval-0194E2?logo=mlflow&logoColor=white)](src/agents/evaluate_agent.py)
[![LangGraph](https://img.shields.io/badge/LangGraph-Agentic_RAG-1C3C3C?logo=langchain&logoColor=white)](src/agents/underwriting_agent.py)
[![FastAPI](https://img.shields.io/badge/FastAPI-OBO_HITL_App-009688?logo=fastapi&logoColor=white)](src/app/app.py)

This repository implements an end-to-end commercial underwriting and claims platform on Azure Databricks. It automates data intake from broker CSVs, emails, and carrier Loss Run PDFs, quarantines arithmetic or OCR anomalies for human underwriter review, and enforces policy-limit and privacy guardrails across AI chat and BI reporting at `$0/hr` idle cost.

## What it does

- **Ingest and clean policy feeds:** Lakeflow Spark Declarative Pipelines (SDP) stream commercial policies and Statement of Values (SOV) property schedules from Unity Catalog Volumes, dropping invalid money strings and maintaining active (`SCD Type 1`) and PII-free historical (`SCD Type 2`) Silver tables.
- **Extract PDFs and reconcile claims:** Databricks AI SQL (`ai_parse_document` v2.0 and `ai_extract` v2.1) parses multi-layout Loss Run PDFs into Delta `VARIANT` columns, while PySpark (`DECIMAL(12, 2)`) checks `paid + reserve == incurred` within `$0.01`, flags OCR confidence below `0.85`, and routes exceptions to quarantine without dropping claims on cancelled policies.
- **Human review and constrained AI Copilot:** A FastAPI Databricks App ("Endorsement Folio") passes caller On-Behalf-Of-User (OBO) credentials to merge Human-in-the-Loop (HITL) overrides into `silver_claim_reviews` (`422` math checks, `409 Conflict` duplicate guard) while a stateless LangGraph agent pairs Retrieval-Augmented Generation (RAG) guidance with PII redaction and a hard `$1,000,000` policy-limit bind refusal.
- **Governed BI and self-service SQL:** Unity Catalog Attribute-Based Access Control (ABAC) redacts SSNs and broker emails and restricts non-admin analysts to `EU-*` rows across SQL Editor, YAML `1.1` Metric Views, Lakeview dashboards, and AI/BI Genie Agents, alongside `$0`-ingest pipeline health and SLA views.

Namespace map: `insureops-lakehouse` (repo and Databricks Asset Bundles / DABs) -> `${catalog}.${schema}` (`insureops_dev.underwriting` in `dev`, `insureops.underwriting` in `prod`) -> `insureops_hitl_app` bundle resource (`Endorsement Folio` UI).

## Interactive architecture, screenshots, and SQL workbench

Open the [`docs/site/`](docs/site/index.html) bundle locally (`python -m http.server 8782 --directory docs/site`) or view it live on GitHub Pages ([Hub](https://aarya-pabha.github.io/insureops-lakehouse/) | [Route-Tracing System Map](https://aarya-pabha.github.io/insureops-lakehouse/architecture/) | [DuckDB-WASM SQL Explorer](https://aarya-pabha.github.io/insureops-lakehouse/explorer/) | [Guided Story Walkthrough](https://aarya-pabha.github.io/insureops-lakehouse/story/)) deployed by [`.github/workflows/pages.yml`](.github/workflows/pages.yml). Static captures render directly below on GitHub.

<a href="https://aarya-pabha.github.io/insureops-lakehouse/architecture/">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="docs/site/assets/topology-dark.svg" />
    <source media="(prefers-color-scheme: light)" srcset="docs/site/assets/topology.svg" />
    <img alt="End-to-end Azure Databricks Lakehouse topology diagram" src="docs/site/assets/topology.svg" />
  </picture>
</a>

### Endorsement Folio HITL workbench and Copilot

![Endorsement Folio HITL Workbench showing CLM-9004 reconciliation mismatch and Copilot bind-authority refusal](docs/site/assets/hitl_workbench.png)

Reviewers inspect `CLM-9004` (`$5,000.00` variance mismatch), the `$1M` frontline policy-limit meter, and inline endorsement controls while testing a `$1,500,000` bind refusal in the Copilot panel.

### Gold underwriting policy book

![Gold Underwriting Policy Book preserving cancelled policy POL-1011 run-off loss with separate EUR and USD books](docs/site/assets/hitl_gold_book.png)

Cancelled policy `POL-1011` (`€10,000.00` run-off loss from `CLM-9008`) stays visible via `FULL OUTER JOIN` in `gold_underwriting_summary`, with `EUR` and `USD` rollups separated.

### In-browser DuckDB-WASM SQL explorer (`$0/hr` client compute)

[![DuckDB-WASM SQL Explorer ($0/hr Client Compute)](docs/site/assets/duckdb_sql_explorer.png)](https://aarya-pabha.github.io/insureops-lakehouse/explorer/)

| Browser SQL preset | Architectural guarantee tested |
| :--- | :--- |
| Cancelled-Policy Recovery | `FULL OUTER JOIN` in `gold_underwriting_summary` preserves `CLM-9008` (`€10,000.00`) on deleted `POL-1011` |
| Single-Writer HITL Override | Joins `silver_claims` (`QUARANTINED`) and `silver_claim_reviews` (`MERGE`) -> `CLM-9004` `OVERRIDDEN` (`15,000.00`) with ISO dates |
| `DECIMAL(12,2)` Reconciliation Audit | Flags `paid + reserve - incurred` math variance (`CLM-9004`), low-confidence PDFs (`CLM-9003`), negative paid (`CLM-9009`), and unknown binder IDs (`CLM-9010`) |
| Multi-Currency Loss Ratios | Mirrors YAML `1.1` Metric View (`mv_underwriting_kpis`) where `EU-DE` holds both `USD` (`POL-1001`) and `EUR` (`POL-1006`, `POL-1011`) policies |
| Unity Catalog ABAC Simulation | Queries `v_uc_abac_eu_analyst` with `mask_pii` redaction and `EU-%` row filtering across all `6` active EU policies |

## Engineering trade-offs

Detailed alternatives and failure modes live in [Architecture Decision Records (ADR 001 to ADR 006)](docs/ARCHITECTURE_ADR.md).

| Decision area | Chosen approach | Rejected alternative | Rationale and failure mode avoided |
| :--- | :--- | :--- | :--- |
| Ingestion and CDC | Lakeflow SDP + `dp.create_auto_cdc_flow` (SCD1 + PII-free SCD2) | Custom batch `MERGE` notebooks | Native `@dp.expect_all_or_drop`, `_rescued_data`, and Unity Catalog `sdp_event_log` metrics without custom audit plumbing. |
| Claims consistency | Single-writer `silver_claims` + `silver_claim_reviews` joined via `LEFT JOIN` in `v_effective_claims` and `FULL OUTER JOIN` in `gold_underwriting_summary` | Dual writers on `silver_claims` or `LEFT JOIN` from active policies | Prevents Delta `ConcurrentAppendException` collisions and keeps approved claims on cancelled policies (`POL-1011`) out of blind spots. |
| LLM routing and packaging | `Llama 3.3 70B` (`response_format`) vs. `Claude Haiku 5.5` (`tools` + `cache_control`) via `openai` SDK on `/serving-endpoints` | `databricks-langchain` / `databricks-openai` wrappers | Claude 5.5 rejects `response_format` with HTTP `400`, and wrapper packages pull `databricks-connect` and break local PySpark `4.x` tests. |
| Vector retrieval and cost | Ephemeral `STORAGE_OPTIMIZED` Mosaic AI Vector Search (`up -> eval -> down` `ALL_DONE`) + `$0/hr` Delta cosine fallback | Always-on Vector Search endpoint | Keeps idle vector billing at `$0/hr` (`0` active endpoints) while keeping App chat responsive. |
| App auth and proxy safety | Databricks Apps FastAPI forwarding OBO `x-forwarded-access-token` in a `ContextVar` + conditional `MERGE` (`422` / `409 Conflict`) | Ambient Service Principal credentials | Enforces caller ABAC policies per request and keeps tokens out of MLflow traces (`ConfigDict(extra="forbid")`, `Sec-Fetch-Site` + `Vary`, Trusted Types CSP, `openapi_url=None` in OBO mode). |
| Transactional state | Delta conditional `MERGE` on `silver_claim_reviews` | Managed Postgres (Lakebase) | Avoids a separate OLTP database for low-volume HITL endorsements while keeping zero-lag SQL joins with `gold_underwriting_summary`. |

## Benchmarks, evaluations, and security controls

| Category | Check or metric | Result and scope |
| :--- | :--- | :--- |
| Open vs. closed extraction | `Llama 3.3 70B` vs. `Claude Haiku 5.5` (`src/agents/llm_benchmark.py`) | `15/15` golden JSON validity and field exact match (`n=15`, `data/golden/eval_set.json`); `$0.006239` / `10,383` prompt tokens (Llama) vs. `$0.030053` / `18,808` prompt tokens (Claude), with ephemeral prompt caching (`cache_read_input_tokens=1138` on case 1) |
| MLflow 3 GenAI gate | `mlflow.genai.evaluate()` (`Correctness`, `Safety`, `RetrievalGroundedness`, `Guidelines`, PII/policy `@scorer`) | `0.9867` overall with ephemeral Mosaic AI Vector Search (`0.9333` correctness, `1.0` safety/groundedness/policy); `0.9733` overall on `$0/hr` Delta cosine fallback (`15/15` cases, `0` active endpoints) |
| AI/BI Genie parity | Canonical SQL result-set equivalence (`scripts/deploy_genie.py`) | `10/10` (`100.00%`) against `data/golden/genie_eval_questions.json` (`mv_underwriting_kpis` + `v_effective_claims`) |
| Data contracts and recovery | Spark `4.3` ANSI `DECIMAL(12,2)` parity, `confidence_score >= 0.85` gate, `FULL OUTER JOIN`, `$1M` bind cap | Low-confidence `ai_extract` rows (`CLM-9003`), negative paid salvage (`CLM-9009`), variance mismatches (`CLM-9004`), and unknown policies (`CLM-9010`) quarantine automatically; duplicate overrides return `409 Conflict` |
| Supply chain and secrets | `osv-scanner` (`uv.lock`), `gitleaks v8.30.1` (Git history), Ruff `"S"` + OWASP `LLM01-10:2026` / `ASI01-10` + `NIST AI 600-1` | `0` OSV CVEs in `uv.lock`; `0` secret leaks across history and site assets; CI gates on Ruff (`"S"` included), offline Pytest suite, `osv-scanner`, and `databricks bundle validate --strict` |
| Idle cost verification | `scripts/rag_lifecycle.py --action status --assert-zero-endpoints` and PAUSED `dev` schedules | `0` active endpoints (`endpoint_state: "ABSENT"`, `$0/hr` idle Vector Search) |

## Quickstart (local offline verification)

Requires Python `3.12`, [`uv`](https://docs.astral.sh/uv/), and Eclipse Temurin JDK `17` (`java -version`). Unit tests, Spark ANSI checks, and FastAPI security tests run locally against synthetic fixtures with no cloud credentials:

```powershell
# 1. Sync locked Python 3.12 virtual environment and local Spark test/lint tooling
uv sync --locked --extra dev

# 2. Verify linting (including Bandit S security rules) and formatting
uv run ruff check . && uv run ruff format --check .

# 3. Run the full offline PySpark, SQL contract, FastAPI, and agent test suite
uv run pytest tests/ -v
```

## Architecture details, repository layout, and CLI reference

<details>
<summary>System flow diagram and module walkthrough</summary>

```mermaid
---
config:
  theme: base
  themeVariables:
    primaryColor: "#ffffff"
    primaryTextColor: "#111827"
    primaryBorderColor: "#077f9c"
    lineColor: "#059669"
    secondaryColor: "#f8fafc"
    tertiaryColor: "#f4f5f7"
  flowchart:
    curve: linear
---
flowchart LR
  subgraph Landing["UC Volume Landing"]
    CSV["CSVs (Policies, SOVs)"]
    DOCS["PDFs & Broker Emails"]
  end
  subgraph Medallion["Lakeflow SDP & AI SQL"]
    BRONZE["Bronze + _rescued_data + Variant Shredding"]
    SILVER["Silver (Auto CDC SCD1/SCD2 + DECIMAL(12,2) Quarantine)"]
    GOLD["v_effective_claims -> Gold (FULL OUTER JOIN)"]
  end
  subgraph AI["GenAI & Guardrails"]
    BENCH["Llama 3.3 70B vs Claude Haiku 5.5 + MLflow 3 Eval"]
    AGENT["Stateless LangGraph ResponsesAgent (2 UC UDTFs + PII Scrub)"]
    APP["Databricks Apps FastAPI HITL (OBO + Conditional MERGE)"]
  end
  subgraph BI["Governance & Self-Service"]
    ABAC["UC ABAC Masking & EU Row Filter"]
    SERVE["Metric Views (1.1), Lakeview Dashboard, Genie Agent"]
  end
  CSV --> BRONZE --> SILVER --> GOLD
  DOCS --> BRONZE
  SILVER <-->|"Single-Writer Reviews (422/409)"| APP
  GOLD --> ABAC --> SERVE
  SILVER --> AGENT --> BENCH
  AGENT <--> APP
```

1. **Lakeflow Medallion ingestion (`src/pipelines/`):** Streams Unity Catalog Volumes (`/Volumes/{catalog}/{schema}/raw_landing`) via Auto Loader (`cloudFiles` with `_rescued_data`) and `pyspark.pipelines` (`dp.table`, `dp.temporary_view`, `dp.create_auto_cdc_flow`). Writes policy feeds and out-of-order endorsements/cancellations into SCD Type 1 (`silver_policy_submissions`, 9 active policies) and PII-excluding SCD Type 2 (`silver_policy_history`, 15 versioned rows) alongside Total Insured Value (TIV) schedules (`silver_sov_assets`, 18 rows), storing expectation metrics in `${catalog}.${schema}.sdp_event_log`.
2. **AI SQL extraction and monetary reconciliation (`src/jobs/` & `src/common/`):** Runs `run_medallion_pipeline` and `extract_documents` in parallel, parses Loss Run PDFs (`ai_parse_document` v2.0, `ai_extract` v2.1 with `instructions`, confidence scores, and citations) into Variant-shredded `bronze_raw_files`, syncs `bronze_extracted_claims` (`_delete_flag` `MERGE`), and classifies broker emails (`ai_classify` v2.1 via `MERGE WITH SCHEMA EVOLUTION`). Deterministic PySpark job `reconcile_claims.py` executes on base Serverless compute (`environment_version: "5"`), importing `src.common` from the synced workspace root, checking `paid + reserve == incurred` within `$0.01`, computing single-pass `VALID`-only windows, and updating `silver_claims`, `v_effective_claims`, and liquid-clustered `gold_underwriting_summary` (`CLUSTER BY (region, policy_year)`).
3. **LLM evaluation, hybrid RAG, and OBO HITL App (`src/agents/` & `src/app/`):** Embeds markdown underwriting manuals (`1024`-d `databricks-gte-large-en`, `02_prep_rag_chunks.sql`, Change Data Feed enabled) with incremental hash caching; exposes two read-only parameterized Unity Catalog User-Defined Table Functions (`get_policy_claims`, `get_quarantine_queue`); benchmarks `Llama 3.3 70B` vs. `Claude Haiku 5.5` (`llm_benchmark.py`); enforces pre-egress `redact_pii`, MLflow span scrubbing (`redact_span_pii`), and `$1,000,000.00` policy-limit bind refusal inside a stateless 3-node LangGraph `ResponsesAgent` (`underwriting_agent.py`); gates deployment via `evaluate_agent.py` (`>= 0.85` + `ALL_DONE` Vector Search teardown); and serves the FastAPI Endorsement Folio UI forwarding caller OBO credentials (`sql`, `model-serving`), ASGI Fetch Metadata + Trusted Types CSP, worker-threadpool SSE streaming (`_sse_sync_stream()`), and conditional `MERGE` (`422` / `409 Conflict`).
4. **Governance and semantic BI (`src/setup/sql/02_*`, `03_*`, `src/bi/`):** Applies schema-scoped ABAC masking (`mask_pii`) and row filtering (`filter_eu_region`) in `02_uc_abac_governance.sql`, defines native `EUR`/`USD` KPIs in YAML `1.1` Metric View `mv_underwriting_kpis` (`03_metric_views.sql`), deploys `underwriting_dashboard.lvdash.json` (`InsureOps Underwriting & Claims Executive Dashboard`), and validates natural-language parity on `InsureOps Underwriting & Claims Genie` (`scripts/deploy_genie.py`).
5. **Zero-ingest observability, FinOps, and enablement (`src/setup/sql/04_*` & `docs/`):** Exposes `$0`-ingest views (`v_pipeline_health`, `v_governance_tag_coverage`, `v_hitl_sla_aging`), keeps Account-Admin billing reference SQL isolated in [`docs/reference_sql/enterprise_finops_reference.sql`](docs/reference_sql/enterprise_finops_reference.sql), and documents schemas and BI enablement in [`docs/DATA_DICTIONARY.md`](docs/DATA_DICTIONARY.md) and [`docs/ENABLEMENT_AND_BI_GUIDE.md`](docs/ENABLEMENT_AND_BI_GUIDE.md).

</details>

<details>
<summary>Repository layout</summary>

```text
insureops-lakehouse/
├── .github/
│   ├── workflows/
│   │   ├── deploy_bundle.yml             # Ruff (+S), Pytest, OSV-Scanner (uv.lock), & strict DABs CI
│   │   └── pages.yml                     # Node 24 Pages workflow publishing docs/site/_site only
│   ├── dependabot.yml                    # Weekly uv and GitHub Actions dependency updates
│   └── pull_request_template.md          # Lint, test, bundle, and catalog-isolation PR checklist
├── .databricksignore                     # Excludes local caches, samples, tests, and docs from App sync
├── .gitattributes                        # LF line endings across source/docs (CRLF for *.ps1)
├── .gitignore
├── .python-version                       # Pinned Python 3.12 version for uv and local tooling
├── README.md
├── app.yaml                              # Databricks Apps uv entrypoint, valueFrom bindings, OBO env, & /health probe
├── databricks.yml                        # Databricks Asset Bundles (DABs, Declarative Automation Bundles) config
├── pyproject.toml                        # Python 3.12 core deps, Ruff S rules, [dev], and [connect] conflict
├── uv.lock                               # SHA-hashed lockfile for reproducible local, CI, and App installs
├── resources/                            # DABs YAML configs (schemas/volumes, SDP, jobs, HITL App, dashboard)
│   ├── schemas_and_volumes.yml
│   ├── medallion_pipeline.pipeline.yml
│   ├── insureops_orchestrator.job.yml
│   ├── agent_eval.job.yml
│   ├── experiments.yml
│   ├── underwriting_app.app.yml
│   └── underwriting_dashboard.dashboard.yml
├── data/
│   ├── generate_samples.py               # Deterministic seed=42 CSV, fpdf2 PDF, email, and guideline generator
│   ├── golden/
│   │   ├── eval_set.json                 # 15 curated golden cases for LLM benchmark and MLflow 3 agent evaluation
│   │   └── genie_eval_questions.json     # 10 parameterized golden Genie benchmark questions (<= 20 cap)
│   └── samples/README.md                 # Sample fixture volume upload guide
├── docs/
│   ├── site/                             # Public static GitHub Pages bundle (Archify Light Hub, Explorer, Story)
│   │   ├── index.html                    # Landing hub linking interactive map, SQL workbench, and captures
│   │   ├── architecture/index.html       # Interactive route-tracing architecture map
│   │   ├── explorer/index.html           # Client-side DuckDB-WASM SQL playground over seeded Silver & Gold datasets
│   │   ├── story/index.html              # Animated architecture story walkthrough
│   │   └── assets/
│   │       ├── topology.svg              # Archify Light 5-layer lakehouse architecture diagram
│   │       ├── topology-dark.svg         # Archify Dark variant selected automatically on GitHub Dark Mode
│   │       ├── hitl_workbench.png        # Endorsement Folio HITL dossier & Copilot refusal capture
│   │       ├── hitl_gold_book.png        # Gold Policy Book cancelled-policy recovery & EUR/USD isolation capture
│   │       └── duckdb_sql_explorer.png   # DuckDB-WASM SQL Explorer browser capture
│   ├── ARCHITECTURE_ADR.md               # ADR 001 to ADR 006 (LLM routing, AI SQL, FinOps, ABAC/BI, OWASP/NIST)
│   ├── DATA_DICTIONARY.md                # Silver/Gold schemas, columns, UDTFs, and governance tags
│   ├── ENABLEMENT_AND_BI_GUIDE.md        # Persona quickstart, MEASURE() SQL, HITL workflow, and cost-hygiene runbook
│   └── reference_sql/
│       └── enterprise_finops_reference.sql # Isolated Account-Admin system.billing & job_run_timeline reference SQL
├── scripts/
│   ├── deploy_genie.py                   # Genie Space v2 template validator, deployer, and multiset benchmark CLI
│   ├── deploy_sql.py                     # Safe ${var} template renderer, $$ splitter, and SQL polling runner
│   ├── probe_workspace.py                # Pre-flight capability probe (warehouse, endpoints, AI SQL, catalogs)
│   ├── rag_lifecycle.py                  # Ephemeral STORAGE_OPTIMIZED Mosaic AI Vector Search CLI
│   └── upload_samples.py                 # Subdirectory uploader to /Volumes/{catalog}/{schema}/{volume}
├── src/
│   ├── agents/
│   │   ├── __init__.py
│   │   ├── evaluate_agent.py             # MLflow 3 genai.evaluate() gate (live EVAL-07, mixed fallback guard, >= 0.85)
│   │   ├── llm_benchmark.py              # Parallel Llama 3.3 70B vs. Claude Haiku 5.5 (cache_control) + PII redaction
│   │   └── underwriting_agent.py         # Stateless 3-node LangGraph ResponsesAgent (OBO ContextVar, NumPy/HYBRID RAG)
│   ├── app/
│   │   ├── __init__.py
│   │   ├── app.py                        # FastAPI OBO server (/hitl/* routes, ASGI Fetch Metadata + Vary + CSP, 409 MERGE)
│   │   └── static/
│   │       ├── fonts/                    # Self-hosted Albert Sans, Spectral, and Fira Code WOFF2 fonts
│   │       ├── shared/workbench_core.js  # Shared API/SSE helpers, accessible validation, tab focus, top-layer toasts
│   │       ├── index.html                # Endorsement Folio bilateral workbench
│   │       ├── styles.css                # French Ashstone & Dark Oxford Spine contrast tokens
│   │       └── app.js                    # Zero-innerHTML DOM builder, IME-safe SSE streaming, dynamic Copilot chips
│   ├── bi/
│   │   ├── genie_space_template.json     # Parameterized Genie Agent v2 template (sorted arrays, 32-hex IDs)
│   │   └── underwriting_dashboard.lvdash.json # Portable AI/BI Lakeview dashboard (bare tables, ds_kpis + ds_quarantine)
│   ├── common/
│   │   ├── __init__.py
│   │   ├── databricks_sql.py             # Shared Databricks Statement Execution polling, cancellation, and pagination
│   │   └── financials.py                 # Shared DECIMAL(12, 2) scalar and Spark 4.3 ANSI Column money helpers
│   ├── jobs/
│   │   ├── __init__.py
│   │   ├── python/
│   │   │   ├── __init__.py
│   │   │   └── reconcile_claims.py       # Deterministic DECIMAL(12, 2) reconciliation, SCD1/SCD2 binders, windows
│   │   └── sql/
│   │       ├── 01_extract_documents.sql  # Single-pass AI SQL PDF extraction (v2.0/v2.1) and broker email classification
│   │       ├── 02_prep_rag_chunks.sql    # Incremental ai_prep_search v2.0 + hash cache + 1024-d vectors (CDF=true)
│   │       └── 03_build_gold_summary.sql # silver_claim_reviews DDL, v_effective_claims view, and Gold summary CTAS
│   ├── pipelines/
│   │   ├── __init__.py
│   │   ├── sdp_medallion.py              # Serverless Lakeflow SDP Bronze-to-Silver pipeline and Auto CDC SCD1/SCD2
│   │   └── transforms.py                 # Pure PySpark 4.3 ANSI CSV cleaners and shared expectation rule dicts
│   └── setup/
│       └── sql/
│           ├── 01_uc_agent_tools.sql     # Parameterized UC UDTFs + v_effective_claims/silver_claim_reviews OBO grants
│           ├── 02_uc_abac_governance.sql # Governed tags, deterministic UDFs (mask_pii, filter_eu_region), ABAC policies
│           ├── 03_metric_views.sql       # YAML 1.1 Metric View mv_underwriting_kpis + account users SELECT grant
│           └── 04_observability.sql      # $0-ingest v_pipeline_health, v_governance_tag_coverage, and v_hitl_sla_aging
└── tests/
    ├── conftest.py                       # Strict offline local[1] PySpark 4.x fixture
    ├── test_agent.py                     # Offline eval set, benchmark adapter, AI Search lifecycle, agent, and SQL tests
    ├── test_claim_reconciliation.py      # Offline extraction, reconciliation, SCD2 binder, window, and Gold SQL tests
    ├── test_environment.py               # Python 3.12, databricks-connect isolation, uv core deps, and Decimal smoke tests
    ├── test_financials.py                # Offline scalar and Spark 4.3 ANSI DECIMAL(12, 2) tests
    ├── test_hitl_app.py                  # Offline FastAPI OBO, SSE, 422/409 MERGE, extra="forbid", OpenAPI, and CSP tests
    ├── test_m1_scripts.py                # Operator script, sample determinism, and Volume upload tests
    ├── test_m6_governance_and_bi.py      # Offline ABAC, Metric View YAML, Lakeview portability, and Genie v2 tests
    ├── test_m7_observability.py          # Offline observability SQL, FinOps isolation, and PySpark boundary tests
    └── test_sdp_transforms.py            # Offline SDP cleaner, expectation, and AST contract tests
```

</details>

<details>
<summary>Azure Databricks deployment and operations CLI reference</summary>

Prerequisites: create `insureops_dev` on Default Storage in Catalog Explorer UI (or pass `--storage-root`), keep `pause_status: PAUSED` under `dev`, and substitute your workspace's resolved `<app-name>` (defaults to `insureops-uw-${workspace.current_user.domain_friendly_name}` in `databricks.yml`), `<admin-principal>`, and `<space-id>` (or `--ephemeral`).

```powershell
# Authenticate interactively with dev profile
databricks auth login --profile dev

# Probe dev workspace capabilities (add --skip-sql to avoid waking a stopped SQL warehouse)
uv run --no-sync python -m scripts.probe_workspace --profile dev --catalog insureops_dev --schema underwriting

# Validate bundle config strictly for dev and deploy assets
databricks bundle validate --strict -t dev --profile dev
databricks bundle deploy -t dev --profile dev

# Generate local seeded samples and upload subdirectories to the UC Volume
uv run --no-sync python -Wd -m data.generate_samples
uv run --no-sync python -m scripts.upload_samples --profile dev --catalog insureops_dev --schema underwriting --volume raw_landing

# Run the full 5-task Medallion + AI SQL + reconciliation + Gold + RAG workflow on dev
databricks bundle run insureops_data_pipeline -t dev --profile dev

# Deploy UC agent tools, run open vs. closed LLM benchmark, and run MLflow 3 agent eval (zero idle AI Search)
uv run --no-sync python -m scripts.deploy_sql --file src/setup/sql/01_uc_agent_tools.sql --catalog insureops_dev --schema underwriting --profile dev
uv run --no-sync python -m src.agents.llm_benchmark --profile dev
uv run --no-sync python -m src.agents.evaluate_agent --no-vector-search --profile dev
uv run --no-sync python -m scripts.rag_lifecycle --action status --catalog insureops_dev --schema underwriting --profile dev --assert-zero-endpoints

# Deploy and start the OBO HITL Databricks App, verify live, then immediately stop compute
databricks bundle deploy -t dev --profile dev
databricks bundle run insureops_hitl_app -t dev --profile dev
databricks apps stop <app-name> --profile dev
databricks apps get <app-name> --profile dev --output json

# Deploy UC ABAC governance, YAML 1.1 Metric View, observability views, and evaluate Genie Agent v2 (>= 85% gate)
uv run --no-sync python -m scripts.deploy_sql --file src/setup/sql/02_uc_abac_governance.sql --catalog insureops_dev --schema underwriting --admin-principal <admin-principal> --profile dev
uv run --no-sync python -m scripts.deploy_sql --file src/setup/sql/03_metric_views.sql --catalog insureops_dev --schema underwriting --profile dev
uv run --no-sync python -m scripts.deploy_sql --file src/setup/sql/04_observability.sql --catalog insureops_dev --schema underwriting --profile dev
uv run --no-sync python -m scripts.deploy_genie --space-id <space-id> --catalog insureops_dev --schema underwriting --profile dev --min-accuracy 0.85
```

</details>
