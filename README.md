# InsureOps Lakehouse

Commercial underwriting data engineering and generative AI platform built on Azure Databricks, currently being rebuilt cleanly on branch `feat/insureops-v2` across incremental learning milestones.

## Repository status (Milestone 1 Complete)

Legacy starter stubs from initial commit `c5d8777` are removed on `feat/insureops-v2`, and Milestone 1 foundations are live and tested: Python `3.12` packaging (`pyproject.toml`, `uv.lock`, `.python-version`, `fpdf2` in `[dev]`), LF line-ending hygiene (`.gitattributes`), GitHub CI templates (`.github/workflows/deploy_bundle.yml`), offline PySpark `4.3` ANSI tests (`tests/conftest.py`, `tests/test_environment.py`, `tests/test_financials.py`, `tests/test_m1_scripts.py`), workspace capability probing and SQL tooling (`scripts/probe_workspace.py`, `scripts/deploy_sql.py`, `scripts/upload_samples.py`), shared `DECIMAL(12, 2)` parsing (`src/common/financials.py`), seeded synthetic fixtures (`data/generate_samples.py`), DABs Volume provisioning (`insureops_dev.underwriting.raw_landing` with `19` uploaded files), and verified Unity Catalog `CREATE GOVERNED TAG` + `CREATE POLICY` privileges on `insureops_dev`. Milestone 2 through Milestone 7 deliverables below remain `Planned` until built incrementally.

## 1. Planned architecture overview

The v2 architecture targets four core Databricks capabilities:

1. **Lakeflow Medallion ingestion (`Planned [M2]`):** Ingest commercial policy submissions, out-of-order endorsements/cancellations (`Auto CDC`, `SCD Type 1`), and Statement of Values (SOV) schedules from Unity Catalog Volumes into Delta tables via `pyspark.pipelines`.
2. **AI SQL extraction and decimal reconciliation (`Planned [M3]`):** Parse Loss Run PDFs (`ai_parse_document` v2.0, `ai_extract` v2.1 with confidence scores and citations), classify broker emails (`ai_classify`), reconcile `paid + reserve == incurred` in `DECIMAL(12, 2)`, and route discrepancies or low-confidence rows to quarantine.
3. **LLM evaluation, retrieval, and HITL workflow (`Planned [M4 to M5]`):** Benchmark Azure Databricks-hosted `Llama 3.3 70B` vs `Claude Haiku 5.5` on `/serving-endpoints` in MLflow 3 across a 15-case golden dataset, retrieve underwriting guidelines via Delta embeddings and on-demand `STORAGE_OPTIMIZED` Vector Search, trace executions with `@mlflow.trace`, and resolve quarantined claims via a single-writer HITL Databricks App (`silver_claim_reviews`).
4. **Governance, semantic BI, and observability (`Planned [M6 to M7]`):** Protect PII (`insured_ssn`, `broker_email`) and EU/US row scopes via Unity Catalog governance UDFs/policies, define governed KPIs in a YAML `1.1` Metric View (`mv_underwriting_kpis`), build an AI/BI Lakeview dashboard and Genie benchmark suite, and expose pipeline health (`sdp_event_log`) and SLA views.

## 2. Target tech stack (November 2026 baseline)

- Platform and compute: Azure Databricks, Unity Catalog, Serverless SQL Warehouse (`2X-Small PRO`), Serverless Jobs (`environment_version: "5"`), Lakeflow Spark Declarative Pipelines (`pyspark.pipelines`).
- Runtime and packaging: Python `3.12`, Eclipse Temurin JDK `17`, `uv` (`pyproject.toml` + `uv.lock`), PySpark `4.x`, Pydantic `2.x`.
- Generative AI and evaluation: `openai` / `langchain-openai` (OpenAI-compatible client pointed exclusively at Databricks `/serving-endpoints` for both `Claude Haiku 5.5` and `Llama 3.3 70B`, avoiding transitive `databricks-connect` collisions), LangGraph, MLflow 3 (`@mlflow.trace`, `mlflow.genai.evaluate`).
- Hosting, BI, and DevOps: Databricks Apps (`FastAPI` with OBO `user_api_scopes`), Unity Catalog Metric Views (`1.1`), AI/BI Lakeview Dashboards, AI/BI Genie, Databricks Asset Bundles (DABs), GitHub Actions (`ruff`, `pytest`, guarded `databricks bundle validate --strict`).

## 3. Current vs. planned repository layout

Repository files currently on disk at Milestone 1:

```text
insureops-lakehouse/
├── .github/
│   ├── workflows/deploy_bundle.yml       # Python 3.12, Temurin JDK 17, and uv CI workflow
│   ├── dependabot.yml                    # Weekly uv and GitHub Actions dependency updates
│   └── pull_request_template.md          # Lint, test, bundle, and catalog-isolation PR checklist
├── .gitattributes                        # LF line endings across source/docs (CRLF for *.ps1)
├── .gitignore
├── .python-version                       # Pinned Python 3.12 version for uv and local tooling
├── README.md
├── databricks.yml                        # Cleaned v2 bundle config, wheel build, sync exclusions, and targets
├── pyproject.toml                        # Python 3.12 deps (openai/langchain-openai, fpdf2 in [dev], [connect] conflict)
├── uv.lock                               # Locked dependency graph for reproducible local, CI, and App installs
├── resources/                            # Cleaned DABs YAML configs (schemas/volumes active; M2+ gated in databricks.yml)
│   ├── schemas_and_volumes.yml
│   ├── medallion_pipeline.pipeline.yml
│   ├── insureops_orchestrator.job.yml
│   └── underwriting_dashboard.dashboard.yml
├── data/
│   ├── generate_samples.py               # Deterministic seed=42 CSV, fpdf2 PDF, email, and guideline generator
│   └── samples/README.md                 # Sample fixture volume upload guide
├── docs/
│   ├── ARCHITECTURE_ADR.md
│   └── DATA_DICTIONARY.md
├── scripts/
│   ├── deploy_sql.py                     # Safe ${var} template renderer, $$ splitter, and SQL polling runner
│   ├── probe_workspace.py                # Pre-flight capability probe (warehouse, endpoints, AI SQL, catalogs)
│   └── upload_samples.py                 # Subdirectory uploader to /Volumes/{catalog}/{schema}/{volume}
├── src/
│   └── common/
│       ├── __init__.py
│       └── financials.py                 # Shared DECIMAL(12, 2) scalar and Spark 4.3 ANSI Column money helpers
└── tests/
    ├── conftest.py                       # Strict offline local[1] PySpark 4.x fixture
    ├── test_environment.py               # Python 3.12, databricks-connect isolation, and Decimal smoke tests
    ├── test_financials.py                # Offline scalar and Spark 4.3 ANSI DECIMAL(12, 2) tests (83 cases)
    └── test_m1_scripts.py                # Operator script, sample determinism, and Volume upload tests (23 cases)
```

Remaining modules will be added incrementally across Milestones 2 through 7: `src/pipelines/` (`M2`), `src/jobs/` (`M3`), `src/agents/` and `data/golden/` (`M4`), `src/app/` plus `app.yaml` (`M5`), `src/setup/sql/` (`02_uc_abac_governance.sql`, `03_metric_views.sql`) and `src/bi/` (`M6`), and `04_observability.sql`, `docs/ENABLEMENT_AND_BI_GUIDE.md`, plus `docs/reference_sql/enterprise_finops_reference.sql` (`M7`).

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

# Deploy underwriting schema and raw_landing volume to dev (M1+)
databricks bundle deploy -t dev --profile dev

# Generate local seeded samples and upload subdirectories to the Volume
uv run --no-sync python -Wd -m data.generate_samples
uv run --no-sync python -m scripts.upload_samples --profile dev --catalog insureops_dev --schema underwriting --volume raw_landing
```

Always confirm job schedules in `dev` remain `PAUSED` (`pause_status: PAUSED`) and stop optional paid compute endpoints or apps immediately after interactive verification.
