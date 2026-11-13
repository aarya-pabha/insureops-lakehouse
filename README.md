# InsureOps Lakehouse

Commercial underwriting data engineering and generative AI platform built on Azure Databricks, currently being rebuilt cleanly on branch `feat/insureops-v2` across incremental learning milestones.

## Repository status (Pre-Milestone 1)

Legacy starter stubs from initial commit `c5d8777` have been removed on `feat/insureops-v2`. Pre-Milestone 1 Python `3.12` packaging (`pyproject.toml`, `uv.lock`, `.python-version`, with `fpdf2` in `[dev]`), LF line-ending rules (`.gitattributes`), GitHub CI and templates (`.github/workflows/deploy_bundle.yml`, `.github/dependabot.yml`, `.github/pull_request_template.md`), local PySpark fixture and smoke tests (`tests/conftest.py`, `tests/test_environment.py`), and DABs configuration cleanup (`databricks.yml`, `resources/*.yml`) are already updated and verified at Pre-Milestone 1. Application modules under `src/` and Milestone 1 through Milestone 7 deliverables below remain `Planned` until built incrementally.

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

Repository files currently on disk at Pre-Milestone 1:

```text
insureops-lakehouse/
├── .github/
│   ├── workflows/deploy_bundle.yml       # Python 3.12, Temurin JDK 17, and uv CI workflow (verified Pre-M1)
│   ├── dependabot.yml                    # Weekly uv and GitHub Actions dependency updates (verified Pre-M1)
│   └── pull_request_template.md          # Lint, test, bundle, and catalog-isolation PR checklist (verified Pre-M1)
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
├── data/samples/README.md                # Sample fixture volume upload guide
├── docs/
│   ├── ARCHITECTURE_ADR.md
│   └── DATA_DICTIONARY.md
├── src/                                  # Package placeholders (implemented across M1 to M7)
└── tests/
    ├── conftest.py                       # Strict offline local[1] PySpark 4.x fixture (verified Pre-M1)
    └── test_environment.py               # Python 3.12, databricks-connect isolation, and Decimal smoke tests
```

Planned implementation directories will be populated incrementally across Milestones 1 through 7: `src/common/` and `scripts/` (`M1`), `src/pipelines/` (`M2`), `src/jobs/` (`M3`), `src/agents/` and `data/golden/` (`M4`), `src/app/` plus `app.yaml` (`M5`), `src/setup/sql/` (`02_uc_abac_governance.sql`, `03_metric_views.sql`) and `src/bi/` (`M6`), and `04_observability.sql`, `docs/ENABLEMENT_AND_BI_GUIDE.md`, plus `docs/reference_sql/enterprise_finops_reference.sql` (`M7`).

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

Validate and deploy Unity Catalog schemas, volumes, and milestone-gated pipelines/jobs via DABs:

```powershell
# Authenticate interactively with dev profile
databricks auth login --profile dev

# Validate bundle config strictly for dev
databricks bundle validate --strict -t dev --profile dev

# Deploy catalog/schema/volume assets to dev (M1+)
databricks bundle deploy -t dev --profile dev
```

Always confirm job schedules in `dev` remain `PAUSED` (`pause_status: PAUSED`) and stop optional paid compute endpoints or apps immediately after interactive verification.
