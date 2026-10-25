# InsureOps Lakehouse

> **A Production-Grade Databricks Lakehouse Template**: Medallion Architecture, Agentic Unstructured Extraction, Unity Catalog Governance & Self-Service Analytics.

---

## 1. Project Overview & Architecture

The **InsureOps Lakehouse** is an end-to-end data platform engineered for commercial underwriting operations. It demonstrates production patterns across the modern Databricks stack:

```
┌─────────────────────────────────────────────────────────────────────────────────────────────────┐
│                                INSUREOPS LAKEHOUSE ARCHITECTURE                                 │
├───────────────────────┬─────────────────────────┬───────────────────────┬───────────────────────┤
│ 1. Medallion Ingestion│ 2. Agentic Extraction   │ 3. Governance & Tools │ 4. Self-Service BI    │
│    • Auto Loader      │    • ai_parse_document  │    • Row Filters      │    • UC Metric Views  │
│    • Lakeflow DLT     │    • ai_query + VARIANT │    • Column Masks     │    • AI/BI Lakeview   │
│    • Liquid Cluster   │    • Math Quarantine    │    • ABAC Tags        │    • AI/BI Genie      │
│    • Quality Gates    │    • mlflow.genai.eval  │    • SQL Agent Tools  │    • Power BI / Tab   │
└───────────────────────┴─────────────────────────┴───────────────────────┴───────────────────────┘
```

---

## 2. Tech Stack & Standards (October 2026)

- **Platform**: Databricks Lakehouse, Delta Lake, Unity Catalog
- **Data Pipelines**: PySpark 4, Spark SQL, Lakeflow Declarative Pipelines (`pyspark.pipelines`), Auto Loader (`cloudFiles`)
- **Agentic & GenAI**: Databricks Model Serving, AI Gateway, MLflow 3 (`mlflow.genai.evaluate`), Mosaic AI Agent Framework (`ResponsesAgent`, `databricks-langchain`, `UCFunctionToolkit`)
- **Governance**: Unity Catalog dynamic Row Filters, Column Masks, ABAC tags, Volume storage
- **Self-Service Analytics**: Databricks SQL, Unity Catalog Metric Views (YAML v1.1), AI/BI Lakeview Dashboards, AI/BI Genie
- **DevOps & FinOps**: Databricks Asset Bundles (DABs), GitHub Actions CI/CD, `uv`, `pytest`, `ruff`, System Tables (`system.lakeflow`, `system.billing`)

---

## 3. Repository Directory Structure

```text
insureops-lakehouse/
├── .github/workflows/
│   └── deploy_bundle.yml            # CI/CD: Ruff linting, Pytest, DABs validation and prod deployment
├── databricks.yml                   # Root DABs configuration (targets: dev, prod)
├── pyproject.toml                   # Python package & dependencies (uv, MLflow 3, PySpark 4)
├── resources/                       # Modular DAB resource declarations
│   ├── schemas_and_volumes.yml      # Declarative Unity Catalog schema & Volume setup
│   ├── medallion_pipeline.pipeline.yml # Lakeflow Declarative Pipeline resource (serverless: true)
│   ├── insureops_orchestrator.job.yml  # Databricks Workflows multi-task DAG
│   ├── model_serving.endpoint.yml   # AI Gateway / Model Serving endpoint configuration
│   └── underwriting_dashboard.dashboard.yml # AI/BI Lakeview dashboard deployment
├── src/                             # Application source code skeleton
│   ├── utils/
│   │   └── transforms.py            # Layer 1: PySpark data cleansing, currency loops & window functions
│   ├── pipelines/
│   │   ├── bronze_silver_ingestion.py # Layer 2: Lakeflow Declarative Pipeline (@dp.table, Auto Loader)
│   │   └── gold_underwriting_views.sql # Layer 2: Gold Materialized Views (pure SQL aggregations)
│   ├── extraction/
│   │   ├── document_parser.sql      # Layer 4: ai_parse_document v2.0 + ai_classify + ai_query into VARIANT
│   │   └── math_validator.py        # Layer 4: PySpark Paid + Reserve == Incurred check & HITL quarantine
│   ├── agents/
│   │   ├── uc_agent_tools.sql       # Layer 5: Governed Unity Catalog SQL functions for agent lookup
│   │   ├── underwriting_agent.py    # Layer 5: Mosaic AI ResponsesAgent + UCFunctionToolkit + @mlflow.trace
│   │   └── evaluate_agent.py        # Layer 5: MLflow 3 mlflow.genai.evaluate() benchmark harness
│   ├── governance/
│   │   └── uc_security_and_abac.sql # Cross-Cutting: Row Filters, Column Masks, ABAC tags & grants
│   └── analytics/
│       ├── gold_metric_views.sql    # Layer 6: Unity Catalog Metric Views (WITH METRICS LANGUAGE YAML v1.1)
│       ├── underwriting_dashboard.lvdash.json # Layer 6: AI/BI Lakeview Dashboard definition
│       ├── genie_benchmarks.json    # Layer 6: 25 verified Q&A SQL benchmark pairs for AI/BI Genie
│       └── system_observability.sql # Layer 3: system.lakeflow & system.billing FinOps monitoring queries
├── data/
│   └── samples/README.md            # Placement guide for sample Loss Runs, SOVs & policy CSVs
├── tests/
│   ├── conftest.py                  # Pytest fixtures (SparkSession / Databricks Connect)
│   └── test_transforms.py           # Unit tests for PySpark transforms
└── docs/
    ├── DATA_DICTIONARY.md           # Self-service business data dictionary & KPI catalog
    ├── ARCHITECTURE_ADR.md          # ADRs: Open vs Closed LLMs, VARIANT shredding & Liquid Clustering
    └── databricks_learning_plan_and_resources_report.md # Master 30-45 day Databricks learning blueprint
```

---

## 4. Getting Started

### Local Environment Setup with `uv`:
```bash
# Install dependencies in a virtual environment
uv venv
uv pip install -e ".[dev]"

# Run code checks
ruff check src tests
pytest tests/
```

### Databricks Asset Bundle (DAB) Commands:
```bash
# Authenticate with Databricks
databricks auth login

# Validate bundle configuration for development
databricks bundle validate -t dev

# Deploy to development workspace
databricks bundle deploy -t dev

# Run the orchestrated multi-task workflow
databricks bundle run insureops_orchestrator -t dev
```
