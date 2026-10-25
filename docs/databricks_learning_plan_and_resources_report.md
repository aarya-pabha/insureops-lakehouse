# Databricks Mastery Blueprint (v3.2): SQL-to-PySpark Fast-Track, Course Audit & Progressive Project Guide
## Engineered for the Next EU Data Analytics Developer Role (Medallion Lakehouse, Agentic Processing, DABs & AI/BI Genie)

---

### Executive Summary & v3.2 Strategic Adjustments

This updated master plan incorporates a rigorous audit of commercial and official Databricks courses tailored specifically for a learner who **already has a solid understanding of SQL, is newer to PySpark, and has 1 to 1.5 months (30 to 45 days)** to become production-ready for the **Next EU Data Analytics Developer** role.

```
┌─────────────────────────────────────────────────────────────────────────────────────────┐
│                           NEXT EU HYBRID JOB SPECIFICATION                              │
├───────────────────────┬───────────────────────┬───────────────────┬─────────────────────┤
│ 1. Medallion Pipelines│ 2. Agentic Processing │ 3. Self-Service BI│ 4. DevOps & FinOps  │
│    (PySpark / SQL /   │    (LLMs / Extraction /│    (Genie / Metric│    (DABs / Git /    │
│     Lakeflow DLT)     │     MLflow / Serving) │     Views / DBSQL)│     System Tables)  │
└───────────────────────┴───────────────────────┴───────────────────┴─────────────────────┘
```

> [!IMPORTANT]
> **Core Architectural Shifts in This v3.2 Plan**:
> 1. **Course Audit & Elimination of Waste**: No single course covers 100% of this hybrid role. We eliminate bulky 20+ hour courses like Ramesh Retnasamy's (which gets stuck in Azure ADLS storage mounts and repeats basic SQL concepts) and replace them with a lean **SQL-to-PySpark Fast-Bridge** paired with Derar Alhussein's exam-aligned courses and two short, free official Databricks Academy plug-ins.
> 2. **Leveraging SQL as a Superpower**: In Databricks, Spark SQL and PySpark DataFrames compile to the **exact same Catalyst execution plan**. We implement a **Hybrid Architecture**: write Bronze/Silver ingestion, programmatic loops, and `pytest` unit tests in **PySpark**, while leveraging your strong **SQL** skills for Gold analytical materialized views, `ai_query()` document extraction, Unity Catalog tools, System Tables, and AI/BI Genie Spaces.
> 3. **Progressive Weekly Project Build**: Eliminates the "build the capstone at the very end" anti-pattern. You build the **`insureops-lakehouse`** project layer-by-layer at the end of each week, directly applying that week's coursework.
> 4. **Modern 2026 Data Types (`VARIANT`)**: Incorporates the General Availability of the **`VARIANT` data type and Variant Shredding** for semi-structured Loss Runs and Statements of Values (SOVs), delivering up to 30x faster query reads than raw JSON strings.
> 5. **October 2026 MLflow 3 & Unity Catalog Standards**: Uses **MLflow 3 (`mlflow.genai.evaluate`)**, `@mlflow.trace`, `ResponsesAgent`, and official **Unity Catalog Metric Views (`WITH METRICS LANGUAGE YAML version 1.1`)**.

---

## 1. Course Audit: What Every Course Covers (and What It Misses)

```mermaid
flowchart TD
    JD["Next EU Job Description Requirements"]
    
    subgraph DE["Pillar 1: Data Engineering (45%)"]
        DE_Req["Medallion, PySpark, Lakeflow DLT, Auto Loader, UC Governance"]
    end
    
    subgraph GenAI["Pillar 2: Agentic & GenAI (35%)"]
        GenAI_Req["Loss Runs/SOVs, Open vs Closed LLMs, Tool Calling, MLflow, Eval"]
    end
    
    subgraph BI["Pillar 3: Analytics & DevOps (20%)"]
        BI_Req["AI/BI Genie, Gold Metric Views, DABs CI/CD, System Tables Health/Cost"]
    end
    
    JD --> DE
    JD --> GenAI
    JD --> BI
    
    DerarDE["Derar Alhussein: DE Associate (Udemy)"] -.->|Covers 85%| DE
    DerarGenAI["Derar Alhussein: GenAI Associate (Udemy)"] -.->|Covers 85%| GenAI
    AcademyPlug["Databricks Academy (DABs 3489 + Genie)"] -.->|Covers 90%| BI
    Bridge["SQL-to-PySpark Bridge + GitHub Repos"] -.->|Fills Remaining Gaps| JD
```

### Detailed Course-by-Course Evaluation

| Course & Instructor | Platform & Hours | What It Covers from Your JD | What It MISSES from Your JD | Verdict for Your Profile |
| :--- | :--- | :--- | :--- | :--- |
| **Databricks Certified Data Engineer Associate**<br>*(Derar Alhussein)* | Udemy<br>~11 hours | • Lakehouse Architecture & Delta Lake ACID<br>• Ingestion via Auto Loader (`cloudFiles`)<br>• Lakeflow Declarative Pipelines (DLT)<br>• Unity Catalog 3-level namespace & Volumes | • Shallow on PySpark DataFrame coding from scratch<br>• Shallow on DABs CI/CD (only high-level)<br>• **0% coverage** of GenAI, LLMs, Loss Runs extraction, MLflow, or AI/BI Genie | **Essential Core (DE)**<br>Take this for rapid, exam-aligned platform mastery. |
| **Azure Databricks & Spark for Data Engineers**<br>*(Ramesh Retnasamy)* | Udemy<br>~22 hours | • Deep PySpark transformations from scratch<br>• Formula 1 multi-hop project | • **Azure Storage Mount Trap**: Heavily coupled to Azure ADLS Gen2 (`abfss://` and `dbutils.fs.mount`). Notebooks break on Databricks Free Edition.<br>• Explains basic SQL concepts you already know.<br>• **0% GenAI, DABs, or Genie**. | **Skip (Replaced by Fast-Bridge)**<br>Watching 22 hrs will stall your 1–1.5 month timeline. |
| **Databricks Certified Generative AI Engineer Associate**<br>*(Derar Alhussein)* | Udemy<br>~9 hours | • Open-weight (Llama) vs. Closed-weight (Claude/GPT) trade-offs<br>• Vector Search & RAG<br>• Mosaic AI Agent Framework & Tool Calling<br>• MLflow Tracing & `mlflow.evaluate`<br>• AI Gateway Guardrails | • Focuses on conversational RAG/chatbots rather than **batch ETL extraction** of unstructured documents (Loss Runs/SOVs) into Delta tables.<br>• **0% Lakeflow, DABs, or Genie**. | **Essential Core (AI)**<br>Covers the entire agentic & model-serving pillar of your JD. |
| **Automated Deployment with Databricks Asset Bundles**<br>*(Databricks Academy Course 3489)* | Academy<br>~3 hours (Free) | • `databricks.yml` configuration<br>• Environment isolation (`dev` vs `prod`)<br>• Bundle CLI validation & GitHub Actions CI/CD | • Only covers deployment; assumes you already have pipeline code. | **Mandatory Plug-In**<br>Fills the DABs & CI/CD requirement cleanly. |
| **Building Reliable Conversational Agents with Genie**<br>*(Databricks Academy)* | Academy<br>~4 hours (Free) | • AI/BI Genie Space setup & knowledge store<br>• Table/column comments, synonyms, PK/FK<br>• Trusted SQL query examples & benchmarks | • Assumes underlying Gold tables already exist in Unity Catalog. | **Mandatory Plug-In**<br>Fills the AI/BI Genie self-service requirement. |

---

## 2. The SQL-to-PySpark Fast-Bridge (For Strong SQL Developers)

Because you already understand SQL query logic (joins, window functions, aggregations), you do not need weeks of Python basics. PySpark and Spark SQL compile to the **exact same Catalyst Optimizer DAG**.

### Phase 1: 1-to-1 Syntax Mapping Cheat Sheet

```
┌─────────────────────────────────┬────────────────────────────────────────────────────────┐
│ SQL Syntax                      │ PySpark DataFrame API Equivalent                       │
├─────────────────────────────────┼────────────────────────────────────────────────────────┤
│ SELECT col1, col2               │ df.select("col1", "col2")                              │
│ WHERE col1 > 10 AND col2 = 'A'  │ df.filter((F.col("col1") > 10) & (F.col("col2") == 'A')│
│ col1 AS new_name                │ F.col("col1").alias("new_name")                        │
│ CASE WHEN ... THEN ... ELSE     │ F.when(condition, val).otherwise(default_val)          │
│ JOIN ON t1.id = t2.id           │ df1.join(df2, df1["id"] == df2["id"], "inner")         │
│ GROUP BY col1 HAVING count > 1  │ df.groupBy("col1").count().filter(F.col("count") > 1)  │
│ ROW_NUMBER() OVER(PARTITION BY  │ Window.partitionBy("dept").orderBy(F.col("salary").desc│
│   dept ORDER BY salary DESC)    │ F.row_number().over(window_spec)                       │
│ CAST(col1 AS INT)               │ F.col("col1").cast("int")                              │
│ IS NULL / IS NOT NULL           │ F.col("col1").isNull() / F.col("col1").isNotNull()     │
└─────────────────────────────────┴────────────────────────────────────────────────────────┘
```

### Phase 2: The 4 Superpowers Where PySpark Beats SQL
In your daily work and in the project, only switch from SQL to PySpark when you need one of these four superpowers:

#### 1. Programmatic Looping Over Columns (DRY Principle)
Instead of typing 40 lines of SQL to clean trailing whitespace or format currency, do it in 4 lines of PySpark:
```python
currency_cols = ["paid_amount", "reserve_amount", "incurred_amount"]
for c in currency_cols:
    df = df.withColumn(c, F.regexp_replace(F.col(c), "[$,]", "").cast("decimal(12,2)"))
```

#### 2. Unnesting Nested JSON Arrays from LLM Extractions
When `ai_query()` outputs a JSON array of claim rows, PySpark easily explodes and unpacks them into tabular rows:
```python
claims_df = (
    raw_df
    .withColumn("claims_array", F.from_json(F.col("extracted_json"), claims_schema))
    .select(F.col("policy_id"), F.explode("claims_array").alias("claim"))
    .select("policy_id", "claim.*")
)
```

#### 3. Declarative Lakeflow Pipelines Decorators
Lakeflow Declarative Pipelines (DLT) uses Python decorators to define incremental streams and inline quality gates:
```python
from pyspark import pipelines as dp

@dp.streaming_table(comment="Incremental Bronze streaming table")
@dp.expect_or_drop("valid_policy", "policy_number IS NOT NULL")
def bronze_policies():
    return spark.readStream.format("cloudFiles").load("/Volumes/catalog/schema/vol/")
```

#### 4. Modular Python Code for `pytest` Unit Testing in CI/CD
You cannot easily unit-test an ad-hoc 500-line SQL notebook in GitHub Actions. Wrapping logic in a pure PySpark function makes it testable:
```python
def reconcile_financials(df: DataFrame) -> DataFrame:
    return df.withColumn(
        "is_math_valid",
        (F.col("paid") + F.col("reserve") == F.col("incurred"))
    )

# Now easily tested with pytest in your local terminal or CI/CD runner!
```

---

## 3. Semi-Structured Data in 2026: The `VARIANT` Game-Changer

In Databricks Runtime 15.3+ (General Availability in 2026, fully supported on Databricks Free Edition), the **`VARIANT`** data type solves the classic dilemma of extracting messy insurance documents (Loss Runs and SOVs):

```mermaid
flowchart LR
    PDF["Unstructured PDF\n(Loss Run / SOV)"] --> AI["ai_query() with JSON Schema\nor ai_parse_document()"]
    AI --> ParseJSON["PARSE_JSON(json_str)"]
    ParseJSON --> VariantCol[("VARIANT Column\n(events_raw.payload)")]
    VariantCol --> Shredding["Automatic Variant Shredding\n(Predictive Optimization)"]
    Shredding --> FastQuery["Sub-second SQL Colon Queries\npayload:claims[0].incurred::DECIMAL"]
```

### Why This Matters for the Next EU Role:
- **No Schema Breakage**: Different insurance carriers format Loss Runs differently. Storing the raw LLM extraction in a `VARIANT` column means new fields never break Bronze or Silver ingestion.
- **Variant Shredding**: Databricks automatically identifies frequently queried JSON fields and extracts them into hidden Parquet sub-columns under the hood—delivering **up to 30x faster query reads** than querying raw JSON strings.
- **Natural Colon Syntax in SQL**:
  ```sql
  SELECT 
    policy_id,
    payload:carrier::STRING AS carrier_name,
    payload:summary.total_incurred::DECIMAL(12,2) AS total_incurred
  FROM silver_extracted_loss_runs
  WHERE payload:carrier::STRING = 'Zurich';
  ```

---

## 4. Progressive Weekly Project Architecture: `insureops-lakehouse`

Rather than cramming the project into the final week, build the project **layer-by-layer** at the end of each week.

```text
insureops-lakehouse/
├── .github/workflows/
│   └── deploy_bundle.yml            # Week 3: GitHub Actions CI/CD (lint, test, bundle deploy)
├── databricks.yml                   # Week 3: Declarative Automation Bundle config (targets: dev/prod)
├── pyproject.toml                   # Week 3: Python package & dependency spec (uv, MLflow 3, PySpark 4)
├── resources/                       # Week 3: Modular DAB resource declarations
│   ├── schemas_and_volumes.yml      # Declarative Unity Catalog schema & Volume setup
│   ├── medallion_pipeline.pipeline.yml # Lakeflow Declarative Pipeline resource (serverless: true)
│   ├── insureops_orchestrator.job.yml  # Databricks Workflows multi-task DAG (DLT -> Extraction -> Eval)
│   ├── model_serving.endpoint.yml   # AI Gateway / Model Serving endpoint config
│   └── underwriting_dashboard.dashboard.yml # AI/BI Lakeview dashboard deployment
├── src/
│   ├── utils/
│   │   └── transforms.py            # Week 1: PySpark data cleansing, currency regex & window functions
│   ├── pipelines/
│   │   ├── bronze_silver_ingestion.py # Week 2: Lakeflow Declarative Pipeline (@dp.table, Auto Loader, quarantine)
│   │   └── gold_underwriting_views.sql # Week 2: Gold Materialized Views (pure SQL aggregations)
│   ├── extraction/
│   │   ├── document_parser.sql      # Week 4: ai_parse_document v2.0 + ai_classify + ai_query into VARIANT
│   │   └── math_validator.py        # Week 4: PySpark Paid + Reserve == Incurred check & HITL quarantine routing
│   ├── agents/
│   │   ├── uc_agent_tools.sql       # Week 5: Governed Unity Catalog SQL functions for agent lookup
│   │   ├── underwriting_agent.py    # Week 5: Mosaic AI ResponsesAgent + UCFunctionToolkit + @mlflow.trace
│   │   └── evaluate_agent.py        # Week 5: MLflow 3 mlflow.genai.evaluate() benchmark harness
│   ├── governance/
│   │   └── uc_security_and_abac.sql # Cross-Cutting: Row Filters, Column Masks, ABAC tags & grants
│   └── analytics/
│       ├── gold_metric_views.sql    # Week 6: Unity Catalog Metric Views (WITH METRICS LANGUAGE YAML v1.1)
│       ├── underwriting_dashboard.lvdash.json # Week 6: AI/BI Lakeview Dashboard definition
│       ├── genie_benchmarks.json    # Week 6: 25 verified Q&A SQL benchmark pairs for AI/BI Genie
│       └── system_observability.sql # Week 3: system.lakeflow & system.billing FinOps monitoring queries
├── data/
│   └── samples/README.md            # Week 4: Placement guide for sample Loss Runs, SOVs & emails
├── tests/
│   ├── conftest.py                  # Week 3: Pytest fixtures (SparkSession / Databricks Connect)
│   └── test_transforms.py           # Week 3: Unit tests for PySpark transforms
└── docs/
    ├── DATA_DICTIONARY.md           # Week 6: Self-service business data dictionary & KPI catalog
    └── ARCHITECTURE_ADR.md          # Week 5: ADR on Open vs Closed LLMs, VARIANT shredding & clustering
```

---

## 5. Dual-Track Curriculum & Action Plan

### Pacing Matrix: 1-Month Sprint vs. 1.5-Month Track

| Module | Core Topic & Deliverable | 1.5-Month Track (6 Weeks)<br>*~14–16 hrs/week* | 1-Month Sprint (4 Weeks)<br>*~22–25 hrs/week* | Language Split in Project |
| :--- | :--- | :--- | :--- | :--- |
| **Module 1** | **Platform Core & SQL-to-PySpark Bridge**<br>*Deliverable: UC Catalog + PySpark `transforms.py`* | **Week 1** (Days 1–7) | **Days 1–5** | **70% PySpark / 30% SQL** |
| **Module 2** | **Medallion Ingestion & Lakeflow Declarative Pipelines**<br>*Deliverable: Auto Loader Bronze $\rightarrow$ Silver $\rightarrow$ Gold* | **Week 2** (Days 8–14) | **Days 6–10** | **50% PySpark / 50% SQL** |
| **Module 3** | **DevOps (DABs), Unit Testing & FinOps Observability**<br>*Deliverable: `databricks.yml` CI/CD + System Tables* | **Week 3** (Days 15–21) | **Days 11–15** | **40% Python / 60% SQL** |
| **Module 4** | **Unstructured Extraction (Loss Runs/SOVs) & Models**<br>*Deliverable: `ai_query()` + `VARIANT` + Math Quarantine* | **Week 4** (Days 22–28) | **Days 16–20** | **65% SQL / 35% PySpark** |
| **Module 5** | **Mosaic AI Agent Framework, MLflow & Evaluation**<br>*Deliverable: Tool-Calling Agent + `mlflow.genai.evaluate()`* | **Week 5** (Days 29–35) | **Days 21–25** | **50% SQL / 50% Python** |
| **Module 6** | **Self-Service Analytics, Metric Views & AI/BI Genie**<br>*Deliverable: Genie Space + Dashboard + Data Dictionary* | **Week 6** (Days 36–42) | **Days 26–30** | **90% SQL / 10% Docs** |

---

### Detailed Week-by-Week Breakdown

#### Week 1 (or Days 1–5): Foundation & The SQL-to-PySpark Fast-Bridge
- **Coursework to Complete**:
  - Read [BricksNotes: PySpark vs. Spark SQL](https://www.bricksnotes.com/pyspark-vs-sql) and [DataFrames Lesson](https://www.bricksnotes.com/lessons/dataframes) (~2 hrs).
  - Read *Learning Spark (2nd Ed.)* Chapters 3 & 4 (free PDF) (~2 hrs).
  - Watch Derar Alhussein *DE Associate* Sections 1–3 (Workspace, Compute, Delta Lake ACID, Time Travel, Liquid Clustering) (~4 hrs).
- **Project Work (Layer 1)**:
  - Sign in to **Databricks Free Edition** and create catalog `insureops`, schema `underwriting`, and Volume `raw_landing`.
  - Write `src/utils/transforms.py`: Create a PySpark function that reads sample policy CSVs from the Volume, standardizes date formats, cleans whitespace across all string columns using a Python loop, calculates driver loss frequency using `Window.partitionBy()`, and writes to Delta with `CLUSTER BY (policy_id)`.
  - Query and inspect the resulting Delta table using the **Databricks SQL Editor**.

#### Week 2 (or Days 6–10): Medallion Architecture & Lakeflow Declarative Pipelines
- **Coursework to Complete**:
  - Watch Derar Alhussein *DE Associate* Sections 4–6 (Auto Loader, Structured Streaming, Delta Live Tables/Lakeflow, Expectations, CDC `apply_changes`, Unity Catalog governance) (~6 hrs).
  - Inspect GitHub repo: [`databricks-solutions/lakeflow_framework`](https://github.com/databricks-solutions/lakeflow_framework) (~1 hr).
- **Project Work (Layer 2)**:
  - Write `src/pipelines/medallion_pipeline.py`:
    - **Bronze**: Use PySpark Auto Loader (`cloudFiles` with `_rescued_data`) as a `@dp.streaming_table`.
    - **Silver**: Write `@dp.streaming_table` with `@dp.expect_all()` data quality rules. Add quarantine logic to tag bad records.
    - **Gold**: Write your aggregated underwriting metrics in **pure SQL** (`CREATE OR REFRESH MATERIALIZED VIEW gold_underwriting_summary AS SELECT ...`) using window functions and aggregations.
  - Run and test the pipeline in the Lakeflow Pipelines UI.

#### Week 3 (or Days 11–15): DevOps (DABs), Unit Testing & System Tables Observability
- **Coursework to Complete**:
  - Complete Databricks Academy **Course 3489: Automated Deployment with Databricks Asset Bundles** (~3 hrs, Free).
  - Read [Marvelous MLOps: Getting Started with DABs](https://marvelousmlops.substack.com/p/getting-started-with-databricks-asset) (~1 hr).
- **Project Work (Layer 3)**:
  - Initialize bundle configuration in `databricks.yml` targeting `dev` and `prod`.
  - Write `tests/test_transforms.py`: Use `pytest` to test your `transforms.py` functions using small in-memory DataFrames (`spark.createDataFrame`).
  - Create `.github/workflows/deploy_bundle.yml` to run `pytest` and `databricks bundle validate` on pull requests.
  - Write `src/analytics/system_observability.sql`: Author queries against `system.lakeflow.job_run_timeline` and `system.billing.usage` to monitor failed runs and track 30-day DBU dollar spend.

#### Week 4 (or Days 16–20): Unstructured Extraction (Loss Runs & SOVs) & `VARIANT`
- **Coursework to Complete**:
  - Watch Derar Alhussein *GenAI Associate* Sections 1–3 (Foundation Models, Data Preparation for AI, Model Selection trade-offs) (~4 hrs).
  - Read [BricksNotes: Variant Data Type Explained](https://www.bricksnotes.com/blog/databricks-variant-data-type-explained) (~30 mins).
  - Inspect GitHub repo: [`SatyKrish/databricks-document-intelligence-agent`](https://github.com/SatyKrish/databricks-document-intelligence-agent) (~1 hr).
- **Project Work (Layer 4)**:
  - Upload mock insurance Loss Run PDFs and Statement of Values (SOV) spreadsheets into your UC Volume.
  - Write `src/extraction/document_parser.sql`: Use `ai_parse_document()` to extract text/tables, `ai_classify()` to distinguish document types, and `ai_query()` with a strict JSON schema (`responseFormat`) to extract policy metadata and claim rows.
  - Land the extraction into a Silver Delta table with a **`VARIANT` column** using `PARSE_JSON()`.
  - Write a PySpark verification step in `src/extraction/math_validator.py` that asserts `paid + reserve == incurred` and routes any discrepancy to a `human_review_queue` table.

#### Week 5 (or Days 21–25): Mosaic AI Agents, MLflow Tracing & Evaluation
- **Coursework to Complete**:
  - Watch Derar Alhussein *GenAI Associate* Sections 4–7 (RAG, Vector Search, Tool Calling, MLflow Tracing, MLflow Evaluation, Guardrails) (~5 hrs).
  - Read [AI on Databricks: The Brick Road to Production AI](https://medium.com/@AI-on-Databricks/the-brick-road-to-production-ai-an-agentic-guide-on-databricks-4f8a05ee9f6f) (~1 hr).
- **Project Work (Layer 5)**:
  - Author a governed SQL function in Unity Catalog (`src/agents/uc_agent_tools.sql`):
    ```sql
    CREATE OR REPLACE FUNCTION insureops.underwriting.lookup_claim_history(pol_id STRING)
    RETURNS TABLE ...
    ```
  - In `src/agents/underwriting_agent.py`, write a Python tool-calling agent using Databricks Model Serving and `databricks-langchain` (`UCFunctionToolkit` / `ResponsesAgent`) that invokes this SQL function to answer complex underwriting questions.
  - Add MLflow tracing via `@mlflow.trace`.
  - In `src/agents/evaluate_agent.py`, run **`mlflow.genai.evaluate()`** (MLflow 3 standard) with scorers (`RelevanceToQuery`, `Safety`, `ToolSelection`) against a 20-question test set to score groundedness and accuracy using an LLM-as-a-judge.

#### Week 6 (or Days 26–30): Self-Service Analytics, Metric Views & AI/BI Genie
- **Coursework to Complete**:
  - Complete Databricks Academy **"Building Reliable Conversational Agents with Genie"** (~4 hrs, Free).
  - Read [Databricks Documentation: Best Practices for AI/BI Genie Spaces](https://docs.databricks.com/en/genie/best-practices.html) (~1 hr).
- **Project Work (Layer 6)**:
  - In `src/analytics/gold_metric_views.sql`, create governed **Unity Catalog Metric Views** defining standard KPIs (*Loss Ratio*, *Incurred Claims Frequency*, *Total Insured Value*). Add ABAC governance tags using `has_tag()`.
  - Build an interactive **AI/BI Dashboard** with visual filters for underwriters.
  - Create an **AI/BI Genie Space**: Set up PK/FK constraints, write business descriptions, configure synonyms (e.g., *"TIV"* $\rightarrow$ `total_insured_value`), feed sample trusted SQL queries, and run the 25-question benchmark suite via the Benchmark API.
  - Write `docs/DATA_DICTIONARY.md` documenting table schemas, metric formulas, and sample business questions.

---

## 6. Copy-Pasteable Production Code Recipes

### Recipe 1: PySpark Lakeflow Ingestion with Auto Loader & Quarantine Routing
```python
from pyspark import pipelines as dp
import pyspark.sql.functions as F

# BRONZE: Incremental ingestion from Unity Catalog Volume
@dp.streaming_table(
    comment="Raw policy submissions ingested via Auto Loader",
    cluster_by=["ingestion_date"]
)
def bronze_submissions():
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "json")
        .option("cloudFiles.rescuedDataColumn", "_rescued_data")
        .load("/Volumes/insureops/underwriting/raw_landing/")
        .withColumn("ingestion_date", F.current_date())
        .withColumn("source_file", F.col("_metadata.file_path"))
    )

# SILVER: Validated & Deduplicated with Quarantine Routing
rules = {
    "valid_policy_id": "policy_id IS NOT NULL",
    "non_negative_premium": "gross_premium >= 0",
    "no_rescued_data": "_rescued_data IS NULL"
}
quarantine_condition = f"NOT({' AND '.join(rules.values())})"

@dp.streaming_table(
    comment="Cleaned policy submissions passing all quality expectations",
    cluster_by=["policy_id"]
)
@dp.expect_all(rules)
def silver_submissions():
    return (
        dp.read_stream("bronze_submissions")
        .withColumn("is_quarantined", F.expr(quarantine_condition))
        .filter("is_quarantined = false")
    )
```

### Recipe 2: Composable SQL Unstructured Extraction (Loss Runs into `VARIANT`)
```sql
-- Parse raw PDFs -> Classify doc type -> Extract claims schema into VARIANT
WITH parsed_docs AS (
  SELECT 
    path,
    ai_parse_document(content, map('version', '2.0')) AS doc_parsed
  FROM READ_FILES('/Volumes/insureops/underwriting/raw_pdfs/', format => 'binaryFile')
),
classified_docs AS (
  SELECT 
    path,
    doc_parsed,
    ai_classify(doc_parsed, ARRAY('loss_run', 'statement_of_values', 'broker_email')) AS doc_type
  FROM parsed_docs
)
SELECT 
  path,
  doc_type,
  PARSE_JSON(
    ai_query(
      endpoint => 'databricks-meta-llama-3-3-70b-instruct',
      request => CONCAT('Extract policy metadata and claim rows from this Loss Run: ', CAST(doc_parsed AS STRING)),
      failOnError => false,
      responseFormat => '{
        "type": "json_schema",
        "json_schema": {
          "name": "loss_run_schema",
          "schema": {
            "type": "object",
            "properties": {
              "carrier_name": {"type": "string"},
              "policy_number": {"type": "string"},
              "reported_total_incurred": {"type": "number"},
              "claims": {
                "type": "array",
                "items": {
                  "type": "object",
                  "properties": {
                    "claim_id": {"type": "string"},
                    "date_of_loss": {"type": "string"},
                    "paid": {"type": "number"},
                    "reserve": {"type": "number"},
                    "incurred": {"type": "number"}
                  },
                  "required": ["claim_id", "paid", "reserve", "incurred"]
                }
              }
            },
            "required": ["carrier_name", "policy_number", "claims"],
            "additionalProperties": false
          },
          "strict": true
        }
      }'
    )
  ) AS payload_variant
FROM classified_docs
WHERE doc_type = 'loss_run';
```

### Recipe 3: Unity Catalog Deep Governance (Row Filters, Column Masks & ABAC Tags)
```sql
-- 1. Create a dynamic Column Mask SQL UDF to redact PII (e.g. claimant SSN or phone)
CREATE OR REPLACE FUNCTION insureops.underwriting.mask_pii(val STRING)
RETURN CASE 
  WHEN is_account_group_member('underwriting_managers') THEN val
  ELSE '***-REDACTED-***'
END;

-- Apply the mask to a column in your Silver table
ALTER TABLE insureops.underwriting.silver_claims 
ALTER COLUMN claimant_ssn SET MASK insureops.underwriting.mask_pii;

-- 2. Create a dynamic Row Filter SQL UDF for multi-region access control
CREATE OR REPLACE FUNCTION insureops.underwriting.filter_eu_regions(region STRING)
RETURN CASE 
  WHEN is_account_group_member('global_underwriters') THEN TRUE
  WHEN is_account_group_member('eu_analysts') AND region IN ('UK', 'DE', 'FR') THEN TRUE
  ELSE FALSE
END;

-- Apply the row filter to the table
ALTER TABLE insureops.underwriting.silver_claims 
SET ROW FILTER insureops.underwriting.filter_eu_regions ON (policy_region);

-- 3. Attribute-Based Access Control (ABAC) Tagging
ALTER TABLE insureops.underwriting.silver_claims 
SET TAGS ('data_sensitivity' = 'confidential', 'domain' = 'underwriting');
```

### Recipe 4: System Tables FinOps Observability Query (Cost & Health)
```sql
-- Query joining system.billing and system.lakeflow to track 30-day cost and job health
WITH job_costs AS (
    SELECT 
        u.workspace_id,
        u.usage_metadata.job_id,
        SUM(u.usage_quantity * p.pricing.default) AS total_usd_cost
    FROM system.billing.usage u
    JOIN system.billing.list_prices p 
      ON u.sku_name = p.sku_name AND p.price_end_time IS NULL
    WHERE u.usage_date >= current_date() - INTERVAL '30' DAY
      AND u.usage_metadata.job_id IS NOT NULL
    GROUP BY 1, 2
),
job_health AS (
    SELECT 
        workspace_id,
        job_id,
        COUNT(*) AS total_runs,
        SUM(CASE WHEN result_state = 'FAILED' THEN 1 ELSE 0 END) AS failed_runs,
        AVG(unix_timestamp(period_end_time) - unix_timestamp(period_start_time)) AS avg_duration_sec
    FROM system.lakeflow.job_run_timeline
    WHERE period_start_time >= current_date() - INTERVAL '30' DAY
    GROUP BY 1, 2
)
SELECT 
    j.name AS job_name,
    COALESCE(c.total_usd_cost, 0) AS cost_30d_usd,
    h.total_runs,
    h.failed_runs,
    ROUND(h.avg_duration_sec / 60.0, 2) AS avg_duration_mins
FROM system.lakeflow.jobs j
LEFT JOIN job_costs c ON j.job_id = c.job_id AND j.workspace_id = c.workspace_id
LEFT JOIN job_health h ON j.job_id = h.job_id AND j.workspace_id = h.workspace_id
ORDER BY cost_30d_usd DESC
LIMIT 10;
```

### Recipe 5: Governed Unity Catalog Metric Views (October 2026 YAML v1.1 Standard)
```sql
-- Define a governed Metric View in Unity Catalog using official 2026 YAML syntax
CREATE OR REPLACE VIEW insureops.underwriting.mv_underwriting_kpis
WITH METRICS
LANGUAGE YAML
AS $$
  version: 1.1
  comment: "Governed underwriting KPIs for self-service BI and Genie"
  source: insureops.underwriting.gold_underwriting_summary

  dimensions:
    - name: Policy Year
      expr: YEAR(policy_effective_date)
      comment: "Underwriting policy inception year"
    - name: Carrier Name
      expr: carrier
      comment: "Primary insurance carrier"
    - name: Line of Business
      expr: lob
      comment: "Commercial property, casualty, or liability"

  measures:
    - name: Total Incurred Claims
      expr: SUM(incurred_amount)
      comment: "Sum of paid claims plus outstanding loss reserves"
    - name: Total Earned Premium
      expr: SUM(gross_premium)
      comment: "Total gross premium recognized"
    - name: Loss Ratio
      expr: SUM(incurred_amount) / NULLIF(SUM(gross_premium), 0)
      comment: "Ratio of losses to premiums (key underwriting profitability metric)"
$$;

-- In Power BI / Tableau: Enable Databricks BI Semantic Layer
-- Downstream BI tools and AI/BI Genie query the metric view directly:
-- SELECT "Policy Year", "Carrier Name", "Loss Ratio" FROM insureops.underwriting.mv_underwriting_kpis;
```

---

## 7. Certification Fast-Track Strategy

```mermaid
flowchart LR
    Start["Week 1-2 Study"] --> Cert1["End of Week 3:\nData Engineer Associate (DEA)"]
    Cert1 --> PrepAI["Week 4-5 Study"]
    PrepAI --> Cert2["End of Week 6:\nGenerative AI Engineer Associate (GAI)"]
```

### 1. Databricks Certified Data Engineer Associate (DEA)
- **Exam Details**: 45 questions, 90 mins, $200 USD.
- **Top Covered Topics**: Lakehouse Architecture, Delta Lake ACID, Auto Loader (`cloudFiles`), Lakeflow Declarative Pipelines, Unity Catalog, and Lakeflow Jobs.
- **Target Completion**: End of Week 3 (or Day 15 of Sprint).
- **Voucher Tip**: Register for Databricks Virtual Learning Festivals or Data + AI Summit virtual events to earn a **50% discount voucher** ($100 off).

### 2. Databricks Certified Generative AI Engineer Associate (GAI)
- **Exam Details**: 45 questions, 90 mins, $200 USD.
- **Top Covered Topics**: Foundation Model APIs (Open vs Closed trade-offs), Vector Search, RAG architecture, Mosaic AI Agent Framework, MLflow Tracing/Evaluation, and AI Gateway Guardrails.
- **Target Completion**: End of Week 6 (or Day 30 of Sprint).

---

## 8. Curated Master Resource Hub (8 Categories)

### 1. Official Academy Modules & Free Sandboxes
- [Databricks Free Edition Workspace](https://www.databricks.com/learn/free-edition)
- [Module 1: Ingestion with Lakeflow Connect (Course 2963)](https://customer-academy.databricks.com/learn/course/2963/data-ingestion-with-delta-lake)
- [Module 2: Workloads with Lakeflow Jobs (Course 1365)](https://customer-academy.databricks.com/learn/course/1365/deploy-workloads-with-databricks-workflows)
- [Module 3: Lakeflow Declarative Pipelines (Course 2971)](https://customer-academy.databricks.com/learn/course/2971/build-data-pipelines-with-delta-live-tables)
- [Module 4: Governance with Unity Catalog (Course 3144)](https://customer-academy.databricks.com/learn/course/3144/data-management-and-governance-with-unity-catalog)
- [Module 5: Automated Deployment with DABs (Course 3489)](https://customer-academy.databricks.com/learn/courses/3489/automated-deployment-with-databricks-asset-bundles)
- [Building Reliable Conversational Agents with Genie](https://customer-academy.databricks.com)

### 2. Targeted Structured Courses & Practice Exams
- **Derar Alhussein**: *Databricks Certified Data Engineer Associate — Prep + Practice Exams* (Udemy)
- **Derar Alhussein**: *Databricks Certified Generative AI Engineer Associate — Prep + Practice Exams* (Udemy)
- **DeepLearning.AI**: *AI Agents in LangGraph* & *Building and Evaluating Advanced RAG* (Free short courses)

### 3. Production GitHub Repositories
- [`andre-salvati/databricks-template`](https://github.com/andre-salvati/databricks-template): Production PySpark ETL, DABs, DQX quality, Liquid Clustering, and GitHub Actions CI/CD.
- [`databricks-solutions/lakeflow_framework`](https://github.com/databricks-solutions/lakeflow_framework): Metadata-driven Lakeflow Spark Declarative Pipelines framework.
- [`databricks/bundle-examples`](https://github.com/databricks/bundle-examples): Official Declarative Automation Bundles examples.
- [`SatyKrish/databricks-document-intelligence-agent`](https://github.com/SatyKrish/databricks-document-intelligence-agent): PDF document parsing into Gold Medallion tables + Vector Search.
- [`databricks-industry-solutions/smart-claims`](https://github.com/databricks-industry-solutions/smart-claims) & [`dlt-insurance-claims`](https://github.com/databricks-industry-solutions/dlt-insurance-claims): Official insurance claims lakehouse accelerators.

### 4. Technical Substacks & Engineering Blogs
- [Vu Trinh's Substack: I spent 5 hours learning Unity Catalog](https://vutr.substack.com/p/i-spent-5-hours-learning-unity-catalog)
- [NextGenLakehouse: What's New in Databricks (March 2026 Release)](https://nextgenlakehouse.substack.com/p/whats-new-in-databricks-march-2026)
- [Marvelous MLOps: Getting Started with Databricks Asset Bundles](https://marvelousmlops.substack.com/p/getting-started-with-databricks-asset)
- [AI on Databricks (Medium): The Brick Road to Production AI](https://medium.com/@AI-on-Databricks/the-brick-road-to-production-ai-an-agentic-guide-on-databricks-4f8a05ee9f6f)
- [Data Engineer Things (DET)](https://dataengineerthings.org)

### 5. Interactive Sandboxes & Text Guides
- [BricksNotes: PySpark vs. Spark SQL Side-by-Side](https://www.bricksnotes.com/pyspark-vs-sql)
- [BricksNotes: Databricks Free Edition Playbook](https://www.bricksnotes.com/blog/databricks-free-edition-playbook-2026)
- [BricksNotes: Variant Data Type Explained](https://www.bricksnotes.com/blog/databricks-variant-data-type-explained)
- `dbdemos` package: Run `%pip install dbdemos; import dbdemos; dbdemos.install("pipeline-bike")`

### 6. Books & Research Papers
- *Learning Spark (2nd Ed.)* by Jules S. Damji et al. (O'Reilly, free PDF from Databricks) — Chapters 3 & 4.
- *Delta Lake: The Definitive Guide* by Denny Lee et al. (O'Reilly, free PDF from Databricks).
- *Unity Catalog: Open and Universal Governance for the Lakehouse and Beyond* (Databricks Research Paper, 2025).

### 7. Official Exam Blueprints
- [Databricks Data Engineer Associate Exam Guide (2025/2026)](https://www.databricks.com/sites/default/files/2025-07/databricks-certified-data-engineer-associate-exam-guide-25.pdf)
- [Databricks Generative AI Engineer Associate Exam Guide](https://www.databricks.com/learn/certification/genai-engineer-associate)

### 8. Selective Video Walkthroughs
- *Advancing Analytics* (Architecture deep dives)
- *Afaque Ahmad* (2026 end-to-end lakehouse project walkthrough)

---

## 9. Next EU Interview Preparation: Technical Talking Points

1. **"How do you process unstructured files like Loss Runs or SOVs in Databricks?"**
   > *"I land the files in a Unity Catalog Volume and use Auto Loader (`cloudFiles`) to stream them into a Bronze table. In the Silver layer, I invoke `ai_parse_document()` to extract layout-aware text and tables, `ai_classify()` to tag document types, and `ai_query()` with a strict JSON schema (`responseFormat`) to extract structured claims. I store the extraction in a `VARIANT` column with `PARSE_JSON()` so new fields never break the pipeline while Variant Shredding accelerates downstream queries by up to 30x. To ensure data trustworthiness before it feeds business decisions, I run a deterministic PySpark check verifying that `paid + reserve == incurred` and matching claim sums against document footers, routing any discrepancy to a quarantine table for human underwriter review."*

2. **"How do you decide between an open-weight model and a closed-weight model?"**
   > *"I evaluate four dimensions: data privacy, accuracy on complex layouts, latency, and cost. Through Databricks Model Serving and the AI Gateway, both adhere to the same OpenAI-compatible interface. For sensitive underwriting data where GDPR or regulatory boundaries mandate zero external egress, I route to open-weight models like Meta Llama 3.3 70B hosted directly on Databricks Model Serving. For complex, multi-page scanned PDFs with irregular carrier formatting, I route through an external endpoint to Claude 3.5 Sonnet—with secret scopes, rate limits, and payload logging enabled—and run `mlflow.genai.evaluate()` against a 20-case golden evaluation set to prove the accuracy gain justifies the API cost."*

3. **"How do you make sure self-service analytics with AI/BI Genie is accurate and trustworthy?"**
   > *"Genie fails when pointed at raw tables. I expose a curated Gold layer of 5–10 denormalized tables and Unity Catalog Metric Views with explicit PK/FK constraints and business descriptions. I configure synonyms (e.g., 'TIV' to Total Insured Value) and provide trusted SQL query examples. Before business users onboard, I run a 25-question benchmark suite using Genie's Benchmark API and `Inspect` feature to verify accuracy, accompanied by a clean Data Dictionary and enablement documentation."*

4. **"How do you deploy pipelines and monitor their cost and health in production?"**
   > *"I manage all pipeline assets and workflows declaratively using Declarative Automation Bundles (DABs) in `databricks.yml`. Pull requests trigger GitHub Actions to run PySpark `pytest` unit tests and `databricks bundle validate -t staging`. Upon merge to main, the bundle deploys to production via a dedicated Service Principal. Post-deployment, I monitor pipeline health and cloud costs by querying `system.lakeflow.job_run_timeline` and `system.billing.usage`, setting automated alerts for failed runs or cost anomalies."*
