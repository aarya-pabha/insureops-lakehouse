# Architecture Decision Records (ADR) - InsureOps Lakehouse

---

## ADR 001: Open-Weight vs. Closed-Weight Model Strategy for Document Extraction

### Context:
Insurance documents (Loss Runs, Statements of Values, Broker communications) range from standardized tabular layouts to multi-page scanned PDF reports with irregular carrier formatting. Ingestion must comply with European data privacy (GDPR) and confidential commercial agreements while balancing inference cost and latency.

### Decision:
Implement a **hybrid routing model** via Databricks Model Serving and AI Gateway:
1. **Open-Weight Models (Meta Llama 3.3 70B / Qwen 2.5 72B)**:
   - Hosted on dedicated Databricks Model Serving endpoints with zero data egress.
   - Primary engine for high-volume, sensitive claim histories, tabular extraction, and text classification (`ai_classify()`).
2. **Closed-Weight Models (Claude 3.5 Sonnet / GPT via AI Gateway External Endpoints)**:
   - Routed for complex, irregular, multi-page scanned Loss Runs requiring high visual document reasoning.
   - Guarded with AI Gateway rate limiting, credential secret scopes, and payload audit logging into Unity Catalog inference tables.
3. **Evaluation Gate**:
   - Model accuracy and extraction fidelity are continuously validated using `mlflow.genai.evaluate()` against a 20-case golden benchmark set before routing decisions are altered in production.

---

## ADR 002: Storage and Querying of Semi-Structured Extraction Data (`VARIANT` vs Rigid Structs)

### Context:
Insurance carriers provide Loss Runs in dozens of disparate formats with varying sub-fields (deductibles, litigation flags, recovery reserves). Forcing these into fixed Delta schemas causes schema breakage on new carrier onboarding. Querying raw JSON strings, conversely, incurs massive compute scan penalties.

### Decision:
Adopt the Databricks **`VARIANT` data type with Automatic Variant Shredding** in Delta Lake:
- Raw LLM extractions land directly as `VARIANT` via `PARSE_JSON()`.
- Predictive Optimization shreds frequent sub-fields into columnar Parquet structures under the hood, delivering up to 30x query performance gains over string JSON while preventing pipeline failures on novel schema attributes.

---

## ADR 003: Liquid Clustering vs. Legacy Hive Partitioning and Z-Ordering

### Context:
Underwriting queries frequently filter across varying dimensions (`policy_id`, `policy_year`, `carrier`, `region`). Traditional Hive partitioning suffers from small file skew when partitioning by granular columns.

### Decision:
Standardize all Bronze, Silver, and Gold Delta tables on **Liquid Clustering (`CLUSTER BY (columns)`)**:
- Enables non-destructive, multi-dimensional clustering that automatically reorganizes data without manual `OPTIMIZE ... ZORDER BY` maintenance routines.
