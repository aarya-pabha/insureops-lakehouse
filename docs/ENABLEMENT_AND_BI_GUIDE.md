# InsureOps Lakehouse enablement and BI guide

Practical quickstart for underwriters, BI analysts, data engineers, and workspace administrators working inside `insureops_dev.underwriting` (or `insureops.underwriting` in production). For full column definitions and pipeline lineage, see [DATA_DICTIONARY.md](DATA_DICTIONARY.md). For local setup and DABs deployment commands, see [README.md](../README.md).

## 1. Role quickstart and access boundaries

Unity Catalog schema-level ABAC policies (`src/setup/sql/02_uc_abac_governance.sql`) automatically apply across SQL Editor, Lakeview Dashboards, Genie, and the Databricks App:

- **Underwriters and BI analysts (`account users`):** See `EU-*` geography rows only (`filter_eu_region`) with `broker_email` and `insured_ssn` redacted to `'***REDACTED***'` (`mask_pii`). Granted read access to `mv_underwriting_kpis`, `v_effective_claims`, `v_hitl_sla_aging`, UC tool functions, and the HITL Databricks App (which writes decisions to `silver_claim_reviews` under your own OBO identity).
- **Data engineers and workspace admins (`admin_principal` exemption):** Exempt from EU-only row filters and PII masks so batch pipelines, reconciliation audits, and `v_pipeline_health` / `v_governance_tag_coverage` checks can inspect full multi-region (`EU-*` and `US-*`) datasets.

## 2. Governed semantic BI (`mv_underwriting_kpis`, Lakeview, Genie)

### Querying `mv_underwriting_kpis` with `MEASURE()`

Because policies span both `EUR` and `USD`, **always group by or filter `currency`** when summing money or computing loss ratios. Never combine `USD` and `EUR` totals into a single unweighted figure.

```sql
-- 1. Portfolio loss ratio by region and native currency
SELECT
  region,
  currency,
  MEASURE(policy_count) AS policy_count,
  MEASURE(written_premium_sum) AS written_premium,
  MEASURE(incurred_loss_sum) AS incurred_loss,
  MEASURE(portfolio_loss_ratio) AS loss_ratio
FROM mv_underwriting_kpis
GROUP BY region, currency
ORDER BY region, currency;

-- 2. Single-currency breakdown by coverage line
SELECT
  coverage_line,
  MEASURE(total_tiv_sum) AS total_tiv,
  MEASURE(incurred_loss_sum) AS incurred_loss,
  MEASURE(portfolio_loss_ratio) AS loss_ratio
FROM mv_underwriting_kpis
WHERE currency = 'EUR'
GROUP BY coverage_line
ORDER BY incurred_loss DESC;

-- 3. Cumulative incurred loss trajectory by policy year (single currency)
SELECT
  policy_year,
  currency,
  MEASURE(incurred_loss_sum) AS annual_incurred_loss,
  MEASURE(cumulative_incurred) AS cumulative_incurred_loss
FROM mv_underwriting_kpis
WHERE currency = 'USD'
GROUP BY policy_year, currency
ORDER BY policy_year;
```

### Lakeview Dashboard and Genie Space

- **Lakeview Dashboard (`InsureOps Underwriting & Claims Executive Dashboard`):** Use the top Global Filters (`Region`, `Policy Year`, `Coverage Line`, `Currency`) to slice KPIs (`mv_underwriting_kpis`) alongside the quarantine table (`v_effective_claims`). Always select a single `Currency` when reading consolidated monetary cards.
- **Genie Space (`InsureOps Underwriting & Claims Genie`):** Ask natural-language questions about written premiums, loss ratios, policy status, or quarantined claims. Genie queries `mv_underwriting_kpis` and `v_effective_claims` under your identity, so non-admin users receive `EU-*` results automatically.

## 3. HITL workbench and workspace observability

### Underwriter quarantine workflow

Claims with arithmetic mismatches (`paid + reserve != incurred`), negative values, unknown policy IDs, or low extraction confidence (`< 0.85`) land in the Endorsement Folio App with `effective_status = 'QUARANTINED'`:

1. **Review the claim evidence:** Inspect the extracted amounts, quarantine reason, PDF volume file path, policy limit bar, and the AI Underwriting Copilot's cited policy guidelines. Requests involving policies above `$1,000,000` policy limit (`limit_amount`) bind authority trigger an automatic Senior Underwriter referral refusal. (Page/bounding-box citations are persisted in `bronze_extracted_claims`, `silver_claims`, and `v_effective_claims` for SQL audit.)
2. **Record a decision:** Choose **Approve As Extracted** (accept extracted figures), **Issue Value Endorsement** (supply corrected non-negative paid, reserve, and incurred amounts that reconcile within the `$0.01` tolerance: `paid + reserve == incurred`), or **Reject & Exclude** (exclude claim from Gold loss totals). Duplicate submissions for the same claim extraction return `409 Conflict` so no reviewer overwrites another's completed decision silently.

### Observability cheat sheet

Run these queries in the Azure Databricks SQL Editor (`insureops_dev.underwriting`):

```sql
-- 1. HITL quarantine SLA aging (open vs. 24h breached vs. resolved; available to all users)
SELECT
  claim_id,
  region,
  review_decision,
  sla_status,
  hours_in_queue
FROM v_hitl_sla_aging
ORDER BY hours_in_queue DESC, claim_id;

-- 2. Lakeflow SDP expectation pass/fail health (admins/owner only)
SELECT
  update_id,
  flow_name,
  dataset_name,
  expectation_name,
  passed_records,
  failed_records,
  failure_rate,
  last_event_timestamp
FROM v_pipeline_health
ORDER BY last_event_timestamp DESC, flow_name, dataset_name;

-- 3. Unity Catalog column ABAC tag coverage (admins/owner only)
SELECT
  table_name,
  table_type,
  COUNT(DISTINCT column_name) AS total_columns,
  COUNT(DISTINCT CASE WHEN is_tagged THEN column_name END) AS tagged_columns
FROM v_governance_tag_coverage
GROUP BY table_name, table_type
ORDER BY tagged_columns DESC, table_name;
```

> [!NOTE]
> `v_governance_tag_coverage` reads `${catalog}.information_schema`, which enforces caller-level `BROWSE` / `SELECT` object privileges in Unity Catalog. Workspace admins and table owners see all schema tables; enterprise FinOps billing and job-timeline queries (requiring Account Admin) live separately in [enterprise_finops_reference.sql](reference_sql/enterprise_finops_reference.sql).

## 4. Cost-hygiene runbook (`$0/hr` idle checklist)

Keep workspace spend near `$0/hr` outside active demo or evaluation runs:

1. **Stop Databricks App compute immediately after interactive HITL testing:**
   ```powershell
   databricks apps stop <app-name> --profile dev
   databricks apps get <app-name> --profile dev --output json
   ```
   Confirm `compute_status.state` reports `"STOPPED"`.
2. **Confirm zero active Mosaic AI Vector Search (AI Search) endpoints:**
   ```powershell
   uv run --no-sync python -m scripts.rag_lifecycle --action status --catalog insureops_dev --schema underwriting --profile dev
   ```
   Confirm `endpoint_state` is `"ABSENT"` and `active_endpoint_count` is `0` (pass `--assert-zero-endpoints` to fail CI if any endpoint remains provisioned). Always pair any temporary AI Search run with `--action down` (the eval job enforces `run_if: ALL_DONE`).
3. **Keep `dev` job schedules paused:** Never switch `pause_status: PAUSED` to `UNPAUSED` inside `dev` bundle targets (`resources/insureops_orchestrator.job.yml`).
