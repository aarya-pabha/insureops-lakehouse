# InsureOps Lakehouse data dictionary and metric catalog

Catalog hierarchy, table contracts, Unity Catalog User-Defined Table Functions (UDTFs), governance policies, and semantic metrics for `${catalog}.${schema}` (`insureops_dev.underwriting` under `dev`; `insureops.underwriting` under `prod`).

## 1. Unity Catalog namespace hierarchy

- **Catalog:** `${catalog}` (`insureops_dev` in `dev`, `insureops` in `prod`)
- **Schema:** `${schema}` (`underwriting`)
- **Managed Volume:** `/Volumes/${catalog}/${schema}/raw_landing`

## 2. Medallion tables and views

### Bronze layer

- `bronze_policy_events`: Auto Loader CSV stream ingesting `policies/*.csv` (`14` `STRING` columns plus `_rescued_data`; `18` sample rows).
- `bronze_sov_assets`: Auto Loader CSV stream ingesting `sov_assets/*.csv` (`8` `STRING` columns plus `_rescued_data`; `18` sample rows).
- `bronze_raw_files`: Variant-shredded (`delta.enableVariantShredding = true`) `extracted VARIANT` ingestion ledger for Loss Run PDFs (`ai_parse_document` v2.0 + `ai_extract` v2.1) and broker emails (`ai_classify` v2.1), keeping downstream claim parsing at `$0` AI cost (`12` sample files: `4` PDFs, `8` emails).
- `bronze_extracted_claims`: Incrementally synced (`_delete_flag` `MERGE` via `tmp_pdfs_to_sync`) claims exploded from `bronze_raw_files.extracted:response:claims` via `LATERAL variant_explode_outer(...)`, capturing raw string amounts, `min_confidence` (`DOUBLE`, coalescing nulls to `0.0`), `citation_ids`, `citations_json`, and `source_modified_at AS extracted_at` (`10` sample claims `CLM-9001` to `CLM-9010`, excluding footer rows).

### Silver layer

- `silver_policy_submissions`: Current commercial policies maintained via `dp.create_auto_cdc_flow` (SCD Type 1 on `policy_id`, deleting `op = 'DELETE'`, stripping `op` and `_rescued_data`). Exposes `13` typed columns (`policy_id`, `insured_name`, `broker_name`, masked `broker_email`, masked `insured_ssn`, `region` `EU-DE | EU-FR | EU-NL | US-NY | US-TX`, `policy_year` `INT`, `coverage_line`, `written_premium` / `tiv_amount` / `limit_amount` `DECIMAL(12, 2)`, `currency`, `updated_at` `TIMESTAMP`; `9` active sample policies after expectations and `POL-1011` deletion).
- `silver_policy_history`: PII-excluding SCD Type 2 policy version history (`stored_as_scd_type=2`, `except_column_list=["op", "_rescued_data", "insured_ssn", "broker_email"]`, adding `__START_AT` / `__END_AT`), preserving cancelled policies (`POL-1011`) cleanly inside Silver without exposing unmasked PII (`15` sample version rows).
- `silver_sov_assets`: Validated Statement of Values (SOV) property exposures (`asset_id`, `policy_id`, `location_code`, `region`, `building_value`, `contents_value`, `bi_value` in `DECIMAL(12, 2)`, `updated_at` `TIMESTAMP`; `18` sample rows).
- `silver_classified_emails`: Broker emails read via `READ_FILES(..., format => 'text', wholetext => 'true')` and classified via `ai_classify` v2.1 into `endorsement_request`, `new_submission`, `claim_notice`, or `renewal_quote` (`MERGE WITH SCHEMA EVOLUTION`, `8` sample rows).
- `silver_claims`: Batch-owned reconciled claims (`USING DELTA CLUSTER BY (policy_id)`, `19` columns) deduplicated before classification, annotated with `VALID`-only single-pass window metrics (`policy_claim_seq`, `policy_claim_count`, `cumulative_policy_incurred`), and updated via no-op-guarded `MERGE`. Excludes `insured_ssn` and `broker_email` (`10` sample claims: `6` `VALID` incl. `CLM-9008` on cancelled `POL-1011`, `4` `QUARANTINED`: `CLM-9003` low confidence, `CLM-9004` math mismatch, `CLM-9009` negative paid, `CLM-9010` unknown policy).
- `silver_claim_reviews`: Append-only Human-in-the-Loop (HITL) audit table (`USING DELTA CLUSTER BY (claim_id)`, `9` columns: `review_id`, `claim_id`, `decision` `APPROVE | REJECT | OVERRIDE_VALUES`, `override_paid`, `override_reserve`, `override_incurred`, `reviewer_principal`, `rationale`, `reviewed_at`) written exclusively by conditional `MERGE` from the FastAPI OBO app.
- `v_effective_claims`: Reconciliation view joining `silver_claims` with the latest review in `silver_claim_reviews` (`QUALIFY ROW_NUMBER() ... = 1` guarded by `r.reviewed_at >= c.source_extracted_at` so stale reviews never mask newer extractions), surfacing `effective_status` (`APPROVED`, `REJECTED`, `OVERRIDDEN`, `VALID`, or `QUARANTINED`) and `effective_paid_amount` / `effective_reserve_amount` / `effective_incurred_amount`.
- `silver_guideline_chunks`: Chunked underwriting policy passages (`10` columns, `CLUSTER BY (source_path)`, `delta.enableChangeDataFeed = true`) storing `chunk_id`, `source_path`, `file_name`, `source_modified_at`, `chunk_position`, `chunk_to_retrieve`, `chunk_to_embed`, dual-column `content_hash` (`SHA2(..., 256)`), `1024`-d `embedding` (`ARRAY<FLOAT>` via `databricks-gte-large-en`), and `embedded_at`, updated incrementally via timestamp-gated anti-join and `MERGE` (`4` sample chunks).

### Unity Catalog agent tool functions and OBO grants

- `get_policy_claims(p_policy_id STRING)`: Parameterized SQL UDTF (`RETURNS TABLE` `23` columns) unifying non-PII columns from `silver_policy_submissions` (`'ACTIVE'`) and latest SCD2 rows in `silver_policy_history` (`'CANCELLED'`) with `v_effective_claims`. Granted `EXECUTE` to `` `account users` ``.
- `get_quarantine_queue(p_limit INT DEFAULT 20, p_claim_id STRING DEFAULT NULL)`: Parameterized SQL UDTF (`RETURNS TABLE` `14` columns) returning open `QUARANTINED` claims ranked descending by `incurred_amount` (`p_limit` clamped `1..200`). Granted `EXECUTE` to `` `account users` ``.
- **OBO HITL grants (`src/setup/sql/01_uc_agent_tools.sql`):** `SELECT` on `v_effective_claims` and `SELECT, MODIFY` on `silver_claim_reviews` granted to `` `account users` `` so FastAPI writes strictly under caller identity without exposing raw PII base tables.

### Gold layer and observability views

- `gold_underwriting_summary`: Liquid-clustered summary (`USING DELTA CLUSTER BY (region, policy_year)`, `11` columns) joining `silver_policy_submissions`, pre-aggregated `v_effective_claims` (`VALID`, `APPROVED`, `OVERRIDDEN`), `silver_policy_history`, and `silver_sov_assets` via `FULL OUTER JOIN` (`10` sample rows: `9` `ACTIVE` + `POL-1011` `CANCELLED` `total_incurred = 10000.00`). Stores `written_premium`, `tiv_amount`, `sov_total_insured`, and `total_incurred` in `DECIMAL(12, 2)`, omitting `insured_ssn` and `broker_email`. Updated via `CREATE TABLE IF NOT EXISTS` + `INSERT OVERWRITE` so ABAC column tags survive pipeline reruns.
- `sdp_event_log`: Published Lakeflow SDP expectation telemetry Delta table configured on `medallion_pipeline`.
- `v_pipeline_health` *(owner/admins)*: Explodes `flow_progress` expectation records from `sdp_event_log`, exposing `(update_id, flow_name, dataset_name, expectation_name, passed_records, failed_records, failure_rate, last_event_timestamp)`.
- `v_governance_tag_coverage` *(owner/admins)*: Joins `${catalog}.information_schema.tables`, `columns`, and `column_tags` (excluding `__materialization_%` and `sdp_event_log`), exposing `(table_name, table_type, column_name, data_type, tag_name, tag_value, is_tagged)`.
- `v_hitl_sla_aging` *(granted `SELECT` to `account users`)*: Queries `v_effective_claims WHERE validation_status = 'QUARANTINED'` (inheriting review freshness and `region_scope` ABAC filters) to expose `hours_in_queue` and `sla_status` (`RESOLVED`, `BREACHED_24H`, `OPEN_WITHIN_SLA`). Enterprise Account-Admin billing queries live separately in [`docs/reference_sql/enterprise_finops_reference.sql`](reference_sql/enterprise_finops_reference.sql).

### Governance policies (`src/setup/sql/02_uc_abac_governance.sql`)

- **Governed tags:** `pii_scope` (`silver_policy_submissions.insured_ssn`, `silver_policy_submissions.broker_email`) and `region_scope` (`region` across `silver_policy_submissions`, `silver_policy_history`, `silver_claims`, `gold_underwriting_summary`).
- **Column mask `mask_pii(val STRING)`:** Masks non-null `insured_ssn` and `broker_email` values to `'***REDACTED***'` while preserving `NULL` (`WHEN val IS NULL THEN NULL`).
- **Row filter `filter_eu_region(region_val STRING)`:** Fail-closed EU predicate (`region_val IS NOT NULL AND region_val LIKE 'EU-%'`), excluding `US-*` and `UNKNOWN` rows for non-exempt callers.
- **Policy principal scope:** `mask_pii_columns` and `enforce_eu_region_rows` apply ``TO `account users` EXCEPT `${admin_principal}` `` (propagating automatically across `v_effective_claims`, `mv_underwriting_kpis`, and `get_policy_claims`).

## 3. Core business metric definitions (`mv_underwriting_kpis`, YAML 1.1)

Defined in `src/setup/sql/03_metric_views.sql` (granted `SELECT` to `` `account users` ``), exposing `5` grouping dimensions (`region`, `policy_year`, `coverage_line`, `policy_status`, `currency`) and `6` distinct measures formatted as native policy numbers (avoiding hardcoded `$` on `EUR` rows):

- `incurred_loss_sum`: `SUM(total_incurred)`
- `written_premium_sum`: `SUM(written_premium)`
- `total_tiv_sum`: `SUM(tiv_amount)`
- `policy_count`: `COUNT(DISTINCT policy_id)`
- `portfolio_loss_ratio`: `MEASURE(incurred_loss_sum) / NULLIF(MEASURE(written_premium_sum), 0)`
- `cumulative_incurred`: `SUM(total_incurred)` with cumulative window (`order: policy_year`, `range: cumulative`)

## 4. AI/BI Genie metadata (`InsureOps Underwriting & Claims Genie`)

- **Attached sources (`src/bi/genie_space_template.json`):** `${catalog}.${schema}.mv_underwriting_kpis` and `${catalog}.${schema}.v_effective_claims` (omitting `gold_underwriting_summary` to avoid ambiguous table routing).
- **Coverage lines:** `Commercial Property`, `Commercial General Liability`, `Cyber Liability`, `Workers Compensation`.
- **Geography codes:** `EU-DE`, `EU-FR`, `EU-NL`, `US-NY`, `US-TX` (`currency`: `USD`, `EUR`).
- **Domain synonym mappings:**
  - *Incurred Loss / Total Claims:* Sum of reconciled `paid_amount + reserve_amount` (`v_effective_claims` where `VALID`, `APPROVED`, or `OVERRIDDEN`).
  - *TIV / Exposure:* Total Insured Value (`tiv_amount` and SOV `building_value + contents_value + bi_value`).
  - *Quarantined Claim:* Claim flagged by `reconcile_claims.py` (`effective_status = 'QUARANTINED'`) awaiting analyst review in `silver_claim_reviews`.
