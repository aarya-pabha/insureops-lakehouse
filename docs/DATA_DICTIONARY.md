# InsureOps Lakehouse data dictionary and metric catalog

Catalog hierarchy, table contracts, governance functions, metric definitions, and Genie metadata for `${catalog}.${schema}` (`insureops_dev.underwriting` under `dev`; `insureops.underwriting` under `prod`).

Status note: At Milestone 4, the Unity Catalog namespace (`insureops_dev.underwriting`), Managed Volume (`/Volumes/insureops_dev/underwriting/raw_landing`), Lakeflow Spark Declarative Pipeline tables (`bronze_policy_events`, `bronze_sov_assets`, `silver_policy_submissions`, `silver_policy_history`, `silver_sov_assets`, `sdp_event_log`), Milestone 3 AI SQL / reconciliation / Gold objects (`bronze_raw_files`, `bronze_extracted_claims`, `silver_classified_emails`, `silver_claims`, `silver_claim_reviews`, `v_effective_claims`, `gold_underwriting_summary`), and Milestone 4 RAG & Unity Catalog agent functions (`silver_guideline_chunks`, `get_policy_claims`, `get_quarantine_queue`) are live and verified on `dev`. Remaining M5 to M7 tables, views, functions, and metric views below remain **Planned [M5 to M7]** until built incrementally.

## 1. Unity Catalog namespace hierarchy

- Catalog: `${catalog}` (`insureops_dev` in dev, `insureops` in prod)
- Schema: `${schema}` (`underwriting`)
- Managed Volume: `/Volumes/${catalog}/${schema}/raw_landing`

## 2. Medallion tables and views

### Bronze layer (`M2 to M3` live)

- `bronze_policy_events` *(Live [M2])*: Raw Auto Loader CSV stream reading `policies/*.csv` (`14` all-`STRING` columns plus `_rescued_data` capture; `18` verified rows on `dev`).
- `bronze_sov_assets` *(Live [M2])*: Raw Auto Loader CSV stream reading `sov_assets/*.csv` (`8` all-`STRING` columns plus `_rescued_data` capture; `18` verified rows on `dev`).
- `bronze_raw_files` *(Live [M3])*: Unified ingestion ledger and Variant-shredded (`delta.enableVariantShredding = true`) `extracted VARIANT` payload table for Loss Run PDFs (`ai_parse_document` v2.0 + `ai_extract` v2.1 with `instructions`, citations, and confidence scores) and broker emails (`ai_classify` v2.1). Replaces the separate `bronze_raw_documents` staging table so downstream claim sync runs at `$0` AI cost. Verified on `dev`: `12` rows (`4` `loss_run_pdf` `SUCCEEDED`, `8` `broker_email` `SUCCEEDED`).
- `bronze_extracted_claims` *(Live [M3])*: Incrementally synced (`_delete_flag` `MERGE` via `tmp_pdfs_to_sync`) claim rows exploded from cached `bronze_raw_files.extracted:response:claims` via `LATERAL variant_explode_outer(...) AS c(pos, key, claim_item)`, capturing raw all-`STRING` fields, `min_confidence` (`DOUBLE`, coercing null scores to `0.0`), `citation_ids` (`ARRAY<INT>` serialized to JSON), `citations_json` (`metadata:citations`), and `source_modified_at AS extracted_at` (frozen across failed retries). Verified on `dev`: `10` rows (`CLM-9001` to `CLM-9010`, zero carrier `TOTAL` footer rows).

### Silver layer (`M2 to M4` live)

- `silver_policy_submissions` *(Live [M2])*: Cleaned current-state commercial policies maintained by `dp.create_auto_cdc_flow` (`SCD Type 1`, `keys=["policy_id"]`, `sequence_by="updated_at"`, `apply_as_deletes="op = 'DELETE'"`, stripping `op` and `_rescued_data`). Stores `13` typed business columns (`policy_id`, `insured_name`, `broker_name`, `broker_email` PII, `insured_ssn` PII, `region` `EU-DE | EU-FR | EU-NL | US-NY | US-TX`, `policy_year` `INT`, `coverage_line`, `written_premium` / `tiv_amount` / `limit_amount` `DECIMAL(12, 2)`, `currency`, `updated_at` `TIMESTAMP`). Verified on `dev`: `9` active rows (`POL-1009` and `POL-1012` dropped via `@dp.expect_all_or_drop`; `POL-1011` removed by `DELETE`; `POL-1003` retaining `2026-10-01` over stale `2026-09-15`).
- `silver_policy_history` *(Live [M2])*: Full SCD Type 2 policy version history maintained by `dp.create_auto_cdc_flow` (`stored_as_scd_type=2`, `apply_as_deletes="op = 'DELETE'"`, `except_column_list=["op", "_rescued_data", "insured_ssn", "broker_email"]`) over the same `policy_events_cleaned` stream (`__START_AT`, `__END_AT` interval columns), omitting raw PII so cancelled policies (`POL-1011`) leave no unmasked SSNs or broker emails after deletion from `silver_policy_submissions`. Verified on `dev`: `15` version rows preserving closed endorsements and cancelled `POL-1011` (`EU-DE`, `2024`, `2026-10-01` to `2026-10-16`) purely inside Silver so M3 reconciliation and Gold queries never read back into Bronze.
- `silver_sov_assets` *(Live [M2])*: Validated Statement of Values asset exposures (`asset_id`, `policy_id`, `location_code`, `region`, `building_value`, `contents_value`, `bi_value` in `DECIMAL(12, 2)`, and `updated_at` `TIMESTAMP`, with `_rescued_data` dropped). Structural/building invariants use `@dp.expect_all_or_drop`, while optional `contents_value` and `bi_value` log `@dp.expect_all` warnings (`18` verified rows on `dev`, retaining `ASSET-017` `contents_value=NULL` and `ASSET-018` `bi_value=NULL`).
- `silver_classified_emails` *(Live [M3])*: Plain-text broker emails read directly from `/broker_emails` via `READ_FILES(..., format => 'text', wholetext => 'true')` and classified via `ai_classify` v2.1 with per-label descriptions, `instructions`, and `confidence_score DOUBLE` evolved via `MERGE WITH SCHEMA EVOLUTION` (`endorsement_request`, `new_submission`, `claim_notice`, `renewal_quote`). Verified on `dev`: `8` rows (`2` per class).
- `silver_claims` *(Live [M3])*: Batch-owned reconciled claim table (`USING DELTA CLUSTER BY (policy_id)`, `19` columns) deduplicated before classification, annotated with single-pass `VALID`-only window metrics (`policy_claim_seq`, `policy_claim_count`, `cumulative_policy_incurred`), and synced via a no-op-guarded `MERGE` (`WHEN MATCHED AND NOT (...)`) skipping unchanged rows. Stores `claim_id`, `policy_id`, `region` (hydrated from Silver policy submissions/history for M6 base-table ABAC, fallback `UNKNOWN`), `claim_date` (`DATE`), `paid_amount`, `reserve_amount`, `incurred_amount` (`DECIMAL(12, 2)`), `loss_description`, `validation_status` (`VALID | QUARANTINED`), `quarantine_reason`, `min_confidence` (`DOUBLE`), `citation_ids`, `citations_json`, `source_path`, `source_extracted_at`, window metrics, and `reconciled_at`. Verified on `dev`: `10` rows (`6` `VALID`: `CLM-9001`, `CLM-9002`, `CLM-9005`, `CLM-9006`, `CLM-9007`, `CLM-9008` on cancelled `POL-1011` `EU-DE`; `4` `QUARANTINED`: `CLM-9003` `LOW_EXTRACTION_CONFIDENCE` where `ai_extract` v2.1 emitted `confidence_score = 0` on `loss_run_q2_2026.pdf`, `CLM-9004` `MATH_RECONCILIATION_MISMATCH`, `CLM-9009` `NEGATIVE_AMOUNT`, `CLM-9010` `UNKNOWN_POLICY_ID`). Omits `insured_ssn` and `broker_email` by design so M6 PII masking targets policy tables directly.
- `silver_claim_reviews` *(Live DDL [M3], writes in [M5])*: Append-only Human-in-the-Loop (HITL) review audit table (`USING DELTA CLUSTER BY (claim_id)`, `9` columns: `review_id`, `claim_id`, `decision` `APPROVE | REJECT | OVERRIDE_VALUES`, `override_paid`, `override_reserve`, `override_incurred`, `reviewer_principal`, `rationale`, `reviewed_at`) written exclusively via conditional `MERGE` in M5 (`0` rows at M3).
- `v_effective_claims` *(Live [M3])*: Reconciliation view joining `silver_claims` with the latest applicable review per `claim_id` in `silver_claim_reviews` (`QUALIFY ROW_NUMBER() OVER (PARTITION BY claim_id ORDER BY reviewed_at DESC, review_id DESC) = 1` joined with `r.reviewed_at >= c.source_extracted_at` so stale reviews never override newer extractions), translating `APPROVE` / `REJECT` / `OVERRIDE_VALUES` into `effective_status` (`APPROVED` / `REJECTED` / `OVERRIDDEN`) and computing `effective_paid_amount` / `effective_reserve_amount` / `effective_incurred_amount` without mutating `silver_claims`. Verified on `dev`: `10` rows.
- `silver_guideline_chunks` *(Live [M4])*: Chunked underwriting markdown passages (`10` business columns, `USING DELTA CLUSTER BY (source_path)`, `delta.enableChangeDataFeed = true`) storing deterministic `chunk_id` (`SHA2(source_path:chunk_position, 256)`), `source_path`, `file_name`, `source_modified_at` (`TIMESTAMP`), `chunk_position` (`INT`), `chunk_to_retrieve`, `chunk_to_embed`, `content_hash` (`SHA2(CONCAT_WS(CHAR(0), chunk_to_retrieve, chunk_to_embed), 256)`), `embedding` (`ARRAY<FLOAT>`, `1024`-d via `databricks-gte-large-en`), and `embedded_at` (`TIMESTAMP`). Uses `LEFT ANTI JOIN tmp_cached_guideline_files` on `(source_path, source_modified_at)` before `ai_prep_search` v2.0 and `ai_query` so unchanged manuals cost `$0` on reruns while `MERGE ... WHEN MATCHED` repairs missing/corrupted vectors and `WHEN NOT MATCHED BY SOURCE THEN DELETE` keeps CDF intact. Verified on `dev`: `4` chunks (`1024`-d vectors, `CDF=true`, zero-churn reruns).

### Unity Catalog Agent Tool Functions (`M4` live)

- `get_policy_claims(p_policy_id STRING)` *(Live [M4])*: Parameterized SQL UDTF (`RETURNS TABLE` `23` columns) unifying non-PII columns from `silver_policy_submissions` (`'ACTIVE'`, omitting `insured_ssn` and `broker_email`) with latest SCD2 snapshots in `silver_policy_history` (`'CANCELLED'` via `LEFT ANTI JOIN active_policies`), `LEFT JOIN`ed against `v_effective_claims` with `UPPER(TRIM(...))` normalization. Granted `EXECUTE` to `` `account users` `` for caller OBO access.
- `get_quarantine_queue(p_limit INT DEFAULT 20, p_claim_id STRING DEFAULT NULL)` *(Live [M4])*: Parameterized SQL UDTF (`RETURNS TABLE` `14` columns) returning open rows from `v_effective_claims` where `effective_status = 'QUARANTINED'`, optionally pushing `p_claim_id` equality filtering into the ranked CTE before ranking descending by `incurred_amount` and capping to `1..200` via `WHERE rn <= LEAST(GREATEST(COALESCE(get_quarantine_queue.p_limit, 20), 1), 200)`. Granted `EXECUTE` to `` `account users` ``.

### Gold layer and observability views (`M3` Gold live, `M7` views Planned)

- `gold_underwriting_summary` *(Live [M3])*: Liquid-clustered policy and loss summary (`USING DELTA CLUSTER BY (region, policy_year)`, `11` columns), pre-aggregating `v_effective_claims` (`VALID`, `APPROVED`, `OVERRIDDEN`), `silver_sov_assets`, and `silver_policy_history` before `FULL OUTER JOIN` against `silver_policy_submissions` to prevent fan-out and preserve cancelled-policy claims without reading Bronze. Stores `written_premium`, `tiv_amount`, `sov_total_insured`, and `total_incurred` in `DECIMAL(12, 2)`, and omits `insured_ssn` and `broker_email` by design for M6 governance alignment. Verified on `dev`: `10` rows (`9` `ACTIVE` + `POL-1011` `CANCELLED` with `region = 'EU-DE'`, `policy_year = 2024`, `total_incurred = 10000.00`; `POL-1004` `claim_count = 2`, `total_incurred = 28500.00`; `POL-1008` `claim_count = 1`, `total_incurred = 0.00`; non-fanned `sov_total_insured`).
- Observability (`M2` log live, `M7` SQL views Planned in `04_observability.sql`): `sdp_event_log` *(Live [M2])*, published pipeline telemetry Delta table capturing expectation pass/fail/drop metrics (`193` events logged on `dev`); planned M7 views `v_pipeline_health` (over `sdp_event_log`), `v_governance_tag_coverage` (`${catalog}.information_schema.column_tags`), and `v_hitl_sla_aging` (measuring pending quarantine review age).

### Governance policies (Planned [M6])

- Column mask `mask_pii(val STRING)`: Masks `insured_ssn` and `broker_email` for non-exempt callers while preserving `NULL` safety.
- Row filter `filter_eu_region(region_val STRING)`: Restricts analyst queries to `region_val LIKE 'EU-%'` unless exempt.
- Applied uniformly across analyst-readable Silver and Gold tables (`silver_policy_submissions`, `silver_policy_history`, `gold_underwriting_summary`, `v_effective_claims`).

## 3. Core business metric definitions (Planned `mv_underwriting_kpis`, M6, YAML 1.1)

Metrics in `${catalog}.${schema}.mv_underwriting_kpis` use distinct measure names to avoid shadowing source columns, and compute loss ratio cleanly via `MEASURE()` composition:

- `incurred_loss_sum`: `SUM(total_incurred)`
- `written_premium_sum`: `SUM(written_premium)`
- `total_tiv_sum`: `SUM(tiv_amount)`
- `policy_count`: `COUNT(DISTINCT policy_id)`
- `portfolio_loss_ratio`: `MEASURE(incurred_loss_sum) / NULLIF(MEASURE(written_premium_sum), 0)`
- `cumulative_incurred`: `SUM(total_incurred)` with cumulative semiadditive window (`order: policy_year`, `range: cumulative`, `semiadditive: last`)

## 4. AI/BI Genie metadata (Planned [M6])

- Coverage line values: `Commercial Property`, `Commercial General Liability`, `Cyber Liability`, `Workers Compensation`.
- Standard geography codes: `EU-DE`, `EU-FR`, `EU-NL`, `US-NY`, `US-TX`.
- Domain synonym mappings:
  - Incurred Loss / Total Claims: Sum of reconciled claim `paid_amount + reserve_amount` (`v_effective_claims` where valid or approved).
  - TIV / Exposure: `Total Insured Value` (`tiv_amount` and SOV `building_value + contents_value + bi_value`).
  - Quarantined Claim: Claim flagged by `reconcile_claims.py` awaiting analyst review in `silver_claim_reviews`.
