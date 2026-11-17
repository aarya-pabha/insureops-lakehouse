# InsureOps Lakehouse data dictionary and metric catalog

Catalog hierarchy, planned table contracts, governance functions, metric definitions, and Genie metadata for `${catalog}.${schema}` (`insureops_dev.underwriting` under `dev`; `insureops.underwriting` under `prod`).

Status note: At Milestone 1, the Unity Catalog namespace (`insureops_dev.underwriting`) and Managed Volume (`/Volumes/insureops_dev/underwriting/raw_landing` with `19` fixtures across `policies`, `sov_assets`, `loss_runs`, `broker_emails`, and `guidelines`) are deployed on `dev`. Tables, views, functions, and metric views below remain **Planned [M2 to M7]** until built in later milestones.

## 1. Unity Catalog namespace hierarchy

- Catalog: `${catalog}` (`insureops_dev` in dev, `insureops` in prod)
- Schema: `${schema}` (`underwriting`)
- Managed Volume: `/Volumes/${catalog}/${schema}/raw_landing`

## 2. Planned Medallion tables and views

### Bronze layer (Planned [M2 to M3])

- `bronze_policy_events`: Raw Auto Loader stream reading `policies/*.csv` with `_rescued_data` capture.
- `bronze_raw_files`: Manifest of successfully extracted Loss Run PDFs and broker emails (`error_message IS NULL`).
- `bronze_raw_documents`: Intermediate parsed PDF `VARIANT` output from `ai_parse_document(content, MAP('version', '2.0'))`.
- `bronze_extracted_claims`: Extracted claim rows from `ai_extract(..., MAP('version', '2.1', 'enableCitations', 'true', 'enableConfidenceScores', 'true'))`, capturing per-field `:value`, `:confidence_score`, `:citation_ids`, and `metadata:citations`.

### Silver layer (Planned [M2 to M4])

- `silver_policy_submissions`: Cleaned current-state commercial policies maintained by Auto CDC (`SCD Type 1` sequenced by `updated_at`), storing `policy_id`, `insured_name`, `insured_ssn` (PII), `broker_email` (PII), `coverage_line`, `region` (`EU-DE`, `EU-FR`, `EU-NL`, `US-NY`, `US-TX`), `written_premium` (`DECIMAL(12, 2)`), `limit_amount` (`DECIMAL(12, 2)`), and `tiv_amount` (`DECIMAL(12, 2)`).
- `silver_sov_assets`: Statement of Values asset breakdown (`asset_id`, `policy_id`, `location_code`, `region`, `building_value`, `contents_value`, `bi_value`, `updated_at`).
- `silver_classified_emails`: Broker correspondence tagged via `ai_classify` (`endorsement_request`, `new_submission`, `claim_notice`, `renewal_quote`).
- `silver_claims`: Batch-owned reconciled claim table storing `claim_id`, `policy_id`, `claim_date` (`DATE`), `paid_amount`, `reserve_amount`, `incurred_amount` (`DECIMAL(12, 2)`), `min_confidence` (`DOUBLE`), `validation_status` (`VALID | QUARANTINED`), `quarantine_reason`, window metrics (`policy_claim_seq`, `policy_claim_count`, `cumulative_policy_incurred`), and `source_extracted_at`.
- `silver_claim_reviews`: Append-only Human-in-the-Loop (HITL) review audit table (`review_id`, `claim_id`, `decision` `APPROVE | REJECT | OVERRIDE_VALUES`, `override_paid`, `override_reserve`, `override_incurred`, `reviewer_principal`, `rationale`, `reviewed_at`) written exclusively via conditional `MERGE`.
- `v_effective_claims`: Reconciliation view joining `silver_claims` with the latest review per `claim_id` in `silver_claim_reviews` so downstream analytics exclude rejected claims and apply approved overrides without mutating `silver_claims`.
- `silver_guideline_chunks`: Chunked underwriting markdown passages (`delta.enableChangeDataFeed = true`) with `chunk_id`, `source_path`, `chunk_position`, `chunk_to_retrieve`, `chunk_to_embed`, `content_hash`, and `embedding` (`ARRAY<FLOAT>`).

### Gold layer and observability views (Planned [M3 to M7])

- `gold_underwriting_summary` (`M3`): Liquid-clustered policy and loss summary (`CLUSTER BY (region, policy_year)`), aggregating `v_effective_claims` (`VALID`, `APPROVED`, `OVERRIDDEN`), `silver_policy_submissions`, and `silver_sov_assets`. Stores `total_incurred`, `written_premium`, `tiv_amount`, `sov_total_insured` in `DECIMAL(12, 2)` and preserves claim totals for cancelled policies.
- Observability views (`M7`, `04_observability.sql`): `v_pipeline_health` (reading published pipeline `${catalog}.${schema}.sdp_event_log` Delta table), `v_governance_tag_coverage` (`${catalog}.information_schema.column_tags`), and `v_hitl_sla_aging` (measuring pending quarantine review age).

### Governance policies (Planned [M6])

- Column mask `mask_pii(val STRING)`: Masks `insured_ssn` and `broker_email` for non-exempt callers while preserving `NULL` safety.
- Row filter `filter_eu_region(region_val STRING)`: Restricts analyst queries to `region_val LIKE 'EU-%'` unless exempt.
- Applied uniformly across analyst-readable Silver and Gold tables (`silver_policy_submissions`, `gold_underwriting_summary`, `v_effective_claims`).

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
