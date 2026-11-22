-- Milestone 3 Gold Summary & Effective Claims View
-- Executed via Databricks Jobs sql_task binding :catalog and :schema.
-- Ensures M5 HITL target silver_claim_reviews exists, exposes v_effective_claims, and builds
-- liquid-clustered gold_underwriting_summary strictly from Silver tables (zero Bronze reads).

USE CATALOG IDENTIFIER(:catalog);
USE SCHEMA IDENTIFIER(:schema);

CREATE TABLE IF NOT EXISTS silver_claim_reviews (
  review_id STRING NOT NULL,
  claim_id STRING NOT NULL,
  decision STRING NOT NULL,
  override_paid DECIMAL(12, 2),
  override_reserve DECIMAL(12, 2),
  override_incurred DECIMAL(12, 2),
  reviewer_principal STRING NOT NULL,
  rationale STRING,
  reviewed_at TIMESTAMP NOT NULL
) USING DELTA CLUSTER BY (claim_id);

CREATE OR REPLACE VIEW v_effective_claims AS
WITH latest_reviews AS (
  SELECT
    review_id,
    claim_id,
    decision,
    override_paid,
    override_reserve,
    override_incurred,
    reviewer_principal,
    rationale,
    reviewed_at
  FROM silver_claim_reviews
  QUALIFY ROW_NUMBER() OVER (
    PARTITION BY claim_id
    ORDER BY reviewed_at DESC, review_id DESC
  ) = 1
)
SELECT
  c.claim_id,
  c.policy_id,
  c.region,
  c.claim_date,
  c.paid_amount,
  c.reserve_amount,
  c.incurred_amount,
  CASE
    WHEN r.decision = 'OVERRIDE_VALUES' THEN r.override_paid
    ELSE c.paid_amount
  END AS effective_paid_amount,
  CASE
    WHEN r.decision = 'OVERRIDE_VALUES' THEN r.override_reserve
    ELSE c.reserve_amount
  END AS effective_reserve_amount,
  CASE
    WHEN r.decision = 'OVERRIDE_VALUES' THEN r.override_incurred
    ELSE c.incurred_amount
  END AS effective_incurred_amount,
  c.loss_description,
  c.validation_status,
  CASE r.decision
    WHEN 'APPROVE' THEN 'APPROVED'
    WHEN 'REJECT' THEN 'REJECTED'
    WHEN 'OVERRIDE_VALUES' THEN 'OVERRIDDEN'
    ELSE c.validation_status
  END AS effective_status,
  c.quarantine_reason,
  c.min_confidence,
  c.citation_ids,
  c.citations_json,
  c.source_path,
  c.source_extracted_at,
  c.policy_claim_seq,
  c.policy_claim_count,
  c.cumulative_policy_incurred,
  c.reconciled_at,
  r.review_id,
  r.decision AS review_decision,
  r.reviewer_principal,
  r.rationale AS review_rationale,
  r.reviewed_at
FROM silver_claims AS c
LEFT JOIN latest_reviews AS r
  ON c.claim_id = r.claim_id
  AND r.reviewed_at >= c.source_extracted_at;

CREATE TABLE IF NOT EXISTS gold_underwriting_summary (
  policy_id STRING,
  region STRING,
  policy_year INT,
  coverage_line STRING,
  currency STRING,
  written_premium DECIMAL(12, 2),
  tiv_amount DECIMAL(12, 2),
  sov_total_insured DECIMAL(12, 2),
  total_incurred DECIMAL(12, 2),
  claim_count BIGINT,
  policy_status STRING
) USING DELTA CLUSTER BY (region, policy_year);

INSERT OVERWRITE gold_underwriting_summary
WITH policy_claims_agg AS (
  SELECT
    policy_id,
    CAST(COALESCE(SUM(effective_incurred_amount), 0) AS DECIMAL(12, 2)) AS total_incurred,
    COUNT(*) AS claim_count,
    MIN(claim_date) AS first_claim_date
  FROM v_effective_claims
  WHERE effective_status IN ('VALID', 'APPROVED', 'OVERRIDDEN')
    AND policy_id IS NOT NULL
  GROUP BY policy_id
),
sov_agg AS (
  SELECT
    policy_id,
    CAST(
      SUM(
        COALESCE(building_value, 0)
        + COALESCE(contents_value, 0)
        + COALESCE(bi_value, 0)
      ) AS DECIMAL(12, 2)
    ) AS sov_total_insured
  FROM silver_sov_assets
  WHERE policy_id IS NOT NULL
  GROUP BY policy_id
),
historical_policy_meta AS (
  SELECT
    policy_id,
    region,
    policy_year,
    coverage_line,
    currency
  FROM silver_policy_history
  QUALIFY ROW_NUMBER() OVER (
    PARTITION BY policy_id
    ORDER BY __START_AT DESC NULLS LAST
  ) = 1
)
SELECT
  COALESCE(p.policy_id, c.policy_id) AS policy_id,
  COALESCE(p.region, h.region, 'UNKNOWN') AS region,
  COALESCE(p.policy_year, h.policy_year, YEAR(c.first_claim_date), 0) AS policy_year,
  COALESCE(p.coverage_line, h.coverage_line, 'UNKNOWN') AS coverage_line,
  COALESCE(p.currency, h.currency, 'USD') AS currency,
  CAST(COALESCE(p.written_premium, 0) AS DECIMAL(12, 2)) AS written_premium,
  CAST(COALESCE(p.tiv_amount, 0) AS DECIMAL(12, 2)) AS tiv_amount,
  CAST(COALESCE(s.sov_total_insured, 0) AS DECIMAL(12, 2)) AS sov_total_insured,
  CAST(COALESCE(c.total_incurred, 0) AS DECIMAL(12, 2)) AS total_incurred,
  CAST(COALESCE(c.claim_count, 0) AS BIGINT) AS claim_count,
  CASE
    WHEN p.policy_id IS NOT NULL THEN 'ACTIVE'
    WHEN h.policy_id IS NOT NULL THEN 'CANCELLED'
    ELSE 'ORPHAN_CLAIM'
  END AS policy_status
FROM silver_policy_submissions AS p
FULL OUTER JOIN policy_claims_agg AS c
  ON p.policy_id = c.policy_id
LEFT JOIN historical_policy_meta AS h
  ON p.policy_id IS NULL
  AND c.policy_id = h.policy_id
LEFT JOIN sov_agg AS s
  ON COALESCE(p.policy_id, c.policy_id) = s.policy_id;
