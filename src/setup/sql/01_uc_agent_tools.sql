-- Milestone 4 Unity Catalog Agent Tool Functions & OBO Caller Grants
-- Executed via scripts/deploy_sql.py (substituting ${catalog} and ${schema} before execution).
-- Never hardcode insureops.underwriting in this file.

USE CATALOG ${catalog};
USE SCHEMA ${schema};

-- ---------------------------------------------------------------------------
-- Tool 1: get_policy_claims(p_policy_id)
-- ---------------------------------------------------------------------------
CREATE OR REPLACE FUNCTION ${catalog}.${schema}.get_policy_claims(p_policy_id STRING)
  RETURNS TABLE (
    policy_id STRING,
    insured_name STRING,
    broker_name STRING,
    region STRING,
    policy_year INT,
    coverage_line STRING,
    written_premium DECIMAL(12, 2),
    tiv_amount DECIMAL(12, 2),
    limit_amount DECIMAL(12, 2),
    currency STRING,
    policy_status STRING,
    claim_id STRING,
    claim_date DATE,
    paid_amount DECIMAL(12, 2),
    reserve_amount DECIMAL(12, 2),
    incurred_amount DECIMAL(12, 2),
    effective_paid_amount DECIMAL(12, 2),
    effective_reserve_amount DECIMAL(12, 2),
    effective_incurred_amount DECIMAL(12, 2),
    validation_status STRING,
    effective_status STRING,
    quarantine_reason STRING,
    loss_description STRING
  )
  COMMENT 'Returns non-PII policy terms (active or latest SCD2 history) left-joined with effective claims for a given policy_id.'
  RETURN
    WITH active_policies AS (
      SELECT
        policy_id,
        insured_name,
        broker_name,
        region,
        policy_year,
        coverage_line,
        written_premium,
        tiv_amount,
        limit_amount,
        currency,
        'ACTIVE' AS policy_status
      FROM ${catalog}.${schema}.silver_policy_submissions
      WHERE policy_id = UPPER(TRIM(get_policy_claims.p_policy_id))
    ),
    latest_history AS (
      SELECT
        policy_id,
        insured_name,
        broker_name,
        region,
        policy_year,
        coverage_line,
        written_premium,
        tiv_amount,
        limit_amount,
        currency,
        'CANCELLED' AS policy_status
      FROM ${catalog}.${schema}.silver_policy_history
      WHERE policy_id = UPPER(TRIM(get_policy_claims.p_policy_id))
      QUALIFY ROW_NUMBER() OVER (
        PARTITION BY policy_id
        ORDER BY __START_AT DESC NULLS LAST
      ) = 1
    ),
    historical_fallback AS (
      SELECT h.*
      FROM latest_history AS h
      LEFT ANTI JOIN active_policies AS a
        ON h.policy_id = a.policy_id
    ),
    unified_policies AS (
      SELECT * FROM active_policies
      UNION ALL
      SELECT * FROM historical_fallback
    ),
    matching_claims AS (
      SELECT
        claim_id,
        policy_id,
        claim_date,
        paid_amount,
        reserve_amount,
        incurred_amount,
        effective_paid_amount,
        effective_reserve_amount,
        effective_incurred_amount,
        validation_status,
        effective_status,
        quarantine_reason,
        loss_description
      FROM ${catalog}.${schema}.v_effective_claims
      WHERE policy_id = UPPER(TRIM(get_policy_claims.p_policy_id))
    )
    SELECT
      p.policy_id,
      p.insured_name,
      p.broker_name,
      p.region,
      p.policy_year,
      p.coverage_line,
      p.written_premium,
      p.tiv_amount,
      p.limit_amount,
      p.currency,
      p.policy_status,
      c.claim_id,
      c.claim_date,
      c.paid_amount,
      c.reserve_amount,
      c.incurred_amount,
      c.effective_paid_amount,
      c.effective_reserve_amount,
      c.effective_incurred_amount,
      c.validation_status,
      c.effective_status,
      c.quarantine_reason,
      c.loss_description
    FROM unified_policies AS p
    LEFT JOIN matching_claims AS c
      ON p.policy_id = c.policy_id
    ORDER BY c.claim_date DESC NULLS LAST, c.claim_id ASC;

-- ---------------------------------------------------------------------------
-- Tool 2: get_quarantine_queue(p_limit, p_claim_id)
-- ---------------------------------------------------------------------------
CREATE OR REPLACE FUNCTION ${catalog}.${schema}.get_quarantine_queue(
    p_limit INT DEFAULT 20 COMMENT 'Maximum quarantined claims to return',
    p_claim_id STRING DEFAULT NULL COMMENT 'Optional claim_id filter pushed down to SQL'
  )
  RETURNS TABLE (
    claim_id STRING,
    policy_id STRING,
    region STRING,
    claim_date DATE,
    paid_amount DECIMAL(12, 2),
    reserve_amount DECIMAL(12, 2),
    incurred_amount DECIMAL(12, 2),
    validation_status STRING,
    effective_status STRING,
    quarantine_reason STRING,
    min_confidence DOUBLE,
    loss_description STRING,
    source_path STRING,
    source_extracted_at TIMESTAMP
  )
  COMMENT 'Returns open QUARANTINED claims from v_effective_claims filtered optionally by p_claim_id and prioritized by highest incurred_amount.'
  RETURN
    WITH ranked AS (
      SELECT
        claim_id,
        policy_id,
        region,
        claim_date,
        paid_amount,
        reserve_amount,
        incurred_amount,
        validation_status,
        effective_status,
        quarantine_reason,
        min_confidence,
        loss_description,
        source_path,
        source_extracted_at,
        ROW_NUMBER() OVER (ORDER BY incurred_amount DESC NULLS LAST, claim_id ASC) AS rn
      FROM ${catalog}.${schema}.v_effective_claims
      WHERE effective_status = 'QUARANTINED'
        AND (
          get_quarantine_queue.p_claim_id IS NULL
          OR NULLIF(TRIM(get_quarantine_queue.p_claim_id), '') IS NULL
          OR UPPER(claim_id) = UPPER(TRIM(get_quarantine_queue.p_claim_id))
        )
    )
    SELECT
      claim_id,
      policy_id,
      region,
      claim_date,
      paid_amount,
      reserve_amount,
      incurred_amount,
      validation_status,
      effective_status,
      quarantine_reason,
      min_confidence,
      loss_description,
      source_path,
      source_extracted_at
    FROM ranked
    WHERE rn <= LEAST(GREATEST(COALESCE(get_quarantine_queue.p_limit, 20), 1), 200)
    ORDER BY incurred_amount DESC NULLS LAST, claim_id ASC;

-- ---------------------------------------------------------------------------
-- On-Behalf-Of (OBO) Least-Privilege Workspace User Grants
-- UC SQL UDTFs read referenced tables with definer privileges while enforcing
-- caller ABAC filters/masks, so callers only need EXECUTE (not direct SELECT
-- on raw PII tables before M6 masks). Direct SELECT remains only on public
-- non-PII guideline chunks for the $0/hr Delta cosine SQL query.
-- ---------------------------------------------------------------------------
GRANT USE CATALOG ON CATALOG ${catalog} TO `account users`;
GRANT USE SCHEMA ON SCHEMA ${catalog}.${schema} TO `account users`;
GRANT SELECT ON TABLE ${catalog}.${schema}.silver_guideline_chunks TO `account users`;
GRANT EXECUTE ON FUNCTION ${catalog}.${schema}.get_policy_claims TO `account users`;
GRANT EXECUTE ON FUNCTION ${catalog}.${schema}.get_quarantine_queue TO `account users`;
GRANT SELECT ON VIEW ${catalog}.${schema}.v_effective_claims TO `account users`;
GRANT SELECT ON TABLE ${catalog}.${schema}.gold_underwriting_summary TO `account users`;
GRANT SELECT, MODIFY ON TABLE ${catalog}.${schema}.silver_claim_reviews TO `account users`;
