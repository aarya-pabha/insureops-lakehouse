-- Milestone 6 Unity Catalog ABAC Governance (Column Masking & EU Row Filter)
-- Executed via scripts/deploy_sql.py (substituting ${catalog}, ${schema}, and ${admin_principal}).
-- Never hardcode insureops.underwriting in this file.

USE CATALOG ${catalog};
USE SCHEMA ${schema};

-- ---------------------------------------------------------------------------
-- Pure deterministic ABAC UDFs (admin exemption lives in POLICY EXCEPT)
-- ---------------------------------------------------------------------------
CREATE OR REPLACE FUNCTION ${catalog}.${schema}.mask_pii(val STRING)
  RETURNS STRING
  COMMENT 'Masks non-null PII strings for non-exempt callers while preserving NULLs.'
  RETURN CASE WHEN val IS NULL THEN NULL ELSE '***REDACTED***' END;

CREATE OR REPLACE FUNCTION ${catalog}.${schema}.filter_eu_region(region_val STRING)
  RETURNS BOOLEAN
  COMMENT 'Fail-closed EU region predicate excluding NULL and UNKNOWN rows for non-exempt callers.'
  RETURN region_val IS NOT NULL AND region_val LIKE 'EU-%';

GRANT EXECUTE ON FUNCTION ${catalog}.${schema}.mask_pii TO `account users`;
GRANT EXECUTE ON FUNCTION ${catalog}.${schema}.filter_eu_region TO `account users`;

-- ---------------------------------------------------------------------------
-- Governed column tags (one column per ALTER TABLE ... ALTER COLUMN statement)
-- ---------------------------------------------------------------------------
ALTER TABLE ${catalog}.${schema}.silver_policy_submissions
  ALTER COLUMN insured_ssn SET TAGS ('pii_scope' = '');

ALTER TABLE ${catalog}.${schema}.silver_policy_submissions
  ALTER COLUMN broker_email SET TAGS ('pii_scope' = '');

ALTER TABLE ${catalog}.${schema}.silver_policy_submissions
  ALTER COLUMN region SET TAGS ('region_scope' = '');

ALTER TABLE ${catalog}.${schema}.silver_policy_history
  ALTER COLUMN region SET TAGS ('region_scope' = '');

ALTER TABLE ${catalog}.${schema}.silver_claims
  ALTER COLUMN region SET TAGS ('region_scope' = '');

ALTER TABLE ${catalog}.${schema}.gold_underwriting_summary
  ALTER COLUMN region SET TAGS ('region_scope' = '');

-- ---------------------------------------------------------------------------
-- Schema-scoped ABAC policies (propagates across Silver, Gold, Views & UDTFs)
-- ---------------------------------------------------------------------------
CREATE OR REPLACE POLICY mask_pii_columns
ON SCHEMA ${catalog}.${schema}
COMMENT 'Mask US SSN and email columns for non-admin account users'
COLUMN MASK ${catalog}.${schema}.mask_pii
TO `account users` EXCEPT `${admin_principal}`
FOR TABLES
MATCH COLUMNS has_tag('pii_scope') AS pii_col
ON COLUMN pii_col;

CREATE OR REPLACE POLICY enforce_eu_region_rows
ON SCHEMA ${catalog}.${schema}
COMMENT 'Restrict non-admin account users to EU-* rows on region_scope-tagged tables'
ROW FILTER ${catalog}.${schema}.filter_eu_region
TO `account users` EXCEPT `${admin_principal}`
FOR TABLES
MATCH COLUMNS has_tag('region_scope') AS reg_col
USING COLUMNS (reg_col);
