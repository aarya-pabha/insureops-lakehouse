-- Milestone 7 Workspace Observability Views ($0-ingest workspace-native telemetry)
-- Executed via scripts/deploy_sql.py (substituting ${catalog} and ${schema}).
-- Never hardcode insureops.underwriting in this file.

USE CATALOG ${catalog};
USE SCHEMA ${schema};

CREATE OR REPLACE VIEW ${catalog}.${schema}.v_pipeline_health
COMMENT 'Lakeflow SDP data quality expectation metrics parsed from the published sdp_event_log table (restricted to admins/owner).'
AS
SELECT
  ev.origin.update_id AS update_id,
  ev.origin.flow_name AS flow_name,
  exp.dataset AS dataset_name,
  exp.name AS expectation_name,
  SUM(COALESCE(exp.passed_records, 0L)) AS passed_records,
  SUM(COALESCE(exp.failed_records, 0L)) AS failed_records,
  COALESCE(
    ROUND(
      try_divide(
        SUM(COALESCE(exp.failed_records, 0L)),
        SUM(COALESCE(exp.passed_records, 0L)) + SUM(COALESCE(exp.failed_records, 0L))
      ),
      4
    ),
    0.0
  ) AS failure_rate,
  MAX(ev.timestamp) AS last_event_timestamp
FROM ${catalog}.${schema}.sdp_event_log AS ev,
LATERAL explode(
  from_json(
    ev.details:flow_progress.data_quality.expectations,
    'ARRAY<STRUCT<name: STRING, dataset: STRING, passed_records: BIGINT, failed_records: BIGINT>>'
  )
) AS t(exp)
WHERE ev.event_type = 'flow_progress'
  AND ev.details:flow_progress.data_quality.expectations IS NOT NULL
GROUP BY
  ev.origin.update_id,
  ev.origin.flow_name,
  exp.dataset,
  exp.name;

CREATE OR REPLACE VIEW ${catalog}.${schema}.v_governance_tag_coverage
COMMENT 'Unity Catalog column-level ABAC tag coverage across managed and streaming tables (restricted to admins/owner; information_schema enforces caller BROWSE privileges).'
AS
SELECT
  col.table_name,
  tbl.table_type,
  col.column_name,
  col.full_data_type AS data_type,
  tag.tag_name,
  tag.tag_value,
  (tag.tag_name IS NOT NULL) AS is_tagged
FROM ${catalog}.information_schema.tables AS tbl
INNER JOIN ${catalog}.information_schema.columns AS col
  ON tbl.table_catalog = col.table_catalog
  AND tbl.table_schema = col.table_schema
  AND tbl.table_name = col.table_name
LEFT JOIN ${catalog}.information_schema.column_tags AS tag
  ON col.table_catalog = tag.catalog_name
  AND col.table_schema = tag.schema_name
  AND col.table_name = tag.table_name
  AND col.column_name = tag.column_name
WHERE col.table_schema = '${schema}'
  AND tbl.table_type IN ('MANAGED', 'EXTERNAL', 'STREAMING_TABLE', 'MATERIALIZED_VIEW')
  AND col.table_name NOT LIKE '__materialization_%'
  AND col.table_name <> 'sdp_event_log';

CREATE OR REPLACE VIEW ${catalog}.${schema}.v_hitl_sla_aging
COMMENT 'HITL quarantine queue SLA aging built on v_effective_claims (inherits review deduplication, freshness guard, and region_scope ABAC row filter).'
AS
WITH base AS (
  SELECT
    claim_id,
    policy_id,
    region,
    quarantine_reason,
    min_confidence,
    incurred_amount,
    COALESCE(source_extracted_at, reconciled_at) AS queued_at,
    reviewed_at,
    review_id,
    COALESCE(review_decision, 'PENDING') AS review_decision,
    reviewer_principal,
    ROUND(
      GREATEST(
        0.0,
        TIMESTAMPDIFF(
          SECOND,
          COALESCE(source_extracted_at, reconciled_at),
          COALESCE(reviewed_at, CURRENT_TIMESTAMP())
        ) / 3600.0
      ),
      2
    ) AS hours_in_queue
  FROM ${catalog}.${schema}.v_effective_claims
  WHERE validation_status = 'QUARANTINED'
)
SELECT
  claim_id,
  policy_id,
  region,
  quarantine_reason,
  min_confidence,
  incurred_amount,
  queued_at,
  reviewed_at,
  review_decision,
  reviewer_principal,
  CASE
    WHEN review_id IS NOT NULL THEN 'RESOLVED'
    WHEN hours_in_queue >= 24.0 THEN 'BREACHED_24H'
    ELSE 'OPEN_WITHIN_SLA'
  END AS sla_status,
  hours_in_queue
FROM base;

GRANT SELECT ON VIEW ${catalog}.${schema}.v_hitl_sla_aging TO `account users`;
