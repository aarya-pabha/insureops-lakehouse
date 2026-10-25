-- ==============================================================================
-- Module: system_observability.sql
-- Layer 3: Databricks FinOps & System Tables Observability
--
-- Monitors pipeline health, error rates, and DBU cloud consumption using
-- Databricks System Tables:
-- 1. system.lakeflow.job_run_timeline (job run status, failure rates, durations).
-- 2. system.billing.usage joined with system.billing.list_prices (dollar spend by job).
--
-- Note: Template skeleton with queries for Databricks SQL Alerts and Dashboards.
-- ==============================================================================

-- QUERY 1: 30-Day DBU Dollar Cost and Failure Rate by Job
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
