-- Account-Admin Enterprise FinOps Reference Queries (Milestone 7)
-- REFERENCE ONLY: Isolated outside src/setup/sql/ so scripts/deploy_sql.py never runs it in dev.
-- Requires Account Admin system table privileges on system.billing and system.lakeflow.

-- 1. 30-Day DBU & Estimated USD Cost by Product and SKU
SELECT
  u.billing_origin_product,
  u.sku_name,
  ROUND(SUM(u.usage_quantity), 4) AS total_dbus,
  CAST(
    SUM(
      u.usage_quantity * CAST(lp.pricing.effective_list.default AS DECIMAL(18, 6))
    ) AS DECIMAL(12, 2)
  ) AS estimated_usd_cost
FROM system.billing.usage AS u
INNER JOIN system.billing.list_prices AS lp
  ON u.sku_name = lp.sku_name
  AND u.cloud = lp.cloud
  AND u.usage_unit = lp.usage_unit
  AND lp.currency_code = 'USD'
  AND u.usage_end_time >= lp.price_start_time
  AND (lp.price_end_time IS NULL OR u.usage_end_time < lp.price_end_time)
WHERE u.usage_date >= CURRENT_DATE() - INTERVAL 30 DAYS
  -- Optional InsureOps product spotlight:
  -- AND u.billing_origin_product IN (
  --   'AI_FUNCTIONS', 'MODEL_SERVING', 'GENIE', 'VECTOR_SEARCH', 'APPS', 'DLT', 'JOBS', 'SQL'
  -- )
GROUP BY
  u.billing_origin_product,
  u.sku_name
ORDER BY
  estimated_usd_cost DESC,
  total_dbus DESC;

-- 2. 7-Day Lakeflow Job Reliability & P90/P95 Duration (aggregated per run_id across hourly slices)
WITH run_summary AS (
  SELECT
    workspace_id,
    job_id,
    run_id,
    MIN(period_start_time) AS run_start_time,
    MAX(period_end_time) AS run_end_time,
    MAX_BY(result_state, period_end_time) AS final_result_state,
    TIMESTAMPDIFF(SECOND, MIN(period_start_time), MAX(period_end_time)) AS duration_seconds
  FROM system.lakeflow.job_run_timeline
  WHERE period_start_time >= CURRENT_TIMESTAMP() - INTERVAL 7 DAYS
  GROUP BY
    workspace_id,
    job_id,
    run_id
)
SELECT
  workspace_id,
  job_id,
  COUNT(*) AS total_runs,
  SUM(CASE WHEN final_result_state = 'SUCCEEDED' THEN 1 ELSE 0 END) AS succeeded_runs,
  ROUND(
    try_divide(
      SUM(CASE WHEN final_result_state = 'SUCCEEDED' THEN 1 ELSE 0 END),
      COUNT(*)
    ),
    4
  ) AS success_rate,
  ROUND(AVG(duration_seconds), 2) AS avg_duration_seconds,
  ROUND(
    PERCENTILE_CONT(0.90) WITHIN GROUP (ORDER BY duration_seconds),
    2
  ) AS p90_duration_seconds,
  ROUND(
    PERCENTILE_CONT(0.95) WITHIN GROUP (ORDER BY duration_seconds),
    2
  ) AS p95_duration_seconds
FROM run_summary
WHERE final_result_state IS NOT NULL
GROUP BY
  workspace_id,
  job_id
ORDER BY
  total_runs DESC,
  p95_duration_seconds DESC;
