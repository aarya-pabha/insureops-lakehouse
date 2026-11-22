-- Milestone 6 Unity Catalog Metric View (YAML 1.1)
-- Executed via scripts/deploy_sql.py (substituting ${catalog} and ${schema}).
-- Never hardcode insureops.underwriting in this file.

USE CATALOG ${catalog};
USE SCHEMA ${schema};

CREATE OR REPLACE VIEW ${catalog}.${schema}.mv_underwriting_kpis
WITH METRICS
LANGUAGE YAML
AS $$
version: 1.1
comment: "Governed commercial underwriting KPIs sourced from gold_underwriting_summary. Monetary totals are in native policy currency; slice or filter by currency for single-currency rollups."
source: ${catalog}.${schema}.gold_underwriting_summary

dimensions:
  - name: region
    expr: region
    display_name: Region
    comment: "Underwriting geography (e.g., EU-DE, EU-FR, US-NY)"
    synonyms:
      - geography
      - market
      - territory
  - name: policy_year
    expr: policy_year
    display_name: Policy Year
    comment: "Underwriting policy year"
    synonyms:
      - year
      - underwriting year
  - name: coverage_line
    expr: coverage_line
    display_name: Coverage Line
    comment: "Commercial insurance line of business"
    synonyms:
      - line of business
      - lob
      - product line
  - name: policy_status
    expr: policy_status
    display_name: Policy Status
    comment: "ACTIVE, CANCELLED, or ORPHAN_CLAIM"
    synonyms:
      - status
  - name: currency
    expr: currency
    display_name: Currency
    comment: "Native policy currency code (USD or EUR)"
    synonyms:
      - ccy
      - policy currency

measures:
  - name: incurred_loss_sum
    expr: SUM(total_incurred)
    display_name: Total Incurred Loss
    comment: "Sum of total_incurred in native policy currency (pre-filtered upstream in gold_underwriting_summary to VALID, APPROVED, and OVERRIDDEN claims)"
    synonyms:
      - incurred loss
      - total incurred
      - claims incurred
    format:
      type: number
      decimal_places:
        type: exact
        places: 2
  - name: written_premium_sum
    expr: SUM(written_premium)
    display_name: Written Premium
    comment: "Sum of written_premium in native policy currency (cancelled and orphan rows carry 0.00 upstream)"
    synonyms:
      - premium
      - gross written premium
    format:
      type: number
      decimal_places:
        type: exact
        places: 2
  - name: total_tiv_sum
    expr: SUM(tiv_amount)
    display_name: Total Insured Value (TIV)
    comment: "Sum of tiv_amount in native policy currency across policies"
    synonyms:
      - tiv
      - exposure
    format:
      type: number
      decimal_places:
        type: exact
        places: 2
  - name: policy_count
    expr: COUNT(DISTINCT policy_id)
    display_name: Policy Count
    comment: "Distinct count of policies in the underwriting summary"
    synonyms:
      - number of policies
      - policies
  - name: portfolio_loss_ratio
    expr: "MEASURE(incurred_loss_sum) / NULLIF(MEASURE(written_premium_sum), 0)"
    display_name: Portfolio Loss Ratio
    comment: "Composable loss ratio computed as total incurred divided by total written premium at query grain; filter by currency for single-currency accuracy"
    synonyms:
      - loss ratio
      - lr
    format:
      type: percentage
      decimal_places:
        type: exact
        places: 2
  - name: cumulative_incurred
    expr: SUM(total_incurred)
    window:
      - order: policy_year
        range: cumulative
    display_name: Cumulative Incurred Loss
    comment: "Running cumulative incurred loss ordered by policy_year in native policy currency"
    format:
      type: number
      decimal_places:
        type: exact
        places: 2
$$;

GRANT SELECT ON VIEW ${catalog}.${schema}.mv_underwriting_kpis TO `account users`;
