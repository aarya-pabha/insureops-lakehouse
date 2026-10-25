# InsureOps Lakehouse Data Dictionary & Metric Catalog

This document serves as the self-service business glossary, catalog schema reference, and AI/BI Genie enablement documentation.

---

## 1. Unity Catalog Namespace Hierarchy

- **Catalog**: `insureops` (Production) / `insureops_dev` (Development)
- **Schema**: `underwriting`
- **Volume**: `raw_landing`

---

## 2. Table Schemas & Lineage

### Silver Layer: `insureops.underwriting.silver_claims`
| Column Name | Data Type | Nullable | Description | Governance / Masking |
| :--- | :--- | :--- | :--- | :--- |
| `claim_id` | STRING | No | Unique identifier for the claim event | None |
| `policy_id` | STRING | No | Foreign key referencing policy submission | None |
| `date_of_loss` | DATE | No | Date on which the insured loss occurred | None |
| `claimant_ssn` | STRING | Yes | Social security number or tax ID of claimant | **Masked** via `mask_pii()` UDF |
| `policy_region` | STRING | No | Geographic region (e.g., UK, DE, FR) | **Filtered** via `filter_eu_regions()` |
| `paid_amount` | DECIMAL(12,2) | No | Cumulative indemnity and expense paid | None |
| `reserve_amount` | DECIMAL(12,2) | No | Outstanding actuarial reserve | None |
| `incurred_amount`| DECIMAL(12,2) | No | Total incurred amount (`paid + reserve`) | None |
| `raw_payload` | VARIANT | Yes | Semi-structured JSON from LLM extraction | Variant Shredding enabled |

---

## 3. Core Business Metric Definitions (Unity Catalog Metric Views)

### `mv_underwriting_kpis`
- **Total Incurred Claims**: `SUM(incurred_amount)`
- **Total Earned Premium**: `SUM(gross_premium)`
- **Loss Ratio**: `SUM(incurred_amount) / NULLIF(SUM(gross_premium), 0)`
  - *Target*: Commercial Property < 65%, Casualty < 70%.

---

## 4. AI/BI Genie Enablement Guide

- **Configured Synonyms**:
  - `TIV` $\rightarrow$ Total Insured Value
  - `Loss Ratio` $\rightarrow$ Incurred claims divided by gross premium
  - `Carrier` $\rightarrow$ Insurance underwriting company (e.g., Allianz, Zurich, AXA)
- **Primary / Foreign Keys**:
  - `silver_claims.policy_id` references `silver_policy_submissions.policy_id` (RELY enabled).
