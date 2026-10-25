# Sample Data Landing Zone

This directory provides guidelines and placeholders for mock semi-structured and unstructured data files required for the **InsureOps Lakehouse** pipeline:

1. **Policy Submissions (`csv/`, `json/`)**:
   - Mock carrier policy submission feeds ingested via Auto Loader into `bronze_policy_submissions`.

2. **Loss Runs (`pdf/`)**:
   - Sample scanned and digital loss runs with varying table structures and footers for extraction via `ai_parse_document()` and `ai_query()`.

3. **Statements of Values (`xlsx/`, `csv/`)**:
   - Building addresses, construction types, and Total Insured Value (TIV) schedules.

4. **Broker Inquiries (`eml/`, `txt/`)**:
   - Unstructured email text classified using `ai_classify()`.

### Syncing to Databricks Unity Catalog Volume:
Files placed here can be synced directly to the workspace Volume using the Databricks CLI:
```bash
databricks fs cp -r ./data/samples/ dbfs:/Volumes/insureops/underwriting/raw_landing/
```
