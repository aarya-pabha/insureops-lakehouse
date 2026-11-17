# Sample commercial underwriting inputs

Local generators populate synthetic commercial property and casualty fixtures in `data/samples/` (excluded from Git via `.gitignore`). Upload these fixtures to the Unity Catalog Volume in your target environment before running Milestone 2 and Milestone 3 ingestion pipelines.

## Planned directory structure (Milestone 1+)

```text
data/samples/
├── policies/
│   ├── policies_initial.csv         # 12 synthetic commercial policy submissions
│   └── policies_endorsements.csv    # 6 mid-term UPDATE, DELETE, and out-of-order test events
├── sov_assets/
│   └── sov_schedule.csv             # 18 Statement of Values asset locations (Bldg, Contents, BI)
├── loss_runs/                       # 4 synthetic carrier loss run PDFs (ai_parse_document + ai_extract v2.1)
├── broker_emails/                   # 8 balanced broker email .txt files (ai_classify routing)
└── guidelines/                      # 4 underwriting guideline .md manuals (chunked and embedded for RAG)
```

## Target Volume upload command (dev)

Upload local fixtures into your isolated `dev` Volume path (`insureops_dev.underwriting.raw_landing`) rather than `prod`:

```powershell
databricks fs cp -r --overwrite ./data/samples/ dbfs:/Volumes/insureops_dev/underwriting/raw_landing/ --profile dev
```

For Milestone 1 automation, `scripts/upload_samples.py` (`M1`) uploads only the data subdirectories so `data/samples/README.md` stays out of the Volume root.

Verify uploaded files cleanly via Databricks CLI:

```powershell
databricks fs ls dbfs:/Volumes/insureops_dev/underwriting/raw_landing --profile dev
```
