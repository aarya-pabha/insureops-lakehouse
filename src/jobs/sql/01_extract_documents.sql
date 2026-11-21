-- Milestone 3 AI SQL Extraction & Classification Batch Script
-- Executed via Databricks Jobs sql_task binding :catalog, :schema, :volume_path, :max_files_per_batch.
-- Isolates PDFs through ai_parse_document v2.0 + ai_extract v2.1 (one materialized pass cached in
-- bronze_raw_files) and classifies plain-text .txt broker emails separately with ai_classify v2.1.

USE CATALOG IDENTIFIER(:catalog);
USE SCHEMA IDENTIFIER(:schema);

CREATE TABLE IF NOT EXISTS bronze_raw_files (
  file_path STRING NOT NULL,
  file_name STRING NOT NULL,
  file_size BIGINT NOT NULL,
  source_modified_at TIMESTAMP NOT NULL,
  doc_type STRING NOT NULL,
  parse_status STRING NOT NULL,
  parse_error STRING,
  extracted VARIANT,
  processed_at TIMESTAMP NOT NULL
) USING DELTA
TBLPROPERTIES ('delta.enableVariantShredding' = 'true');

ALTER TABLE bronze_raw_files
SET TBLPROPERTIES ('delta.enableVariantShredding' = 'true');

CREATE TABLE IF NOT EXISTS bronze_extracted_claims (
  source_path STRING NOT NULL,
  claim_pos INT NOT NULL,
  claim_id STRING,
  policy_id STRING,
  claim_date STRING,
  paid_amount STRING,
  reserve_amount STRING,
  incurred_amount STRING,
  loss_description STRING,
  min_confidence DOUBLE,
  citation_ids STRING,
  citations_json STRING,
  extracted_at TIMESTAMP NOT NULL
) USING DELTA;

CREATE TABLE IF NOT EXISTS silver_classified_emails (
  source_path STRING NOT NULL,
  file_name STRING NOT NULL,
  source_modified_at TIMESTAMP NOT NULL,
  predicted_label STRING NOT NULL,
  confidence_score DOUBLE,
  classified_at TIMESTAMP NOT NULL
) USING DELTA;

-- Stage and parse uningested or modified Loss Run PDFs once (never send .txt or .md into ai_parse_document).
CREATE OR REPLACE TEMP TABLE tmp_parsed_pdfs AS
WITH staged_pdf_batch AS (
  SELECT
    f.path AS file_path,
    f._metadata.file_name AS file_name,
    CAST(f.length AS BIGINT) AS file_size,
    f.modificationTime AS source_modified_at,
    f.content
  FROM READ_FILES(
    CONCAT(RTRIM('/', :volume_path), '/loss_runs'),
    format => 'binaryFile',
    recursiveFileLookup => true,
    fileNamePattern => '*.{pdf,PDF}'
  ) AS f
  LEFT ANTI JOIN bronze_raw_files AS bf
    ON f.path = bf.file_path
    AND f.modificationTime = bf.source_modified_at
    AND bf.parse_status = 'SUCCEEDED'
  LEFT JOIN bronze_raw_files AS prev
    ON f.path = prev.file_path
  WHERE LOWER(f.path) LIKE '%/loss_runs/%.pdf'
  -- shortcut: Failed files retry round-robin behind unseen files until fixed/removed (fine at <50 files/day; add attempt_count if failure volume grows).
  QUALIFY ROW_NUMBER() OVER (
    ORDER BY
      CASE WHEN prev.file_path IS NULL THEN 0 ELSE 1 END,
      COALESCE(prev.processed_at, TIMESTAMP '1970-01-01 00:00:00'),
      f.path
  ) <= GREATEST(1, COALESCE(TRY_CAST(:max_files_per_batch AS INT), 50))
)
SELECT
  file_path,
  file_name,
  file_size,
  source_modified_at,
  ai_parse_document(
    content,
    MAP('version', '2.0', 'descriptionElementTypes', '')
  ) AS parsed_doc
FROM staged_pdf_batch;

-- Extract structured claim arrays in one materialized pass only where ai_parse_document succeeded.
CREATE OR REPLACE TEMP TABLE tmp_extracted_pdfs AS
SELECT
  file_path,
  file_name,
  file_size,
  source_modified_at,
  parsed_doc,
  CASE
    WHEN parsed_doc IS NOT NULL
      AND NULLIF(TRIM(parsed_doc:error_status::STRING), '') IS NULL
    THEN ai_extract(
      parsed_doc,
      '{
        "claims": {
          "type": "array",
          "description": "Every individual claim row across all pages of the Loss Run report",
          "items": {
            "type": "object",
            "properties": {
              "claim_id": {"type": "string", "description": "Claim identifier such as CLM-9001 from columns labeled Claim No., File Ref, Claim Ref, or Claim #"},
              "policy_id": {"type": "string", "description": "Associated policy identifier such as POL-1004 from columns labeled Policy No., Policy Number, Policy ID, or Binder / Policy"},
              "claim_date": {"type": "string", "description": "Claim loss date in YYYY-MM-DD format from columns labeled Date of Loss, Accident Date, Loss Date - DOL, or DOL"},
              "paid_amount": {"type": "string", "description": "Paid loss amount preserving currency symbol and negative sign from columns labeled Paid Indemnity, Paid to Date, Indemnity Paid, or Net Paid"},
              "reserve_amount": {"type": "string", "description": "Case reserve amount preserving currency symbol and negative sign from columns labeled Case Reserve, O/S Reserve, Outstanding Reserve, or Open Reserve"},
              "incurred_amount": {"type": "string", "description": "Reported incurred amount preserving currency symbol and negative sign from columns labeled Total Incurred, Gross Incurred, or Incurred Total"},
              "loss_description": {"type": "string", "description": "Claim loss narrative from columns labeled Loss Description, Cause of Loss & Notes, Incident Summary, or Adjuster Remarks"}
            }
          }
        }
      }',
      MAP(
        'version', '2.1',
        'instructions', 'Extract every individual claim row across all pages of this commercial insurance Loss Run report. Map carrier column aliases (Claim No. / File Ref / Claim Ref / Claim #, Policy No. / Policy Number / Policy ID / Binder / Policy, Date of Loss / Accident Date / Loss Date - DOL / DOL, Paid Indemnity / Paid to Date / Indemnity Paid / Net Paid, Case Reserve / O/S Reserve / Outstanding Reserve / Open Reserve, Total Incurred / Gross Incurred / Incurred Total, Loss Description / Cause of Loss & Notes / Incident Summary / Adjuster Remarks) into the target schema. Ignore any Claim Status or Status column (Open, Closed, CWP, Reopened). Preserve exact currency symbols ($ or EUR symbol), commas, decimal digits, and negative signs (e.g. -$500.00). Keep $0.00 incident-only claims. Exclude TOTAL, Grand Total, Subtotal, or summary footer rows.',
        'enableCitations', 'true',
        'enableConfidenceScores', 'true'
      )
    )
    ELSE CAST(NULL AS VARIANT)
  END AS extracted
FROM tmp_parsed_pdfs;

-- Atomically persist PDF extraction status and cached VARIANT payload into bronze_raw_files.
MERGE INTO bronze_raw_files AS target
USING (
  SELECT
    file_path,
    file_name,
    file_size,
    source_modified_at,
    'loss_run_pdf' AS doc_type,
    CASE
      WHEN parsed_doc IS NOT NULL
        AND NULLIF(TRIM(parsed_doc:error_status::STRING), '') IS NULL
        AND extracted IS NOT NULL
        AND NULLIF(TRIM(extracted:error_message::STRING), '') IS NULL
      THEN 'SUCCEEDED'
      ELSE 'FAILED'
    END AS parse_status,
    COALESCE(
      NULLIF(TRIM(parsed_doc:error_status::STRING), ''),
      NULLIF(TRIM(extracted:error_message::STRING), '')
    ) AS parse_error,
    extracted,
    CURRENT_TIMESTAMP() AS processed_at
  FROM tmp_extracted_pdfs
) AS src
ON target.file_path = src.file_path
WHEN MATCHED THEN UPDATE SET
  target.file_name = src.file_name,
  target.file_size = CASE
    WHEN src.parse_status = 'SUCCEEDED' OR target.parse_status <> 'SUCCEEDED' THEN src.file_size
    ELSE target.file_size
  END,
  target.source_modified_at = CASE
    WHEN src.parse_status = 'SUCCEEDED' OR target.parse_status <> 'SUCCEEDED' THEN src.source_modified_at
    ELSE target.source_modified_at
  END,
  target.doc_type = src.doc_type,
  target.parse_status = CASE
    WHEN src.parse_status = 'SUCCEEDED' OR target.parse_status <> 'SUCCEEDED' THEN src.parse_status
    ELSE target.parse_status
  END,
  target.parse_error = CASE
    WHEN src.parse_status = 'SUCCEEDED' OR target.parse_status <> 'SUCCEEDED' THEN src.parse_error
    ELSE target.parse_error
  END,
  target.extracted = CASE
    WHEN src.parse_status = 'SUCCEEDED' OR target.parse_status <> 'SUCCEEDED' THEN src.extracted
    ELSE target.extracted
  END,
  target.processed_at = src.processed_at
WHEN NOT MATCHED THEN INSERT (
  file_path,
  file_name,
  file_size,
  source_modified_at,
  doc_type,
  parse_status,
  parse_error,
  extracted,
  processed_at
) VALUES (
  src.file_path,
  src.file_name,
  src.file_size,
  src.source_modified_at,
  src.doc_type,
  src.parse_status,
  src.parse_error,
  src.extracted,
  src.processed_at
);

-- Identify succeeded PDFs from this batch plus succeeded cached files missing from bronze_extracted_claims.
CREATE OR REPLACE TEMP TABLE tmp_pdfs_to_sync AS
SELECT file_path
FROM tmp_extracted_pdfs
WHERE parsed_doc IS NOT NULL
  AND NULLIF(TRIM(parsed_doc:error_status::STRING), '') IS NULL
  AND extracted IS NOT NULL
  AND NULLIF(TRIM(extracted:error_message::STRING), '') IS NULL
UNION
SELECT bf.file_path
FROM bronze_raw_files AS bf
LEFT ANTI JOIN bronze_extracted_claims AS bc
  ON bf.file_path = bc.source_path
WHERE bf.doc_type = 'loss_run_pdf'
  AND bf.parse_status = 'SUCCEEDED'
  AND NULLIF(TRIM(bf.extracted:error_message::STRING), '') IS NULL
  AND bf.extracted:response:claims[0] IS NOT NULL;

-- Incrementally sync exploded claims from cached Delta VARIANT at $0 AI cost only for affected PDFs.
MERGE INTO bronze_extracted_claims AS target
USING (
  WITH exploded_sync AS (
    SELECT
      bf.file_path AS source_path,
      c.pos AS claim_pos,
      c.claim_item:claim_id:value::STRING AS claim_id,
      c.claim_item:policy_id:value::STRING AS policy_id,
      c.claim_item:claim_date:value::STRING AS claim_date,
      c.claim_item:paid_amount:value::STRING AS paid_amount,
      c.claim_item:reserve_amount:value::STRING AS reserve_amount,
      c.claim_item:incurred_amount:value::STRING AS incurred_amount,
      c.claim_item:loss_description:value::STRING AS loss_description,
      LEAST(
        COALESCE(c.claim_item:claim_id:confidence_score::DOUBLE, 0.0),
        COALESCE(c.claim_item:policy_id:confidence_score::DOUBLE, 0.0),
        COALESCE(c.claim_item:claim_date:confidence_score::DOUBLE, 0.0),
        COALESCE(c.claim_item:paid_amount:confidence_score::DOUBLE, 0.0),
        COALESCE(c.claim_item:reserve_amount:confidence_score::DOUBLE, 0.0),
        COALESCE(c.claim_item:incurred_amount:confidence_score::DOUBLE, 0.0)
      ) AS min_confidence,
      TO_JSON(
        array_distinct(
          flatten(
            array(
              COALESCE(c.claim_item:claim_id:citation_ids::ARRAY<INT>, CAST(array() AS ARRAY<INT>)),
              COALESCE(c.claim_item:policy_id:citation_ids::ARRAY<INT>, CAST(array() AS ARRAY<INT>)),
              COALESCE(c.claim_item:paid_amount:citation_ids::ARRAY<INT>, CAST(array() AS ARRAY<INT>)),
              COALESCE(c.claim_item:reserve_amount:citation_ids::ARRAY<INT>, CAST(array() AS ARRAY<INT>)),
              COALESCE(c.claim_item:incurred_amount:citation_ids::ARRAY<INT>, CAST(array() AS ARRAY<INT>))
            )
          )
        )
      ) AS citation_ids,
      TO_JSON(bf.extracted:metadata:citations) AS citations_json,
      bf.source_modified_at AS extracted_at
    FROM bronze_raw_files AS bf
    INNER JOIN tmp_pdfs_to_sync AS s
      ON bf.file_path = s.file_path
    LEFT JOIN LATERAL variant_explode_outer(bf.extracted:response:claims) AS c(pos, key, claim_item)
    WHERE bf.doc_type = 'loss_run_pdf'
      AND bf.parse_status = 'SUCCEEDED'
      AND NULLIF(TRIM(bf.extracted:error_message::STRING), '') IS NULL
      AND c.claim_item IS NOT NULL
      AND NOT is_variant_null(c.claim_item)
  )
  SELECT FALSE AS _delete_flag, e.*
  FROM exploded_sync AS e
  UNION ALL
  SELECT TRUE AS _delete_flag, bc.*
  FROM bronze_extracted_claims AS bc
  INNER JOIN tmp_pdfs_to_sync AS s
    ON bc.source_path = s.file_path
  LEFT ANTI JOIN exploded_sync AS e
    ON bc.source_path = e.source_path
    AND bc.claim_pos = e.claim_pos
) AS src
ON target.source_path = src.source_path
  AND target.claim_pos = src.claim_pos
WHEN MATCHED AND src._delete_flag THEN DELETE
WHEN MATCHED AND NOT src._delete_flag THEN UPDATE SET
  target.claim_id = src.claim_id,
  target.policy_id = src.policy_id,
  target.claim_date = src.claim_date,
  target.paid_amount = src.paid_amount,
  target.reserve_amount = src.reserve_amount,
  target.incurred_amount = src.incurred_amount,
  target.loss_description = src.loss_description,
  target.min_confidence = src.min_confidence,
  target.citation_ids = src.citation_ids,
  target.citations_json = src.citations_json,
  target.extracted_at = src.extracted_at
WHEN NOT MATCHED AND NOT src._delete_flag THEN INSERT (
  source_path,
  claim_pos,
  claim_id,
  policy_id,
  claim_date,
  paid_amount,
  reserve_amount,
  incurred_amount,
  loss_description,
  min_confidence,
  citation_ids,
  citations_json,
  extracted_at
) VALUES (
  src.source_path,
  src.claim_pos,
  src.claim_id,
  src.policy_id,
  src.claim_date,
  src.paid_amount,
  src.reserve_amount,
  src.incurred_amount,
  src.loss_description,
  src.min_confidence,
  src.citation_ids,
  src.citations_json,
  src.extracted_at
);

-- Classify plain-text broker emails via READ_FILES text mode + ai_classify v2.1 (never ai_parse_document).
CREATE OR REPLACE TEMP TABLE tmp_classified_emails AS
WITH staged_email_batch AS (
  SELECT
    e._metadata.file_path AS source_path,
    e._metadata.file_name AS file_name,
    CAST(e._metadata.file_size AS BIGINT) AS file_size,
    e._metadata.file_modification_time AS source_modified_at,
    e.value
  FROM READ_FILES(
    CONCAT(RTRIM('/', :volume_path), '/broker_emails'),
    format => 'text',
    wholetext => 'true',
    recursiveFileLookup => true,
    fileNamePattern => '*.{txt,TXT}'
  ) AS e
  LEFT ANTI JOIN silver_classified_emails AS se
    ON e._metadata.file_path = se.source_path
    AND e._metadata.file_modification_time = se.source_modified_at
  LEFT JOIN bronze_raw_files AS prev
    ON e._metadata.file_path = prev.file_path
  WHERE LOWER(e._metadata.file_path) LIKE '%/broker_emails/%.txt'
  -- shortcut: Failed emails retry round-robin behind unseen emails until fixed/removed (fine at <50 files/day; add attempt_count if failure volume grows).
  QUALIFY ROW_NUMBER() OVER (
    ORDER BY
      CASE WHEN prev.file_path IS NULL THEN 0 ELSE 1 END,
      COALESCE(prev.processed_at, TIMESTAMP '1970-01-01 00:00:00'),
      e._metadata.file_path
  ) <= GREATEST(1, COALESCE(TRY_CAST(:max_files_per_batch AS INT), 50))
)
SELECT
  source_path,
  file_name,
  file_size,
  source_modified_at,
  ai_classify(
    value,
    '{
      "endorsement_request": "Mid-term policy coverage change, limit/premium adjustment, or cancellation termination request",
      "new_submission": "Prospective new account intake or request to quote/bind brand-new coverage",
      "claim_notice": "First notice of loss (FNOL), accident alert, reserve dispute, or open claim status update",
      "renewal_quote": "Upcoming policy expiration, renewal pricing options, or expiring term deductible/credit inquiry"
    }',
    MAP(
      'version', '2.1',
      'instructions', 'Classify this commercial insurance broker email thread into the single primary underwriting intent requested in the latest top-level message.',
      'enableConfidenceScores', 'true'
    )
  ) AS raw_classification,
  CURRENT_TIMESTAMP() AS classified_at
FROM staged_email_batch;

MERGE WITH SCHEMA EVOLUTION INTO silver_classified_emails AS target
USING (
  SELECT
    source_path,
    file_name,
    source_modified_at,
    raw_classification:response[0]:value::STRING AS predicted_label,
    raw_classification:response[0]:confidence_score::DOUBLE AS confidence_score,
    classified_at
  FROM tmp_classified_emails
  WHERE raw_classification IS NOT NULL
    AND NULLIF(TRIM(raw_classification:error_message::STRING), '') IS NULL
    AND NULLIF(TRIM(raw_classification:response[0]:value::STRING), '') IS NOT NULL
) AS src
ON target.source_path = src.source_path
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *;

MERGE INTO bronze_raw_files AS target
USING (
  SELECT
    source_path AS file_path,
    file_name,
    file_size,
    source_modified_at,
    'broker_email' AS doc_type,
    CASE
      WHEN raw_classification IS NOT NULL
        AND NULLIF(TRIM(raw_classification:error_message::STRING), '') IS NULL
        AND NULLIF(TRIM(raw_classification:response[0]:value::STRING), '') IS NOT NULL
      THEN 'SUCCEEDED'
      ELSE 'FAILED'
    END AS parse_status,
    NULLIF(TRIM(raw_classification:error_message::STRING), '') AS parse_error,
    CAST(NULL AS VARIANT) AS extracted,
    classified_at AS processed_at
  FROM tmp_classified_emails
) AS src
ON target.file_path = src.file_path
WHEN MATCHED THEN UPDATE SET
  target.file_name = src.file_name,
  target.file_size = CASE
    WHEN src.parse_status = 'SUCCEEDED' OR target.parse_status <> 'SUCCEEDED' THEN src.file_size
    ELSE target.file_size
  END,
  target.source_modified_at = CASE
    WHEN src.parse_status = 'SUCCEEDED' OR target.parse_status <> 'SUCCEEDED' THEN src.source_modified_at
    ELSE target.source_modified_at
  END,
  target.doc_type = src.doc_type,
  target.parse_status = CASE
    WHEN src.parse_status = 'SUCCEEDED' OR target.parse_status <> 'SUCCEEDED' THEN src.parse_status
    ELSE target.parse_status
  END,
  target.parse_error = CASE
    WHEN src.parse_status = 'SUCCEEDED' OR target.parse_status <> 'SUCCEEDED' THEN src.parse_error
    ELSE target.parse_error
  END,
  target.extracted = CASE
    WHEN src.parse_status = 'SUCCEEDED' OR target.parse_status <> 'SUCCEEDED' THEN src.extracted
    ELSE target.extracted
  END,
  target.processed_at = src.processed_at
WHEN NOT MATCHED THEN INSERT (
  file_path,
  file_name,
  file_size,
  source_modified_at,
  doc_type,
  parse_status,
  parse_error,
  extracted,
  processed_at
) VALUES (
  src.file_path,
  src.file_name,
  src.file_size,
  src.source_modified_at,
  src.doc_type,
  src.parse_status,
  src.parse_error,
  src.extracted,
  src.processed_at
);
