-- Milestone 4 Guideline RAG Chunking & Incremental 1024-d Embedding Sync
-- Executed via Databricks Jobs sql_task binding :catalog, :schema, :volume_path, :embedding_endpoint.
-- Reads Markdown underwriting manuals with wholetext => 'true', gates ai_prep_search v2.0 behind a
-- (source_path, source_modified_at) cache check so unchanged manuals incur zero LLM/embedding calls,
-- hashes deterministic (chunk_to_retrieve, chunk_to_embed), computes 1024-d vectors via ai_query only for new or
-- modified manuals, and merges into silver_guideline_chunks keeping delta.enableChangeDataFeed = true.

USE CATALOG IDENTIFIER(:catalog);
USE SCHEMA IDENTIFIER(:schema);

CREATE TABLE IF NOT EXISTS silver_guideline_chunks (
  chunk_id STRING NOT NULL,
  source_path STRING NOT NULL,
  file_name STRING NOT NULL,
  source_modified_at TIMESTAMP NOT NULL,
  chunk_position INT NOT NULL,
  chunk_to_retrieve STRING NOT NULL,
  chunk_to_embed STRING NOT NULL,
  content_hash STRING NOT NULL,
  embedding ARRAY<FLOAT> NOT NULL,
  embedded_at TIMESTAMP NOT NULL
) USING DELTA
CLUSTER BY (source_path)
TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true');

ALTER TABLE silver_guideline_chunks
SET TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true');

-- Stage raw Markdown underwriting guidelines without invoking any AI function yet.
CREATE OR REPLACE TEMP TABLE tmp_guideline_files AS
SELECT
  g._metadata.file_path AS source_path,
  g._metadata.file_name AS file_name,
  g._metadata.file_modification_time AS source_modified_at,
  g.value AS raw_text
FROM READ_FILES(
  CONCAT(RTRIM('/', :volume_path), '/guidelines'),
  format => 'text',
  wholeText => true,
  recursiveFileLookup => true,
  fileNamePattern => '*.[mM][dD]'
) AS g
WHERE LOWER(g._metadata.file_path) LIKE '%/guidelines/%.md';

-- Identify manuals that already have complete, valid 1024-d embeddings at their current timestamp.
CREATE OR REPLACE TEMP TABLE tmp_cached_guideline_files AS
SELECT
  source_path,
  source_modified_at
FROM silver_guideline_chunks
GROUP BY source_path, source_modified_at
HAVING COUNT(*) > 0
   AND COUNT_IF(embedding IS NULL OR SIZE(embedding) <> 1024) = 0;

-- Run ai_prep_search v2.0 (never ai_parse_document) ONLY on new or modified manuals.
CREATE OR REPLACE TEMP TABLE tmp_prepped_guidelines AS
SELECT
  f.source_path,
  f.file_name,
  f.source_modified_at,
  ai_prep_search(
    f.raw_text,
    MAP('version', '2.0')
  ) AS prepped
FROM tmp_guideline_files AS f
LEFT ANTI JOIN tmp_cached_guideline_files AS cached
  ON f.source_path = cached.source_path
  AND f.source_modified_at = cached.source_modified_at;

-- Capture failed ai_prep_search outputs (treating NULL, variant null, '', '{}', and '[]' as healthy).
CREATE OR REPLACE TEMP TABLE tmp_failed_guideline_files AS
SELECT
  source_path,
  file_name
FROM tmp_prepped_guidelines
WHERE prepped IS NULL
   OR NOT (
     prepped:error_status IS NULL
     OR is_variant_null(prepped:error_status)
     OR TRIM(prepped:error_status::STRING) IN ('', '{}', '[]')
   );

-- Explode ai_prep_search v2.0 document.contents array and hash deterministic chunk_to_retrieve.
CREATE OR REPLACE TEMP TABLE tmp_exploded_chunks AS
SELECT
  SHA2(
    CONCAT(p.source_path, ':', CAST(COALESCE(c.chunk_item:chunk_position::INT, c.pos) AS STRING)),
    256
  ) AS chunk_id,
  p.source_path,
  p.file_name,
  p.source_modified_at,
  COALESCE(c.chunk_item:chunk_position::INT, c.pos) AS chunk_position,
  c.chunk_item:chunk_to_retrieve::STRING AS chunk_to_retrieve,
  c.chunk_item:chunk_to_embed::STRING AS chunk_to_embed,
  SHA2(
    CONCAT_WS(
      CHAR(0),
      c.chunk_item:chunk_to_retrieve::STRING,
      c.chunk_item:chunk_to_embed::STRING
    ),
    256
  ) AS content_hash
FROM tmp_prepped_guidelines AS p
LEFT ANTI JOIN tmp_failed_guideline_files AS fail
  ON p.source_path = fail.source_path
LEFT JOIN LATERAL variant_explode_outer(p.prepped:document:contents) AS c(pos, key, chunk_item)
WHERE c.chunk_item IS NOT NULL
  AND NOT is_variant_null(c.chunk_item)
  AND NULLIF(TRIM(c.chunk_item:chunk_to_retrieve::STRING), '') IS NOT NULL
  AND NULLIF(TRIM(c.chunk_item:chunk_to_embed::STRING), '') IS NOT NULL;

-- Deduplicate reusable embeddings by (source_path, content_hash) so shifting chunks skips ai_query.
CREATE OR REPLACE TEMP TABLE tmp_reusable_embeddings AS
SELECT
  source_path,
  content_hash,
  embedding,
  embedded_at
FROM silver_guideline_chunks
WHERE embedding IS NOT NULL
  AND SIZE(embedding) = 1024
QUALIFY ROW_NUMBER() OVER (
  PARTITION BY source_path, content_hash
  ORDER BY embedded_at DESC NULLS LAST, chunk_id ASC
) = 1;

-- Sync preserved existing chunks (unchanged OR errored ai_prep) + reused/newly embedded chunks.
MERGE INTO silver_guideline_chunks AS target
USING (
  SELECT
    existing.chunk_id,
    existing.source_path,
    existing.file_name,
    existing.source_modified_at,
    existing.chunk_position,
    existing.chunk_to_retrieve,
    existing.chunk_to_embed,
    existing.content_hash,
    existing.embedding,
    existing.embedded_at
  FROM silver_guideline_chunks AS existing
  INNER JOIN tmp_guideline_files AS f
    ON existing.source_path = f.source_path
  WHERE EXISTS (
    SELECT 1
    FROM tmp_cached_guideline_files AS c
    WHERE c.source_path = existing.source_path
      AND c.source_modified_at = existing.source_modified_at
  )
     OR EXISTS (
    SELECT 1
    FROM tmp_failed_guideline_files AS fail
    WHERE fail.source_path = existing.source_path
  )

  UNION ALL

  SELECT
    e.chunk_id,
    e.source_path,
    e.file_name,
    e.source_modified_at,
    e.chunk_position,
    e.chunk_to_retrieve,
    e.chunk_to_embed,
    e.content_hash,
    CASE
      WHEN reused.embedding IS NOT NULL THEN reused.embedding
      ELSE CAST(ai_query(:embedding_endpoint, e.chunk_to_embed) AS ARRAY<FLOAT>)
    END AS embedding,
    CASE
      WHEN reused.embedding IS NOT NULL THEN reused.embedded_at
      ELSE CURRENT_TIMESTAMP()
    END AS embedded_at
  FROM tmp_exploded_chunks AS e
  LEFT JOIN tmp_reusable_embeddings AS reused
    ON e.source_path = reused.source_path
   AND e.content_hash = reused.content_hash
) AS src
ON target.chunk_id = src.chunk_id
WHEN MATCHED AND (
  target.content_hash <> src.content_hash
  OR target.source_modified_at <> src.source_modified_at
  OR target.embedding IS NULL
  OR SIZE(target.embedding) <> 1024
) THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
WHEN NOT MATCHED BY SOURCE THEN DELETE;

-- Fail loudly after preserving prior chunks if any modified manual errored in ai_prep_search.
SELECT assert_true(
  COUNT(*) = 0,
  CONCAT(
    'ai_prep_search failed for ',
    CAST(COUNT(*) AS STRING),
    ' manual(s); previous chunks preserved for: ',
    ARRAY_JOIN(COLLECT_LIST(file_name), ', ')
  )
)
FROM tmp_failed_guideline_files;
