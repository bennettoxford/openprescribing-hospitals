-- Build a read-only inventory of WHO DDD comments and combined-product records.
-- Unknown entries are reported for review; this query does not change source data.

WITH
who_comment_inventory AS (
  SELECT
    TRIM(ddd_comment) AS ddd_comment,
    COUNT(*) AS source_rows
  FROM `{{ PROJECT_ID }}.{{ DATASET_ID }}.{{ WHO_DDD_TABLE_ID }}`
  WHERE ddd_comment IS NOT NULL
    AND TRIM(ddd_comment) != ''
  GROUP BY TRIM(ddd_comment)
),
refers_to_mappings AS (
  SELECT DISTINCT LOWER(TRIM(ddd_comment)) AS normalized_comment
  FROM `{{ PROJECT_ID }}.{{ DATASET_ID }}.{{ DDD_REFERS_TO_TABLE_ID }}`
),
expressed_as_mappings AS (
  SELECT DISTINCT LOWER(TRIM(ddd_comment)) AS normalized_comment
  FROM `{{ PROJECT_ID }}.{{ DATASET_ID }}.{{ VMP_EXPRESSED_AS_TABLE_ID }}`
),
classified_comments AS (
  SELECT
    'comment' AS record_type,
    inventory.ddd_comment AS item,
    inventory.source_rows,
    CASE
      WHEN LOWER(inventory.ddd_comment) IN (
        'refers to cefoperazone',
        'refers to cyclothiazide',
        'refers to etidronic acid',
        'refers to fenofibric acid',
        'refers to mefruside',
        'refers to methyclothiazide',
        'refers to panipenem',
        'refers to propyphenazone',
        'refers to quinethazone',
        'refers to trichlormethiazide'
      ) THEN 'known_excluded'
      WHEN LOWER(inventory.ddd_comment) = 'refers to sc injection'
        THEN 'special_case'
      WHEN LOWER(inventory.ddd_comment) IN (
        'independent of strength',
        'course dose'
      ) OR STARTS_WITH(LOWER(inventory.ddd_comment), 'atc code altered from')
        THEN 'supported_default'
      WHEN LOWER(inventory.ddd_comment) IN (
        'lipid formulations',
        'erythromycin ethylsuccinate tablets'
      ) OR REGEXP_CONTAINS(
        LOWER(inventory.ddd_comment),
        r'\b(gel|spray|patch|depot|microcryst)\b'
      ) OR LOWER(inventory.ddd_comment) LIKE '%vaginal ring%'
        THEN 'supported_route_specific'
      WHEN STARTS_WITH(LOWER(inventory.ddd_comment), 'refers to ')
        THEN IF(refers.normalized_comment IS NULL, 'unmapped_refers_to', 'supported_refers_to')
      WHEN STARTS_WITH(LOWER(inventory.ddd_comment), 'expressed as ')
        OR LOWER(inventory.ddd_comment) IN ('anti xa', 'fe', 'fe2+')
        THEN IF(expressed.normalized_comment IS NULL, 'unmapped_expressed_as', 'supported_expressed_as')
      ELSE 'unclassified'
    END AS status
  FROM who_comment_inventory AS inventory
  LEFT JOIN refers_to_mappings AS refers
    ON LOWER(inventory.ddd_comment) = refers.normalized_comment
  LEFT JOIN expressed_as_mappings AS expressed
    ON LOWER(inventory.ddd_comment) = expressed.normalized_comment
),
blank_comment_snapshot AS (
  SELECT
    'comment' AS record_type,
    '(blank or NULL WHO DDD comment)' AS item,
    COUNT(*) AS source_rows,
    'blank_comment' AS status
  FROM `{{ PROJECT_ID }}.{{ DATASET_ID }}.{{ WHO_DDD_TABLE_ID }}`
  WHERE ddd_comment IS NULL OR TRIM(ddd_comment) = ''
),
source_combined_products AS (
  SELECT DISTINCT
    atc_code,
    brand_name,
    form,
    route,
    ddd_ud_value,
    ddd_converted_value,
    ddd_converted_unit
  FROM `{{ PROJECT_ID }}.{{ DATASET_ID }}.{{ WHO_DDD_COMBINED_PRODUCTS_TABLE_ID }}`
),
logic_combined_products AS (
  SELECT DISTINCT
    atc_code,
    brand_name,
    form,
    route,
    ddd_ud_value,
    ddd_converted_value,
    ddd_converted_unit
  FROM `{{ PROJECT_ID }}.{{ DATASET_ID }}.{{ DDD_COMBINED_PRODUCTS_LOGIC_TABLE_ID }}`
),
combined_product_coverage AS (
  SELECT
    'combined_product' AS record_type,
    CONCAT(
      'ATC=', source.atc_code,
      '; brand=', COALESCE(source.brand_name, '(none)'),
      '; form=', COALESCE(source.form, '(none)'),
      '; route=', COALESCE(source.route, '(none)'),
      '; DDD=', COALESCE(CAST(source.ddd_ud_value AS STRING), '(none)'),
      '; converted=', COALESCE(CAST(source.ddd_converted_value AS STRING), '(none)'),
      ' ', COALESCE(source.ddd_converted_unit, '')
    ) AS item,
    1 AS source_rows,
    IF(logic.atc_code IS NULL, 'unmatched_combined_product', 'matched_combined_product') AS status
  FROM source_combined_products AS source
  LEFT JOIN logic_combined_products AS logic
    ON source.atc_code = logic.atc_code
    AND COALESCE(source.brand_name, '') = COALESCE(logic.brand_name, '')
    AND COALESCE(source.form, '') = COALESCE(logic.form, '')
    AND COALESCE(source.route, '') = COALESCE(logic.route, '')
    AND COALESCE(ROUND(source.ddd_ud_value, 6), -1.0) = COALESCE(ROUND(logic.ddd_ud_value, 6), -1.0)
    AND COALESCE(ROUND(source.ddd_converted_value, 6), -1.0) = COALESCE(ROUND(logic.ddd_converted_value, 6), -1.0)
    AND COALESCE(source.ddd_converted_unit, '') = COALESCE(logic.ddd_converted_unit, '')
)

SELECT * FROM classified_comments
UNION ALL
SELECT * FROM blank_comment_snapshot
UNION ALL
SELECT * FROM combined_product_coverage
