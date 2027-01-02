CREATE OR REPLACE TABLE
  `{{ PROJECT_ID }}.{{ DATASET_ID }}.{{ DDD_DMD_VALIDATION_TABLE_ID }}`
CLUSTER BY comparison_status, vmp_code
AS

WITH dcl_one_per_vmp AS (
  SELECT
    vmp_code,
    selected_ddd_value,
    selected_ddd_unit,
    selected_ddd_route_code,
    selected_ddd_comment,
    can_calculate_ddd,
    ddd_calculation_logic
  FROM `{{ PROJECT_ID }}.{{ DATASET_ID }}.{{ DDD_CALCULATION_LOGIC_TABLE_ID }}`
  QUALIFY ROW_NUMBER() OVER (
    PARTITION BY vmp_code
    ORDER BY
      can_calculate_ddd DESC,
      selected_ddd_value IS NOT NULL DESC,
      selected_ddd_comment IS NOT NULL DESC
  ) = 1
),

dmd_ddd_rows AS (
  SELECT
    supp.vmp_code,
    vmp.vmp_name,
    supp.atc_code,
    supp.ddd AS dmd_ddd_value,
    supp.ddd_uom AS dmd_ddd_uom_code,
    uom.description AS dmd_ddd_unit,
    dcl.selected_ddd_value AS who_ddd_value,
    dcl.selected_ddd_unit AS who_ddd_unit,
    dcl.selected_ddd_route_code AS who_route_code,
    dcl.can_calculate_ddd,
    dcl.ddd_calculation_logic,
    EXISTS (
      SELECT 1
      FROM UNNEST(vmp.atcs) AS mapped_atc
      WHERE mapped_atc.atc_code = supp.atc_code
    ) AS atc_is_mapped
  FROM `{{ PROJECT_ID }}.{{ DATASET_ID }}.{{ DMD_SUPP_TABLE_ID }}` AS supp
  LEFT JOIN `{{ PROJECT_ID }}.{{ DATASET_ID }}.{{ DMD_UOM_TABLE_ID }}` AS uom
    ON supp.ddd_uom = uom.uom_code
  LEFT JOIN `{{ PROJECT_ID }}.{{ DATASET_ID }}.{{ VMP_TABLE_ID }}` AS vmp
    ON supp.vmp_code = vmp.vmp_code
  LEFT JOIN dcl_one_per_vmp AS dcl
    ON supp.vmp_code = dcl.vmp_code
  WHERE supp.ddd IS NOT NULL
),

unit_conversion_rules AS (
  {{ ddd_unit_conversion_rules_sql }}
),

converted AS (
  SELECT
    dmd_ddd_rows.*,
    rules.conversion_factor,
    CASE
      WHEN dmd_ddd_rows.atc_is_mapped
      THEN dmd_ddd_rows.dmd_ddd_value * rules.conversion_factor
      ELSE NULL
    END AS dmd_ddd_in_who_unit
  FROM dmd_ddd_rows
  LEFT JOIN unit_conversion_rules AS rules
    ON LOWER(TRIM(dmd_ddd_rows.dmd_ddd_unit)) = rules.dmd_unit
    AND LOWER(TRIM(dmd_ddd_rows.who_ddd_unit)) = rules.who_unit
)

SELECT
  vmp_code,
  vmp_name,
  atc_code,
  dmd_ddd_value,
  dmd_ddd_uom_code,
  dmd_ddd_unit,
  who_ddd_value,
  who_ddd_unit,
  who_route_code,
  atc_is_mapped,
  can_calculate_ddd,
  ddd_calculation_logic,
  conversion_factor,
  dmd_ddd_in_who_unit,
  CASE
    WHEN dmd_ddd_in_who_unit IS NOT NULL
      AND who_ddd_value IS NOT NULL
    THEN ABS(dmd_ddd_in_who_unit - who_ddd_value)
    ELSE NULL
  END AS absolute_difference,
  SAFE_DIVIDE(
    ABS(dmd_ddd_in_who_unit - who_ddd_value),
    ABS(who_ddd_value)
  ) * 100 AS relative_difference_percent,
  CASE
    WHEN atc_code IS NULL THEN 'missing_dmd_atc'
    WHEN NOT atc_is_mapped THEN 'atc_not_in_vmp_mapping'
    WHEN who_ddd_value IS NULL THEN 'missing_who_ddd'
    WHEN dmd_ddd_unit IS NULL THEN 'unknown_dmd_unit'
    WHEN who_ddd_unit IS NULL THEN 'missing_who_unit'
    WHEN conversion_factor IS NULL THEN 'unsupported_unit_conversion'
    WHEN ROUND(dmd_ddd_in_who_unit, 6) = ROUND(who_ddd_value, 6)
      THEN 'match'
    ELSE 'mismatch'
  END AS comparison_status
FROM converted
