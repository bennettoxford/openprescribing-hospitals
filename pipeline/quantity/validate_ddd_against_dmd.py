"""Compare dm+d supplementary DDDs with the selected WHO DDD values."""
from pathlib import Path

from jinja2 import Template
from prefect import flow, get_run_logger

from pipeline.dmd.extracts import TABLE_IDS
from pipeline.setup import config
from pipeline.utils.utils import get_bigquery_client


# Factors convert the dm+d UOM description to the selected WHO DDD unit.
# Keep this explicit: an unknown pair must remain non-comparable, not be guessed.
DDD_UNIT_CONVERSIONS = {
    ("gram", "g"): 1.0,
    ("gram", "mg"): 1000.0,
    ("gram", "mcg"): 1000000.0,
    ("milligram", "mg"): 1.0,
    ("milligram", "g"): 0.001,
    ("milligram", "mcg"): 1000.0,
    ("mg", "mg"): 1.0,
    ("mg", "g"): 0.001,
    ("mg", "mcg"): 1000.0,
    ("microgram", "mcg"): 1.0,
    ("microgram", "mg"): 0.001,
    ("microgram", "g"): 0.000001,
    ("tablet", "tablet"): 1.0,
    ("unit", "u"): 1.0,
    ("unit", "tu"): 0.001,
    ("unit", "mu"): 0.000001,
    ("mega unit", "mu"): 1.0,
    ("millilitre", "ml"): 1.0,
    ("milliliter", "ml"): 1.0,
    ("ml", "ml"): 1.0,
}


def _normalise_unit(unit):
    """Normalise unit labels for case- and whitespace-insensitive matching."""
    if unit is None:
        return None
    return " ".join(str(unit).strip().lower().split())


def get_conversion_factor(dmd_unit, who_unit):
    """Return the explicit dm+d-to-WHO conversion factor, or None if unsupported."""
    key = (_normalise_unit(dmd_unit), _normalise_unit(who_unit))
    return DDD_UNIT_CONVERSIONS.get(key)


def convert_dmd_ddd_value(value, dmd_unit, who_unit):
    """Convert a dm+d DDD value into the WHO unit, without guessing unknown pairs."""
    if value is None:
        return None
    factor = get_conversion_factor(dmd_unit, who_unit)
    if factor is None:
        return None
    return float(value) * factor


def classify_ddd_comparison(
    dmd_value,
    dmd_unit,
    who_value,
    who_unit,
    atc_is_mapped=True,
):
    """Classify a comparison using the same six-decimal precision as the SQL audit."""
    if dmd_value is None:
        return "missing_dmd_ddd"
    if dmd_unit is None or not str(dmd_unit).strip():
        return "unknown_dmd_unit"
    if not atc_is_mapped:
        return "atc_not_in_vmp_mapping"
    if who_value is None:
        return "missing_who_ddd"
    if who_unit is None or not str(who_unit).strip():
        return "missing_who_unit"

    converted_value = convert_dmd_ddd_value(dmd_value, dmd_unit, who_unit)
    if converted_value is None:
        return "unsupported_unit_conversion"
    if round(converted_value, 6) == round(float(who_value), 6):
        return "match"
    return "mismatch"


def build_unit_conversion_rules_sql():
    """Render the reviewed conversion allow-list as a BigQuery CTE body."""
    rows = []
    for (dmd_unit, who_unit), factor in sorted(DDD_UNIT_CONVERSIONS.items()):
        rows.append(
            "SELECT {!r} AS dmd_unit, {!r} AS who_unit, {} AS conversion_factor".format(
                dmd_unit, who_unit, repr(factor)
            )
        )
    return "\nUNION ALL\n".join(rows)


@flow(name="Validate WHO DDDs against dm+d DDDs")
def validate_ddd_against_dmd():
    logger = get_run_logger()
    logger.info("Comparing dm+d supplementary DDDs with selected WHO DDDs")

    sql_path = Path(__file__).parent / "validate_ddd_against_dmd.sql"
    template = Template(sql_path.read_text(encoding="utf-8"))
    template_vars = {
        key: value
        for key, value in vars(config).items()
        if not key.startswith("_")
    }
    template_vars.update(TABLE_IDS)
    template_vars["ddd_unit_conversion_rules_sql"] = build_unit_conversion_rules_sql()
    sql = template.render(**template_vars)

    client = get_bigquery_client()
    client.query(sql).result()

    table_id = (
        f"{config.PROJECT_ID}.{config.DATASET_ID}."
        f"{config.DDD_DMD_VALIDATION_TABLE_ID}"
    )
    summary_query = f"""
        SELECT comparison_status, COUNT(*) AS record_count
        FROM `{table_id}`
        GROUP BY comparison_status
        ORDER BY comparison_status
    """
    summary_rows = list(client.query(summary_query).result())

    total = 0
    for row in summary_rows:
        total += row.record_count
        logger.info(
            "DDD comparison status %s: %s record(s)",
            row.comparison_status,
            row.record_count,
        )

    logger.info(
        "DDD comparison completed: %s dm+d DDD record(s) audited.",
        total,
    )


if __name__ == "__main__":
    validate_ddd_against_dmd()
