from collections import Counter
from pathlib import Path
from typing import Any, Iterable, Mapping

from prefect import flow, get_run_logger

from pipeline.setup.config import (
    PROJECT_ID,
    DATASET_ID,
    WHO_DDD_TABLE_ID,
    DDD_REFERS_TO_TABLE_ID,
    VMP_EXPRESSED_AS_TABLE_ID,
    WHO_DDD_COMBINED_PRODUCTS_TABLE_ID,
    DDD_COMBINED_PRODUCTS_LOGIC_TABLE_ID,
)
from pipeline.utils.utils import get_bigquery_client


ALERT_STATUSES = {
    "unmapped_refers_to",
    "unmapped_expressed_as",
    "unclassified",
    "unmatched_combined_product",
}

SQL_FILE_PATH = Path(__file__).parent / "validate_ddd_pipeline_checks.sql"


def summarise_ddd_pipeline_checks(
    rows: Iterable[Mapping[str, Any]],
) -> tuple[dict[str, int], list[Mapping[str, Any]]]:
    """Count each inventory status and return entries that need maintainer review."""
    status_counts = Counter()
    flagged_rows = []

    for row in rows:
        status = str(row["status"])
        status_counts[status] += 1
        if status in ALERT_STATUSES:
            flagged_rows.append(row)

    return dict(sorted(status_counts.items())), flagged_rows


@flow(name="Validate DDD pipeline coverage")
def validate_ddd_pipeline_checks():
    """Snapshot WHO DDD comments/products and flag entries not covered by current handlers.

    Findings are logged as warnings rather than failing the import pipeline:
    new WHO entries need review and may require a deliberate mapping change.
    """
    logger = get_run_logger()
    logger.info("Checking WHO DDD comment and combined-product coverage")

    query = SQL_FILE_PATH.read_text(encoding="utf-8")
    table_ids = {
        "PROJECT_ID": PROJECT_ID,
        "DATASET_ID": DATASET_ID,
        "WHO_DDD_TABLE_ID": WHO_DDD_TABLE_ID,
        "DDD_REFERS_TO_TABLE_ID": DDD_REFERS_TO_TABLE_ID,
        "VMP_EXPRESSED_AS_TABLE_ID": VMP_EXPRESSED_AS_TABLE_ID,
        "WHO_DDD_COMBINED_PRODUCTS_TABLE_ID": WHO_DDD_COMBINED_PRODUCTS_TABLE_ID,
        "DDD_COMBINED_PRODUCTS_LOGIC_TABLE_ID": DDD_COMBINED_PRODUCTS_LOGIC_TABLE_ID,
    }
    for key, value in table_ids.items():
        query = query.replace("{{ " + key + " }}", value)

    client = get_bigquery_client()
    rows = [dict(row) for row in client.query(query).result()]
    status_counts, flagged_rows = summarise_ddd_pipeline_checks(rows)

    logger.info(
        "DDD pipeline coverage snapshot: %s inventory entries; status counts: %s",
        len(rows),
        status_counts,
    )

    if not flagged_rows:
        logger.info("No new or unhandled DDD comments or combined products were detected")
        return status_counts

    logger.warning(
        "DDD pipeline review required: %s entries are not covered by a known handler",
        len(flagged_rows),
    )
    for row in flagged_rows[:20]:
        logger.warning(
            "DDD coverage flag: %s | %s | source rows: %s",
            row["status"],
            row["item"],
            row["source_rows"],
        )
    if len(flagged_rows) > 20:
        logger.warning(
            "%s additional DDD coverage flags omitted from the log",
            len(flagged_rows) - 20,
        )

    return status_counts


if __name__ == "__main__":
    validate_ddd_pipeline_checks()
