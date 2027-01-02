import pytest

from pipeline.quantity.validate_ddd_pipeline_checks import (
    ALERT_STATUSES,
    summarise_ddd_pipeline_checks,
)


def test_summarise_ddd_pipeline_checks_counts_all_statuses():
    rows = [
        {"status": "supported_default", "item": "Course dose", "source_rows": 3},
        {"status": "supported_default", "item": "Independent of strength", "source_rows": 2},
        {"status": "supported_refers_to", "item": "Refers to ingredient X", "source_rows": 1},
        {"status": "unclassified", "item": "New WHO comment", "source_rows": 4},
    ]

    counts, flagged = summarise_ddd_pipeline_checks(rows)

    assert counts == {
        "supported_default": 2,
        "supported_refers_to": 1,
        "unclassified": 1,
    }
    assert flagged == [rows[-1]]


@pytest.mark.parametrize(
    "status",
    sorted(ALERT_STATUSES),
)
def test_alert_statuses_are_flagged(status):
    row = {"status": status, "item": "Needs review", "source_rows": 1}

    counts, flagged = summarise_ddd_pipeline_checks([row])

    assert counts == {status: 1}
    assert flagged == [row]


def test_non_alert_statuses_are_not_flagged():
    rows = [
        {"status": "known_excluded", "item": "Known exception", "source_rows": 2},
        {"status": "blank_comment", "item": "Blank comment", "source_rows": 10},
        {"status": "matched_combined_product", "item": "Matched product", "source_rows": 1},
    ]

    counts, flagged = summarise_ddd_pipeline_checks(rows)

    assert counts == {
        "blank_comment": 1,
        "known_excluded": 1,
        "matched_combined_product": 1,
    }
    assert flagged == []


def test_empty_inventory_returns_empty_summary():
    assert summarise_ddd_pipeline_checks([]) == ({}, [])
