import pytest

from pipeline.quantity.validate_ddd_against_dmd import (
    DDD_UNIT_CONVERSIONS,
    build_unit_conversion_rules_sql,
    classify_ddd_comparison,
    convert_dmd_ddd_value,
    get_conversion_factor,
)


@pytest.mark.parametrize(
    "dmd_unit,who_unit,expected_factor",
    [
        ("gram", "g", 1.0),
        ("gram", "mg", 1000.0),
        ("gram", "mcg", 1000000.0),
        ("milligram", "mg", 1.0),
        ("milligram", "g", 0.001),
        ("milligram", "mcg", 1000.0),
        ("mg", "mg", 1.0),
        ("mg", "g", 0.001),
        ("mg", "mcg", 1000.0),
        ("microgram", "mcg", 1.0),
        ("microgram", "mg", 0.001),
        ("microgram", "g", 0.000001),
        ("tablet", "tablet", 1.0),
        ("unit", "U", 1.0),
        ("unit", "TU", 0.001),
        ("unit", "MU", 0.000001),
        ("mega unit", "MU", 1.0),
        ("millilitre", "ml", 1.0),
        ("milliliter", "ml", 1.0),
        ("ml", "ml", 1.0),
    ],
)
def test_supported_dmd_to_who_unit_conversions(dmd_unit, who_unit, expected_factor):
    assert get_conversion_factor(dmd_unit, who_unit) == expected_factor


def test_unit_matching_is_case_and_whitespace_insensitive():
    assert get_conversion_factor(" MG ", " g ") == 0.001


def test_unknown_unit_pair_is_not_guessed():
    assert get_conversion_factor("capsule", "mg") is None
    assert convert_dmd_ddd_value(25, "capsule", "mg") is None


def test_converts_dmd_value_to_who_unit():
    assert convert_dmd_ddd_value(1500, "mg", "g") == 1.5
    assert convert_dmd_ddd_value(250, "microgram", "mg") == 0.25
    assert convert_dmd_ddd_value(1, "gram", "mg") == 1000.0
    assert convert_dmd_ddd_value(2, "unit", "TU") == 0.002


def test_missing_values_are_not_compared():
    assert classify_ddd_comparison(None, "mg", 1, "mg") == "missing_dmd_ddd"
    assert classify_ddd_comparison(1, "mg", None, "mg") == "missing_who_ddd"
    assert classify_ddd_comparison(1, None, 1, "mg") == "unknown_dmd_unit"
    assert classify_ddd_comparison(1, "mg", 1, None) == "missing_who_unit"


def test_atc_mismatch_is_not_reported_as_ddd_mismatch():
    assert (
        classify_ddd_comparison(1, "mg", 1, "mg", atc_is_mapped=False)
        == "atc_not_in_vmp_mapping"
    )


def test_comparison_uses_six_decimal_places():
    assert classify_ddd_comparison(1000, "mg", 1, "g") == "match"
    assert classify_ddd_comparison(1000, "mg", 1.1, "g") == "mismatch"


def test_unsupported_unit_pair_has_explicit_status():
    assert (
        classify_ddd_comparison(1, "capsule", 1, "tablet")
        == "unsupported_unit_conversion"
    )


def test_conversion_rules_sql_contains_all_reviewed_pairs():
    sql = build_unit_conversion_rules_sql()
    assert len(DDD_UNIT_CONVERSIONS) == sql.count("SELECT ")
    assert "SELECT 'mg' AS dmd_unit, 'g' AS who_unit, 0.001" in sql
    assert "SELECT 'unit' AS dmd_unit, 'mu' AS who_unit, 1e-06" in sql
