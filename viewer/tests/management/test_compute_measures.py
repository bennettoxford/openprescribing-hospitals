from datetime import date

import pytest
from django.core.management import call_command

from viewer.models import (
    DataStatus,
    DDDQuantity,
    ICB,
    IndicativeCost,
    Measure,
    MeasureVMP,
    Organisation,
    PrecomputedMeasure,
    PrecomputedMeasureAggregated,
    PrecomputedPercentile,
    Region,
    TrustAdmission,
    VMP,
    VTM,
)


@pytest.fixture
def region():
    return Region.objects.create(name="Test Region", code="TR")


@pytest.fixture
def icb(region):
    return ICB.objects.create(code="QXX", name="Test ICB", region=region)


@pytest.fixture
def trust(region, icb):
    return Organisation.objects.create(
        ods_code="R0A",
        ods_name="Test Trust",
        region=region,
        icb=icb,
    )


@pytest.fixture
def trust_without_admissions(region, icb):
    return Organisation.objects.create(
        ods_code="RR8",
        ods_name="No Admissions Trust",
        region=region,
        icb=icb,
    )


@pytest.fixture
def vmp():
    vtm = VTM.objects.create(vtm="12345", name="Test VTM")
    return VMP.objects.create(code="12345678", name="Test VMP", vtm=vtm)


@pytest.fixture
def months():
    m1 = date(2024, 1, 1)
    m2 = date(2024, 2, 1)
    for m in (m1, m2):
        DataStatus.objects.get_or_create(year_month=m)
    return [m1, m2]


@pytest.fixture
def admissions_measure(vmp):
    measure = Measure.objects.create(
        name="IV per 1000 admissions",
        slug="iv-per-1000",
        short_name="IV/1000",
        quantity_type="ddd",
        denominator_type="1000_admissions",
        why_it_matters="test",
        how_is_it_calculated="test",
        status="in_development",
    )
    MeasureVMP.objects.create(measure=measure, vmp=vmp, type="numerator")
    return measure


@pytest.mark.django_db
def test_compute_measures_per_1000_admissions(
    admissions_measure, trust, trust_without_admissions, vmp, months
):
    TrustAdmission.objects.create(organisation=trust, period=months[0], count=1000)
    TrustAdmission.objects.create(organisation=trust, period=months[1], count=2000)

    DDDQuantity.objects.create(
        vmp=vmp,
        organisation=trust,
        data=[50.0, 100.0],
    )
    DDDQuantity.objects.create(
        vmp=vmp,
        organisation=trust_without_admissions,
        data=[25.0, 25.0],
    )

    call_command("compute_measures", admissions_measure.slug)

    included = PrecomputedMeasure.objects.filter(measure=admissions_measure)
    assert included.count() == 2
    assert not included.filter(organisation=trust_without_admissions).exists()

    jan = included.get(organisation=trust, month=months[0])
    assert jan.numerator == 50.0
    assert jan.denominator == 1000.0
    assert jan.quantity == pytest.approx(50.0)

    feb = included.get(organisation=trust, month=months[1])
    assert feb.quantity == pytest.approx(50.0)


@pytest.fixture
def months_around_april_2019():
    months = [
        date(2019, 2, 1),
        date(2019, 3, 1),
        date(2019, 4, 1),
        date(2019, 5, 1),
    ]
    for m in months:
        DataStatus.objects.get_or_create(year_month=m)
    return months


@pytest.fixture
def make_measure(vmp):
    def _make_measure(slug, quantity_type):
        measure = Measure.objects.create(
            name=slug,
            slug=slug,
            short_name=slug,
            quantity_type=quantity_type,
            why_it_matters="test",
            how_is_it_calculated="test",
            status="in_development",
        )
        MeasureVMP.objects.create(measure=measure, vmp=vmp, type="numerator")
        return measure

    return _make_measure


@pytest.mark.django_db
def test_compute_measures_indicative_cost_excludes_pre_april_2019(
    trust, vmp, months_around_april_2019, make_measure
):
    measure = make_measure("indicative-cost-measure", "indicative_cost")

    # Dense array aligned with all months (including pre-April 2019)
    IndicativeCost.objects.create(
        vmp=vmp,
        organisation=trust,
        data=[0.0, 0.0, 150.0, 250.0],
    )

    call_command("compute_measures", measure.slug)

    expected_months = months_around_april_2019[2:]

    org_rows = list(
        PrecomputedMeasure.objects.filter(measure=measure).order_by("month")
    )
    assert [row.month for row in org_rows] == expected_months
    assert [row.quantity for row in org_rows] == [
        pytest.approx(150.0),
        pytest.approx(250.0),
    ]

    percentile_months = list(
        PrecomputedPercentile.objects.filter(measure=measure, percentile=50)
        .order_by("month")
        .values_list("month", "quantity")
    )
    assert [m for m, _ in percentile_months] == expected_months
    assert [q for _, q in percentile_months] == [
        pytest.approx(150.0),
        pytest.approx(250.0),
    ]

    for category in ("national", "region", "icb"):
        agg_rows = list(
            PrecomputedMeasureAggregated.objects.filter(
                measure=measure, category=category
            ).order_by("month")
        )
        assert [row.month for row in agg_rows] == expected_months
        assert [row.quantity for row in agg_rows] == [
            pytest.approx(150.0),
            pytest.approx(250.0),
        ]


@pytest.mark.django_db
def test_compute_measures_non_indicative_cost_includes_pre_april_2019(
    trust, vmp, months_around_april_2019, make_measure
):
    measure = make_measure("ddd-measure", "ddd")

    DDDQuantity.objects.create(
        vmp=vmp,
        organisation=trust,
        data=[10.0, 20.0, 30.0, 40.0],
    )

    call_command("compute_measures", measure.slug)

    org_months = list(
        PrecomputedMeasure.objects.filter(measure=measure)
        .order_by("month")
        .values_list("month", flat=True)
    )
    assert org_months == months_around_april_2019
