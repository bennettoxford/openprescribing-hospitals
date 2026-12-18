import json
import pytest
from django.test import Client
from django.urls import reverse

from viewer.models import ICB, Organisation, Region
from viewer.views.submission_history import ORGANISATION_NOTES


@pytest.mark.django_db
def test_submission_history_includes_notes_for_split_trusts():
    region = Region.objects.create(code="Y62", name="North West")
    icb = ICB.objects.create(code="QOP", name="NHS Greater Manchester", region=region)

    nca = Organisation.objects.create(
        ods_code="RM3",
        ods_name="Northern Care Alliance NHS Foundation Trust",
        region=region,
        icb=icb,
    )
    Organisation.objects.create(
        ods_code="RW6",
        ods_name="Pennine Acute Hospitals NHS Trust",
        region=region,
        icb=icb,
        successor=nca,
    )
    Organisation.objects.create(
        ods_code="R0A",
        ods_name="Manchester University NHS Foundation Trust",
        region=region,
        icb=icb,
    )
    Organisation.objects.create(
        ods_code="RR8",
        ods_name="Leeds Teaching Hospitals NHS Trust",
        region=region,
        icb=icb,
    )

    response = Client().get(reverse("viewer:submission_history"))
    assert response.status_code == 200

    payload = json.loads(response.context["org_data_json"])
    orgs_by_code = {org["ods_code"]: org for org in payload["organisations"]}

    assert orgs_by_code["RM3"]["note"] == ORGANISATION_NOTES["RM3"]
    assert orgs_by_code["R0A"]["note"] == ORGANISATION_NOTES["R0A"]
    assert "note" not in orgs_by_code["RR8"]
    assert [p["ods_code"] for p in orgs_by_code["RM3"]["predecessors"]] == ["RW6"]
    assert "note" not in orgs_by_code["RM3"]["predecessors"][0]


def test_faq_contains_anchor_for_organisation_notes():
    response = Client().get(reverse("viewer:faq"))
    assert response.status_code == 200
    html = response.content.decode()
    for note in ORGANISATION_NOTES.values():
        if note.get("faq_anchor"):
            assert f'id="{note["faq_anchor"]}"' in html
