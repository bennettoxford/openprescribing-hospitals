import pandas as pd
import pytest
from unittest.mock import Mock, patch

from pipeline.organisations.import_ods_data import (
    FHIR_PROPERTY_EXTENSION_URL,
    ODS_ORG_SYSTEM,
    extract_expansion_properties,
    fetch_all_trusts_from_fhir,
    fetch_org_names,
    format_org_name,
    import_ods_data,
    process_org_details,
    resolve_ultimate_successors,
)


def _make_prop_ext(code, value_key, value):
    return {
        "url": FHIR_PROPERTY_EXTENSION_URL,
        "extension": [
            {"url": "code", "valueCode": code},
            {"url": "value", value_key: value},
        ],
    }


def _make_fhir_entry(
    code,
    display,
    *,
    country="ENGLAND",
    postcode=None,
    leg_start=None,
    leg_end=None,
    op_start=None,
    op_end=None,
    icb=None,
    nhser=None,
    successors=None,
    predecessors=None,
    inactive=False,
):
    extensions = []
    if inactive:
        extensions.append(
            {
                "url": "http://ontoserver.csiro.au/profiles/expansion",
                "extension": [{"url": "inactive", "valueBoolean": True}],
            }
        )
    if country is not None:
        extensions.append(_make_prop_ext("country", "valueString", country))
    if postcode is not None:
        extensions.append(_make_prop_ext("postcode", "valueString", postcode))
    if leg_start is not None:
        extensions.append(_make_prop_ext("legStartDate", "valueDateTime", leg_start))
    if leg_end is not None:
        extensions.append(_make_prop_ext("legEndDate", "valueDateTime", leg_end))
    if op_start is not None:
        extensions.append(_make_prop_ext("opStartDate", "valueDateTime", op_start))
    if op_end is not None:
        extensions.append(_make_prop_ext("opEndDate", "valueDateTime", op_end))
    if icb is not None:
        extensions.append(
            _make_prop_ext(
                "ICB",
                "valueCoding",
                {
                    "system": "https://digital.nhs.uk/services/organisation-data-service/CodeSystem/geography-name",
                    "code": icb,
                },
            )
        )
    if nhser is not None:
        extensions.append(
            _make_prop_ext(
                "NHSER",
                "valueCoding",
                {
                    "system": "https://digital.nhs.uk/services/organisation-data-service/CodeSystem/geography-name",
                    "code": nhser,
                },
            )
        )
    for succ in successors or []:
        extensions.append(_make_prop_ext("successor", "valueCode", succ))
    for pred in predecessors or []:
        extensions.append(_make_prop_ext("predecessor", "valueCode", pred))

    return {
        "system": ODS_ORG_SYSTEM,
        "code": code,
        "display": display,
        "extension": extensions,
    }


def _mock_expansion_response(contains, *, total=None, offset=0):
    resp = Mock()
    resp.raise_for_status = Mock()
    resp.json.return_value = {
        "resourceType": "ValueSet",
        "expansion": {
            "total": len(contains) if total is None else total,
            "offset": offset,
            "contains": contains,
        },
    }
    return resp


@pytest.fixture
def sample_fhir_orgs():
    return [
        _make_fhir_entry(
            "ABC1",
            "SAMPLE HOSPITAL NHS FOUNDATION TRUST",
            country="ENGLAND",
            postcode="SW1A 1AA",
            leg_start="2020-01-01",
            op_start="2020-01-01",
            icb="ICB1",
            nhser="REG1",
        ),
        _make_fhir_entry(
            "DEF2",
            "OLD TRUST NHS FOUNDATION TRUST",
            country="ENGLAND",
            postcode="E1 6AN",
            leg_start="2015-01-01",
            leg_end="2022-03-31",
            op_start="2015-01-01",
            op_end="2022-03-31",
            icb="ICB2",
            nhser="REG2",
            successors=["GHI3"],
            inactive=True,
        ),
        _make_fhir_entry(
            "GHI3",
            "NEW MERGED TRUST NHS FOUNDATION TRUST",
            country="ENGLAND",
            postcode="E1 6AN",
            leg_start="2022-04-01",
            op_start="2022-04-01",
            icb="ICB2",
            nhser="REG2",
            predecessors=["DEF2", "JKL4"],
        ),
        _make_fhir_entry(
            "JKL4",
            "ANOTHER OLD TRUST",
            country="ENGLAND",
            postcode="E2 8AN",
            leg_start="2010-01-01",
            leg_end="2022-03-31",
            op_start="2010-01-01",
            op_end="2022-03-31",
            successors=["GHI3"],
            inactive=True,
        ),
        _make_fhir_entry(
            "XYZ9",
            "WELSH SAMPLE HOSPITAL",
            country="WALES",
            postcode="CF10 1AA",
            leg_start="2019-01-01",
            op_start="2019-01-01",
        ),
    ]


class TestExtractExpansionProperties:
    def test_extracts_all_value_types_and_ignores_other_extensions(self):
        entry = _make_fhir_entry(
            "RR8",
            "LEEDS TEACHING HOSPITALS NHS TRUST",
            country="ENGLAND",
            postcode="LS9 7TF",
            op_start="1998-04-01",
            icb="QWO",
            nhser="Y63",
            predecessors=["RQR", "RQS"],
            inactive=True,
        )

        assert extract_expansion_properties(entry) == {
            "country": ["ENGLAND"],
            "postcode": ["LS9 7TF"],
            "opStartDate": ["1998-04-01"],
            "ICB": ["QWO"],
            "NHSER": ["Y63"],
            "predecessor": ["RQR", "RQS"],
        }


class TestFetchOrganisations:
    @patch("requests.post")
    def test_fetch_all_trusts_paginates(self, mock_post, sample_fhir_orgs):
        mock_post.side_effect = [
            _mock_expansion_response(sample_fhir_orgs[:2], total=4, offset=0),
            _mock_expansion_response(sample_fhir_orgs[2:4], total=4, offset=2),
        ]

        result = fetch_all_trusts_from_fhir()

        assert [org["code"] for org in result] == ["ABC1", "DEF2", "GHI3", "JKL4"]
        assert mock_post.call_count == 2

        first_call = mock_post.call_args_list[0]
        assert first_call.kwargs["headers"]["apikey"]
        first_params = {
            p["name"]: p for p in first_call.kwargs["json"]["parameter"]
        }
        include = first_params["valueSet"]["resource"]["compose"]["include"][0]
        assert include["filter"] == [
            {"property": "role", "op": "in", "value": "RO197,RO24"}
        ]

        second_params = {
            p["name"]: p.get("valueInteger")
            for p in mock_post.call_args_list[1].kwargs["json"]["parameter"]
            if "valueInteger" in p
        }
        assert second_params["offset"] == 2


class TestProcessOrgDetails:
    def test_filters_to_england_and_extracts_fields(self, sample_fhir_orgs):
        orgs = process_org_details(sample_fhir_orgs)

        assert set(orgs.keys()) == {"ABC1", "DEF2", "GHI3", "JKL4"}
        assert orgs["ABC1"] == {
            "name": "SAMPLE HOSPITAL NHS FOUNDATION TRUST",
            "postcode": "SW1A 1AA",
            "legal_open_date": "2020-01-01",
            "legal_closed_date": None,
            "operational_open_date": "2020-01-01",
            "operational_closed_date": None,
            "icb_code": "ICB1",
            "region_code": "REG1",
            "predecessors": [],
            "successors": [],
        }
        assert orgs["DEF2"]["legal_closed_date"] == "2022-03-31"
        assert orgs["DEF2"]["successors"] == ["GHI3"]
        assert orgs["GHI3"]["predecessors"] == ["DEF2", "JKL4"]

    def test_adds_ryk_taj_succession_override(self):
        entries = [
            _make_fhir_entry("RYK", "DUDLEY INTEGRATED HEALTH AND CARE NHS TRUST"),
            _make_fhir_entry(
                "TAJ",
                "BLACK COUNTRY HEALTHCARE NHS FOUNDATION TRUST",
                predecessors=["RQ4"],
            ),
        ]

        orgs = process_org_details(entries)

        assert orgs["RYK"]["successors"] == ["TAJ"]
        assert orgs["TAJ"]["predecessors"] == ["RQ4", "RYK"]


class TestFetchOrgNames:
    @patch("requests.post")
    def test_fetch_org_names_formats_icbs_and_regions(self, mock_post):
        mock_post.return_value = _mock_expansion_response(
            [
                {
                    "code": "QWO",
                    "display": "NHS WEST YORKSHIRE INTEGRATED CARE BOARD",
                },
                {
                    "code": "Y63",
                    "display": "NORTH EAST AND YORKSHIRE COMMISSIONING REGION",
                },
            ]
        )

        result = fetch_org_names({"QWO", "Y63"})

        assert result == {
            "QWO": "NHS West Yorkshire",
            "Y63": "North East And Yorkshire",
        }
        mock_post.assert_called_once()
        payload = mock_post.call_args.kwargs["json"]
        params = {p["name"]: p for p in payload["parameter"]}
        concepts = params["valueSet"]["resource"]["compose"]["include"][0]["concept"]
        assert concepts == [{"code": "QWO"}, {"code": "Y63"}]


class TestFormatOrgName:
    @pytest.mark.parametrize(
        "input_name,expected",
        [
            (
                "MANCHESTER UNIVERSITY NHS FOUNDATION TRUST",
                "Manchester University NHS Foundation Trust",
            ),
            (
                "BRADFORD DISTRICT CARE NHS FOUNDATION TRUST",
                "Bradford District Care NHS Foundation Trust",
            ),
            ("KING'S COLLEGE HOSPITAL", "King's College Hospital"),
            ("ST MARY'S HOSPITAL", "St Mary's Hospital"),
            ("NHS WEST YORKSHIRE INTEGRATED CARE BOARD", "NHS West Yorkshire"),
            ("LONDON COMMISSIONING REGION", "London"),
        ],
    )
    def test_format_org_name(self, input_name, expected):
        assert format_org_name(input_name) == expected


class TestResolveUltimateSuccessors:
    def test_simple_succession(self):
        successors_dict = {"RW6": ["R0A"], "R0A": []}
        result = resolve_ultimate_successors(successors_dict)
        assert result["RW6"] == ["R0A"]
        assert result["R0A"] == []

    def test_chained_succession(self):
        successors_dict = {"RM2": ["RW3"], "RW3": ["R0A"], "R0A": []}
        result = resolve_ultimate_successors(successors_dict)
        assert result["RM2"] == ["R0A"]
        assert result["RW3"] == ["R0A"]
        assert result["R0A"] == []


class TestImportOdsDataFlow:
    @patch("pipeline.organisations.import_ods_data.upload_to_bigquery")
    @patch("requests.post")
    def test_import_ods_data_end_to_end(
        self, mock_post, mock_upload, sample_fhir_orgs
    ):
        mock_post.side_effect = [
            _mock_expansion_response(sample_fhir_orgs),
            _mock_expansion_response(
                [
                    {"code": "ICB1", "display": "NHS NORTH EAST INTEGRATED CARE BOARD"},
                    {"code": "ICB2", "display": "NHS LONDON INTEGRATED CARE BOARD"},
                    {"code": "REG1", "display": "NORTH EAST COMMISSIONING REGION"},
                    {"code": "REG2", "display": "LONDON COMMISSIONING REGION"},
                ]
            ),
        ]

        import_ods_data()

        assert mock_post.call_count == 2
        mock_upload.assert_called_once()
        df, table_id = mock_upload.call_args[0]
        assert len(df) == 4
        assert table_id.endswith(".ods")

        abc1 = df[df["ods_code"] == "ABC1"].iloc[0]
        assert abc1["ods_name"] == "Sample Hospital NHS Foundation Trust"
        assert abc1["icb_code"] == "ICB1"
        assert abc1["icb"] == "NHS North East"
        assert abc1["region_code"] == "REG1"
        assert abc1["region"] == "North East"
        assert abc1["postcode"] == "SW1A 1AA"
        assert abc1["legal_open_date"] == "2020-01-01"
        assert abc1["operational_open_date"] == "2020-01-01"
        assert pd.isna(abc1["legal_closed_date"])
        assert abc1["predecessors"] == []
        assert abc1["successors"] == []

        ghi3 = df[df["ods_code"] == "GHI3"].iloc[0]
        assert ghi3["ods_name"] == "New Merged Trust NHS Foundation Trust"
        assert sorted(ghi3["predecessors"]) == ["DEF2", "JKL4"]
        assert ghi3["successors"] == []

        jkl4 = df[df["ods_code"] == "JKL4"].iloc[0]
        assert pd.isna(jkl4["icb_code"])
        assert pd.isna(jkl4["icb"])
        assert pd.isna(jkl4["region_code"])
        assert pd.isna(jkl4["region"])
        assert jkl4["ultimate_successors"] == ["GHI3"]
