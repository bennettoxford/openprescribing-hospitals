import requests
import pandas as pd
from google.cloud import bigquery
from typing import Dict, List, Any, Optional, Set
from prefect import task, flow, get_run_logger
from prefect.blocks.system import Secret

from pipeline.setup.config import PROJECT_ID, DATASET_ID, ORGANISATION_TABLE_ID
from pipeline.utils.utils import get_bigquery_client
from pipeline.setup.bq_tables import ORGANISATION_TABLE_SPEC

FHIR_BASE_URL = (
    "https://api.service.nhs.uk/organisation-data-terminology-api/fhir"
)
ODS_ORG_SYSTEM = "https://fhir.nhs.uk/Id/ods-organization-code"
FHIR_PROPERTY_EXTENSION_URL = (
    "http://hl7.org/fhir/5.0/StructureDefinition/extension-ValueSet.expansion.contains.property"
)
TRUST_ROLES = ["RO197", "RO24"]
TRUST_PROPERTIES = [
    "country",
    "postcode",
    "legStartDate",
    "legEndDate",
    "opStartDate",
    "opEndDate",
    "successor",
    "predecessor",
    "ICB",
    "NHSER",
]


def extract_expansion_properties(entry: Dict[str, Any]) -> Dict[str, List[Any]]:
    """Extract property code -> list of values from a FHIR ValueSet expansion entry."""
    properties: Dict[str, List[Any]] = {}
    for ext in entry.get("extension", []):
        if ext.get("url") != FHIR_PROPERTY_EXTENSION_URL:
            continue
        sub_exts = {sub["url"]: sub for sub in ext["extension"]}
        prop_code = sub_exts["code"]["valueCode"]
        value_ext = sub_exts["value"]
        if "valueCoding" in value_ext:
            value = value_ext["valueCoding"]["code"]
        else:
            value = next(
                val for key, val in value_ext.items() if key.startswith("value")
            )
        properties.setdefault(prop_code, []).append(value)
    return properties


def _expand_valueset(
    include: Dict[str, Any],
    properties: Optional[List[str]] = None,
) -> List[Dict[str, Any]]:
    """Expand a FHIR ValueSet using POST /ValueSet/$expand with pagination."""
    logger = get_run_logger()
    url = f"{FHIR_BASE_URL}/ValueSet/$expand"
    headers = {
        "Content-Type": "application/fhir+json",
        "Accept": "application/fhir+json",
        "apikey": Secret.load("ods-fhir-api-key").get(),
    }
    all_entries: List[Dict[str, Any]] = []
    offset = 0

    while True:
        parameters: List[Dict[str, Any]] = [
            {
                "name": "valueSet",
                "resource": {
                    "resourceType": "ValueSet",
                    "compose": {
                        "inactive": True,
                        "include": [include],
                    },
                },
            },
            {"name": "activeOnly", "valueBoolean": False},
            {"name": "count", "valueInteger": 1000},
            {"name": "offset", "valueInteger": offset},
        ]
        for prop in properties or []:
            parameters.append({"name": "property", "valueString": prop})

        payload = {
            "resourceType": "Parameters",
            "parameter": parameters,
        }

        try:
            response = requests.post(
                url,
                json=payload,
                headers=headers,
                timeout=60,
            )
            response.raise_for_status()
            data = response.json()
        except requests.RequestException as e:
            logger.error(f"Failed to expand FHIR ValueSet at {url}: {str(e)}")
            raise

        expansion = data.get("expansion", {})
        contains = expansion.get("contains", [])
        total = expansion.get("total", 0)

        all_entries.extend(contains)
        offset += len(contains)

        if not contains or offset >= total:
            break

    return all_entries


@task
def fetch_all_trusts_from_fhir() -> List[Dict[str, Any]]:
    """Fetch all NHS Trust records and properties for roles RO197 and RO24 from the ODS FHIR API."""
    logger = get_run_logger()
    include = {
        "system": ODS_ORG_SYSTEM,
        "filter": [
            {
                "property": "role",
                "op": "in",
                "value": ",".join(TRUST_ROLES),
            }
        ],
    }
    entries = _expand_valueset(include=include, properties=TRUST_PROPERTIES)
    logger.info(
        f"Fetched {len(entries)} organisations from ODS FHIR API for roles {TRUST_ROLES}"
    )
    return entries


@task
def process_org_details(all_orgs: List[Dict[str, Any]]) -> Dict[str, Dict[str, Any]]:
    """Filter for England organisations and extract dates, geography, and succession links."""
    logger = get_run_logger()

    orgs: Dict[str, Dict[str, Any]] = {}
    for entry in all_orgs:
        props = extract_expansion_properties(entry)
        if props.get("country", [None])[0] != "ENGLAND":
            continue

        orgs[entry["code"]] = {
            "name": entry.get("display", ""),
            "postcode": props.get("postcode", [None])[0],
            "legal_open_date": props.get("legStartDate", [None])[0],
            "legal_closed_date": props.get("legEndDate", [None])[0],
            "operational_open_date": props.get("opStartDate", [None])[0],
            "operational_closed_date": props.get("opEndDate", [None])[0],
            "icb_code": props.get("ICB", [None])[0],
            "region_code": props.get("NHSER", [None])[0],
            "predecessors": list(dict.fromkeys(props.get("predecessor", []))),
            "successors": list(dict.fromkeys(props.get("successor", []))),
        }

    # Successor relationship not present in ODS FHIR API relationship info.
    # RYK (Dudley Integrated Health and Care NHS Trust) was dissolved Oct 2024;
    # staff, property, services and liabilities transferred to TAJ (Black Country
    # Healthcare NHS Foundation Trust).
    # Ref: https://www.england.nhs.uk/publication/dudley-and-walsall-mental-health-partnership-nhs-trust/
    if "RYK" in orgs:
        orgs["RYK"]["successors"] = list(
            dict.fromkeys(orgs["RYK"]["successors"] + ["TAJ"])
        )
    if "TAJ" in orgs:
        orgs["TAJ"]["predecessors"] = list(
            dict.fromkeys(orgs["TAJ"]["predecessors"] + ["RYK"])
        )

    icb_count = sum(1 for org in orgs.values() if org["icb_code"])
    region_count = sum(1 for org in orgs.values() if org["region_code"])
    logger.info(
        f"Processed {len(orgs)} England organisations "
        f"({icb_count} with ICBs, {region_count} with regions)"
    )

    return orgs


@task
def fetch_org_names(org_codes: Set[str]) -> Dict[str, str]:
    """Fetch formatted organisation names for a set of ODS codes from the ODS FHIR API."""
    logger = get_run_logger()
    if not org_codes:
        return {}

    include = {
        "system": ODS_ORG_SYSTEM,
        "concept": [{"code": code} for code in sorted(org_codes)],
    }
    entries = _expand_valueset(include=include)
    org_names = {
        entry["code"]: format_org_name(entry["display"])
        for entry in entries
        if entry.get("display")
    }

    logger.info(f"Found {len(org_names)} organisation names")
    return org_names


def format_org_name(name: str) -> str:
    """Format organisation name."""
    if not name:
        return name

    acronyms = {"NHS"}
    drop_strings = {"COMMISSIONING REGION", "INTEGRATED CARE BOARD"}

    for drop_string in drop_strings:
        name = name.replace(drop_string, "")

    words = name.split()
    formatted_words = [word if word in acronyms else word.title() for word in words]
    formatted_name = " ".join(formatted_words).strip()
    formatted_name = formatted_name.replace("'S ", "'s ").replace("'S,", "'s,")

    return formatted_name


@task
def upload_to_bigquery(df: pd.DataFrame, full_table_id: str) -> None:
    """Upload dataframe to BigQuery."""
    logger = get_run_logger()
    client = get_bigquery_client()

    date_columns = [
        "legal_closed_date",
        "operational_closed_date",
        "legal_open_date",
        "operational_open_date",
    ]
    for col in date_columns:
        df[col] = pd.to_datetime(df[col], errors="coerce")

    job_config = bigquery.LoadJobConfig(
        schema=ORGANISATION_TABLE_SPEC.schema,
        write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
    )

    job = client.load_table_from_dataframe(df, full_table_id, job_config=job_config)
    job.result()
    logger.info(f"Imported {len(df)} organisation records to {full_table_id}")


@task
def create_org_mapping_df(
    orgs: Dict[str, Dict[str, Any]],
    org_names: Dict[str, str],
) -> pd.DataFrame:
    logger = get_run_logger()

    successors = {code: details["successors"] for code, details in orgs.items()}
    ultimate_successors = resolve_ultimate_successors(successors)

    columns = [
        "ods_code",
        "ods_name",
        "successors",
        "predecessors",
        "ultimate_successors",
        "legal_closed_date",
        "operational_closed_date",
        "legal_open_date",
        "operational_open_date",
        "postcode",
        "region_code",
        "region",
        "icb_code",
        "icb",
    ]
    rows = [
        {
            "ods_code": code,
            "ods_name": format_org_name(details["name"]),
            "successors": details["successors"],
            "predecessors": details["predecessors"],
            "ultimate_successors": ultimate_successors[code],
            "legal_closed_date": details["legal_closed_date"],
            "operational_closed_date": details["operational_closed_date"],
            "legal_open_date": details["legal_open_date"],
            "operational_open_date": details["operational_open_date"],
            "postcode": details["postcode"],
            "region_code": details["region_code"],
            "region": org_names.get(details["region_code"]),
            "icb_code": details["icb_code"],
            "icb": org_names.get(details["icb_code"]),
        }
        for code, details in orgs.items()
    ]

    org_mapping_df = pd.DataFrame(rows, columns=columns)
    logger.info(f"Created {len(org_mapping_df)} organisation mapping records")
    return org_mapping_df


def resolve_ultimate_successors(successors_dict):
    """
    Resolve all succession chains to find ultimate successors.

    Args:
        successors_dict: Dictionary mapping ODS codes to their direct successors

    Returns:
        Dictionary mapping ODS codes to their ultimate successors
    """
    ultimate_successors = {}

    for org_code in successors_dict:
        visited = set()
        current_successors = successors_dict.get(org_code, [])
        final_successors = []

        for successor in current_successors:
            if successor not in successors_dict or not successors_dict[successor]:
                final_successors.append(successor)
                continue

            current = successor
            chain = [current]
            while current in successors_dict and successors_dict[current]:
                if current in visited:
                    break
                visited.add(current)

                next_successor = successors_dict[current][0]

                if next_successor in chain:
                    break

                chain.append(next_successor)
                current = next_successor

            final_successors.append(chain[-1])

        ultimate_successors[org_code] = final_successors

    return ultimate_successors


@flow(name="Import NHS Organisations")
def import_ord_data():
    """Main flow to import NHS organisation data from the ODS FHIR API."""
    table_id = f"{PROJECT_ID}.{DATASET_ID}.{ORGANISATION_TABLE_ID}"

    all_orgs = fetch_all_trusts_from_fhir()
    orgs = process_org_details(all_orgs)

    parent_codes = {
        code
        for org in orgs.values()
        for code in (org["region_code"], org["icb_code"])
        if code
    }
    org_names = fetch_org_names(parent_codes)

    organisation_df = create_org_mapping_df(orgs, org_names)
    upload_to_bigquery(organisation_df, table_id)


if __name__ == "__main__":
    import_ord_data()
