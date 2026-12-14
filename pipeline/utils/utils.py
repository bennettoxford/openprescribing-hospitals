import os
import sys
import django

import pandas as pd
import xml.etree.ElementTree as ET

from pathlib import Path
from google.cloud import bigquery
from prefect import get_run_logger, task
from prefect.blocks.system import Secret
from prefect_gcp import GcpCredentials
from jinja2 import Template
from environs import Env
from pipeline.dmd.extracts import TABLE_IDS
from pipeline.setup import config
from pathlib import Path
from google.cloud import storage
from django.conf import settings


def get_bigquery_client() -> bigquery.Client:
    """Create and return a BigQuery client"""
    credentials = GcpCredentials.load("bq")
    google_credentials = credentials.get_credentials_from_service_account()
    return bigquery.Client(
        project=config.PROJECT_ID,
        credentials=google_credentials,
        location='EU'
    )


def execute_bigquery_query_from_sql_file(sql_file: str):
    """Execute a BigQuery query from a SQL file with Jinja templating support.
    
    Args:
        sql_file: Path to the SQL file
        
    Returns:
        Query results
    """
    try:
        client = get_bigquery_client()

        with open(sql_file, 'r') as file:
            template = Template(file.read())
            sql_query = template.render(
                **{k: v for k, v in vars(config).items() if not k.startswith('_')},
                **TABLE_IDS,
            )
        
        query_job = client.query(sql_query)
        return query_job.result()
    except Exception as e:
        raise e


def validate_table_schema(table_spec):
    """Validate that a table's schema matches the expected schema defined in TableSpec.
    
    Args:
        table_spec: The TableSpec instance containing the expected schema
        
    Returns:
        bool: True if schema matches, False otherwise
    """
    logger = get_run_logger()
    client = get_bigquery_client()
    
    logger.info(f"Validating schema for table {table_spec.full_table_id}")
    
    try:
        table_ref = client.dataset(table_spec.dataset_id).table(table_spec.table_id)
        table = client.get_table(table_ref)
        
        table_schema_names = {field.name: field.field_type for field in table.schema}
        expected_schema_names = {field.name: field.field_type for field in table_spec.schema}
        
        missing_fields = [f for f in expected_schema_names if f not in table_schema_names]
        extra_fields = [f for f in table_schema_names if f not in expected_schema_names]
        mismatched_types = [f for f in expected_schema_names if f in table_schema_names 
                           and table_schema_names[f] != expected_schema_names[f]]
        
        if missing_fields or extra_fields or mismatched_types:
            logger.warning(f"Schema mismatch detected for {table_spec.full_table_id}:")
            if missing_fields:
                logger.warning(f"Missing fields: {missing_fields}")
            if extra_fields:
                logger.warning(f"Extra fields: {extra_fields}")
            if mismatched_types:
                logger.warning(f"Mismatched types: {mismatched_types}")
            return False
        
        logger.info(f"Schema validation successful for {table_spec.full_table_id}")
        return True
        
    except Exception as e:
        logger.error(f"Error validating schema for {table_spec.full_table_id}: {str(e)}")
        return False

@task
def download_from_gcs(bucket_name: str, source_blob_name: str, temp_dir: Path) -> Path:
    """Download file from GCS to temp directory"""
    logger = get_run_logger()
    logger.info(f"Downloading {source_blob_name} from GCS")

    bq_client = get_bigquery_client()
    storage_client = storage.Client(
        project=bq_client.project, 
        credentials=bq_client._credentials
    )

    temp_dir.mkdir(parents=True, exist_ok=True)

    bucket = storage_client.bucket(bucket_name)
    blob = bucket.blob(source_blob_name)

    destination_file = temp_dir / source_blob_name.split("/")[-1]
    blob.download_to_filename(destination_file)

    logger.info(f"Downloaded to {destination_file}")
    return destination_file


@task
def parse_xml(file_path: Path) -> pd.DataFrame:
    """Parse WHO ATC/DDD rowset XML and return a pandas DataFrame.
    All row attributes are stripped of leading and trailing whitespace.
    """
    logger = get_run_logger()
    logger.info(f"Parsing {file_path}")

    tree = ET.parse(file_path)
    root = tree.getroot()

    data = []
    for row in root.findall(".//z:row", namespaces={"z": "#RowsetSchema"}):
        row_data = {
            k: v.strip() if isinstance(v, str) else v
            for k, v in row.attrib.items()
        }
        data.append(row_data)

    return pd.DataFrame(data)


@task
def load_to_bigquery(df: pd.DataFrame, table_spec) -> None:
    """Load DataFrame to BigQuery"""
    logger = get_run_logger()
    logger.info(f"Loading data to {table_spec.full_table_id}")

    client = get_bigquery_client()
    job_config = bigquery.LoadJobConfig(
        schema=table_spec.schema, 
        write_disposition="WRITE_TRUNCATE"
    )

    job = client.load_table_from_dataframe(
        df, table_spec.full_table_id, job_config=job_config
    )
    job.result()

    logger.info(f"Loaded {len(df)} rows to {table_spec.full_table_id}")


@task
def cleanup_temp_files(temp_dir: Path) -> None:
    """Clean up temporary files"""
    logger = get_run_logger()
    logger.info("Cleaning up temporary files")
    if temp_dir.exists():
        for file in temp_dir.glob("*"):
            file.unlink()
        temp_dir.rmdir()


def fetch_table_data_from_bq(table_spec, use_bqstorage=False) -> pd.DataFrame:
    """Fetch data from a BigQuery table"""
    logger = get_run_logger()
    client = get_bigquery_client()
    
    logger.info(f"Fetching {table_spec.table_id} from BigQuery")
    table = client.dataset(table_spec.dataset_id).table(table_spec.table_id)
    table_ref = client.get_table(table)
    df = client.list_rows(table_ref, selected_fields=table_ref.schema).to_dataframe(create_bqstorage_client=use_bqstorage)
  
    logger.info(f"Found {len(df)} {table_spec.table_id}")
    return df


def get_quantity_months():
    """Get sorted list of month date strings from DataStatus for dense array alignment."""
    from viewer.models import DataStatus

    dates = list(
        DataStatus.objects.order_by("year_month").values_list("year_month", flat=True)
    )
    return [d.strftime("%Y-%m-%d") for d in dates]


def none_if_na(value):
    """Convert scalar pandas missing values (NaN, pd.NA, pd.NaT, None) to None."""
    if pd.api.types.is_scalar(value) and pd.isna(value):
        return None
    return value


def sparse_to_dense(sparse_array, months, accumulate=False):
    """Convert [[date, qty], ...] to [qty0, qty1, ...] aligned to months."""
    month_to_idx = {m: i for i, m in enumerate(months)}
    dense = [0.0] * len(months)
    for entry in sparse_array:
        if entry and len(entry) >= 2:
            date_str = str(entry[0])
            if date_str in month_to_idx:
                try:
                    value = float(entry[1]) if entry[1] else 0.0
                except (TypeError, ValueError):
                    continue
                idx = month_to_idx[date_str]
                if accumulate:
                    dense[idx] += value
                else:
                    dense[idx] = value
    return dense

def execute_bigquery_query(query: str, timeout=600) -> list:
    """Execute a BigQuery query and return all results"""
    logger = get_run_logger()
    client = get_bigquery_client()

    try:
        job_config = bigquery.QueryJobConfig(
            use_query_cache=True,
            allow_large_results=True
        )
        
        query_job = client.query(query, job_config=job_config)
        results = query_job.result(timeout=timeout)
        
        data = [dict(row.items()) for row in results]
        logger.info(f"Query completed. Retrieved {len(data)} rows")
        return data
        
    except Exception as e:
        logger.error(f"Query failed: {str(e)}")
        logger.error(f"Failed query: {query}")
        raise


def setup_django_environment(db_config=None):
    current_file = Path(__file__).resolve()
    project_root = current_file.parent.parent.parent
    sys.path.insert(0, str(project_root))
    
    is_deployment = os.getenv("PREFECT_ENVIRONMENT") == "deployment"
    
    if db_config is None:
        if is_deployment:
            db_config = {
                'HOST': Secret.load("db-host").get(),
                'NAME': Secret.load("db-name").get(),
                'PASSWORD': Secret.load("db-password").get(),
                'PORT': Secret.load("db-port").get(),
                'USER': Secret.load("db-user").get(),
            }
            secret_key = Secret.load("secret-key").get()
        else:
            env = Env()
            env.read_env()
            db_config = {
                'HOST': env.str("DATABASE_HOST"),
                'NAME': env.str("DATABASE_NAME"), 
                'PASSWORD': env.str("DATABASE_PASSWORD"),
                'PORT': env.str("DATABASE_PORT"),
                'USER': env.str("DATABASE_USER"),
            }
            secret_key = env.str("SECRET_KEY")

    os.environ["SECRET_KEY"] = str(secret_key)
    os.environ["DATABASE_HOST"] = str(db_config['HOST'])
    os.environ["DATABASE_NAME"] = str(db_config['NAME'])
    os.environ["DATABASE_PASSWORD"] = str(db_config['PASSWORD'])
    os.environ["DATABASE_PORT"] = str(db_config['PORT'])
    os.environ["DATABASE_USER"] = str(db_config['USER'])
    
    os.environ.setdefault("DJANGO_SETTINGS_MODULE", "openprescribing-hospitals.settings")
    django.setup()
