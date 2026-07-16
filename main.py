"""
Cloud Function: fetch_and_load

Architecture:
  Cloud Scheduler (hourly) --HTTP--> Cloud Function --> fetches Open-Meteo API
                                                      --> writes raw JSON to Cloud Storage
                                                      --> loads that GCS file into BigQuery

Entry point: fetch_and_load (set this as the "Entry point" field when deploying)
Trigger type: HTTP
"""
import json
import logging
import os
from datetime import datetime, timezone

import functions_framework
import requests
from google.cloud import storage, bigquery

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# --- Config (set as environment variables at deploy time, with sane defaults) ---
PROJECT_ID = os.environ.get("GCP_PROJECT", os.environ.get("PROJECT_ID", ""))
BUCKET_NAME = os.environ.get("BUCKET_NAME", "")
DATASET_ID = os.environ.get("DATASET_ID", "weather_analytics")
TABLE_ID = os.environ.get("TABLE_ID", "hourly_weather")

# Open-Meteo needs no API key. Default location: Manila, Philippines.
LATITUDE = os.environ.get("LATITUDE", "14.5995")
LONGITUDE = os.environ.get("LONGITUDE", "120.9842")
LOCATION_NAME = os.environ.get("LOCATION_NAME", "Manila")

API_URL = (
    "https://api.open-meteo.com/v1/forecast"
    f"?latitude={LATITUDE}&longitude={LONGITUDE}"
    "&hourly=temperature_2m,relative_humidity_2m,precipitation,wind_speed_10m"
    "&forecast_days=1"
)

BQ_SCHEMA = [
    bigquery.SchemaField("location_name", "STRING"),
    bigquery.SchemaField("forecast_time", "TIMESTAMP"),
    bigquery.SchemaField("temperature_c", "FLOAT64"),
    bigquery.SchemaField("relative_humidity_pct", "FLOAT64"),
    bigquery.SchemaField("precipitation_mm", "FLOAT64"),
    bigquery.SchemaField("wind_speed_kmh", "FLOAT64"),
    bigquery.SchemaField("ingested_at", "TIMESTAMP"),
]


def _fetch_api_data() -> dict:
    """Step 1: Extract from the public REST API."""
    logger.info(f"Fetching data from {API_URL}")
    resp = requests.get(API_URL, timeout=15)
    resp.raise_for_status()
    return resp.json()


def _transform_to_records(raw: dict, ingested_at: str) -> list:
    """Step 2: Transform the nested API JSON into flat rows ready for BigQuery."""
    hourly = raw.get("hourly", {})
    times = hourly.get("time", [])
    temps = hourly.get("temperature_2m", [])
    humidity = hourly.get("relative_humidity_2m", [])
    precip = hourly.get("precipitation", [])
    wind = hourly.get("wind_speed_10m", [])

    records = []
    for i, t in enumerate(times):
        records.append({
            "location_name": LOCATION_NAME,
            "forecast_time": t,
            "temperature_c": temps[i] if i < len(temps) else None,
            "relative_humidity_pct": humidity[i] if i < len(humidity) else None,
            "precipitation_mm": precip[i] if i < len(precip) else None,
            "wind_speed_kmh": wind[i] if i < len(wind) else None,
            "ingested_at": ingested_at,
        })
    return records


def _write_to_gcs(records: list, ingested_at_compact: str) -> str:
    """Step 3: Stage raw (transformed) JSON in Cloud Storage as newline-delimited JSON,
    which is the format BigQuery's JSON load job expects."""
    client = storage.Client(project=PROJECT_ID)
    bucket = client.bucket(BUCKET_NAME)
    blob_name = f"raw/weather_{ingested_at_compact}.json"
    blob = bucket.blob(blob_name)

    ndjson = "\n".join(json.dumps(r) for r in records)
    blob.upload_from_string(ndjson, content_type="application/json")

    gcs_uri = f"gs://{BUCKET_NAME}/{blob_name}"
    logger.info(f"Wrote {len(records)} records to {gcs_uri}")
    return gcs_uri


def _load_gcs_to_bigquery(gcs_uri: str) -> None:
    """Step 4: Load the staged GCS file into the BigQuery analytics table."""
    client = bigquery.Client(project=PROJECT_ID)
    dataset_ref = bigquery.DatasetReference(PROJECT_ID, DATASET_ID)

    # Ensure dataset exists
    try:
        client.get_dataset(dataset_ref)
    except Exception:
        logger.info(f"Creating dataset {DATASET_ID}")
        ds = bigquery.Dataset(dataset_ref)
        ds.location = "US"
        client.create_dataset(ds)

    table_ref = dataset_ref.table(TABLE_ID)
    job_config = bigquery.LoadJobConfig(
        source_format=bigquery.SourceFormat.NEWLINE_DELIMITED_JSON,
        schema=BQ_SCHEMA,
        write_disposition=bigquery.WriteDisposition.WRITE_APPEND,
        time_partitioning=bigquery.TimePartitioning(
            type_=bigquery.TimePartitioningType.DAY, field="forecast_time"
        ),
    )
    load_job = client.load_table_from_uri(gcs_uri, table_ref, job_config=job_config)
    load_job.result()  # wait for completion
    logger.info(f"Loaded {load_job.output_rows} rows into {DATASET_ID}.{TABLE_ID}")


@functions_framework.http
def fetch_and_load(request):
    """HTTP entry point, called by Cloud Scheduler every hour."""
    ingested_at_dt = datetime.now(timezone.utc)
    ingested_at_iso = ingested_at_dt.isoformat()
    ingested_at_compact = ingested_at_dt.strftime("%Y%m%dT%H%M%S")

    try:
        raw = _fetch_api_data()
        records = _transform_to_records(raw, ingested_at_iso)
        gcs_uri = _write_to_gcs(records, ingested_at_compact)
        _load_gcs_to_bigquery(gcs_uri)

        return {
            "status": "success",
            "records_loaded": len(records),
            "gcs_uri": gcs_uri,
        }, 200

    except Exception as e:
        logger.exception("Pipeline run failed")
        return {"status": "error", "message": str(e)}, 500
