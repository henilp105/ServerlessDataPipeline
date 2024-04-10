"""
AWS Lambda Function
-------------------
Triggered by an S3 PUT event, this Lambda reads a JSON file from S3,
normalizes the data into tabular format using pandas,
and writes the cleansed data back to S3 in Parquet format
registered in the Glue Data Catalog.
"""

import os
import logging
import urllib.parse
from typing import Any, Dict

import awswrangler as wr
import pandas as pd

# -------------------- Configurations --------------------
S3_CLEANSED_LAYER: str = os.environ["s3_cleansed_layer"]
GLUE_CATALOG_DB_NAME: str = os.environ["glue_catalog_db_name"]
GLUE_CATALOG_TABLE_NAME: str = os.environ["glue_catalog_table_name"]
WRITE_DATA_OPERATION: str = os.environ["write_data_operation"]

# -------------------- Logger Setup --------------------
logger = logging.getLogger()
logger.setLevel(logging.INFO)


def process_s3_event(bucket: str, key: str) -> Dict[str, Any]:
    """
    Process a single S3 event record:
    - Reads raw JSON from S3.
    - Normalizes nested fields into tabular form.
    - Writes data as Parquet to the cleansed S3 bucket.
    """
    logger.info("Reading raw JSON from s3://%s/%s", bucket, key)

    # Read JSON into DataFrame
    df_raw: pd.DataFrame = wr.s3.read_json(f"s3://{bucket}/{key}")

    if "items" not in df_raw:
        raise ValueError("'items' key not found in the input JSON structure")

    df_normalized: pd.DataFrame = pd.json_normalize(df_raw["items"])
    logger.info("Data normalized, %d records extracted.", len(df_normalized))

    # Write DataFrame back to S3 in Parquet format
    wr_response = wr.s3.to_parquet(
        df=df_normalized,
        path=S3_CLEANSED_LAYER,
        dataset=True,
        database=GLUE_CATALOG_DB_NAME,
        table=GLUE_CATALOG_TABLE_NAME,
        mode=WRITE_DATA_OPERATION,
    )

    logger.info("Data successfully written to %s", S3_CLEANSED_LAYER)
    return wr_response


def lambda_handler(event: Dict[str, Any], context: Any) -> Dict[str, Any]:
    """
    AWS Lambda entry point.
    Expects an S3 PUT event in 'event'.
    """
    try:
        record = event["Records"][0]
        bucket = record["s3"]["bucket"]["name"]
        key = urllib.parse.unquote_plus(record["s3"]["object"]["key"], encoding="utf-8")

        logger.info("Triggered by file: s3://%s/%s", bucket, key)
        return process_s3_event(bucket, key)

    except Exception as e:
        logger.error("Error processing file from S3: %s", e, exc_info=True)
        raise
