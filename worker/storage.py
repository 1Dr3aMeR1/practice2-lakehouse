"""Две Iceberg-таблицы: исходные события и история справочника."""

import os
import time
from pathlib import Path

import pyarrow as pa
from pyiceberg.catalog import load_catalog
from scd import build_scd

RAW_SCHEMA = pa.schema([
    ("event_id", pa.string()), ("topic", pa.string()),
    ("partition", pa.int64()), ("kafka_offset", pa.int64()),
    ("source_lsn", pa.int64()), ("op", pa.string()),
    ("account_id", pa.int64()), ("owner_name", pa.string()),
    ("status", pa.string()), ("event_time", pa.timestamp("us", tz="UTC")),
])
SCD_SCHEMA = pa.schema([
    ("version_id", pa.string()), ("account_id", pa.int64()),
    ("owner_name", pa.string()), ("status", pa.string()),
    ("valid_from", pa.timestamp("us", tz="UTC")),
    ("valid_to", pa.timestamp("us", tz="UTC")), ("is_current", pa.bool_()),
])


def catalog():
    return load_catalog("lab", **{
        "type": "sql",
        "uri": os.getenv("CATALOG_URI", "sqlite:////state/catalog.db"),
        "warehouse": os.getenv("WAREHOUSE", "s3://warehouse"),
        "s3.endpoint": os.getenv("S3_ENDPOINT", "http://minio:9000"),
        "s3.access-key-id": os.getenv("AWS_ACCESS_KEY_ID", "student"),
        "s3.secret-access-key": os.environ["AWS_SECRET_ACCESS_KEY"],
        "s3.region": "us-east-1",
        "s3.force-virtual-addressing": "false",
        "py-io-impl": "pyiceberg.io.pyarrow.PyArrowFileIO",
    })


def prepare():
    Path("/state").mkdir(exist_ok=True)
    import boto3
    from botocore.exceptions import BotoCoreError, ClientError
    s3 = boto3.client("s3", endpoint_url=os.getenv("S3_ENDPOINT"))
    for attempt in range(60):
        try:
            s3.create_bucket(Bucket="warehouse")
            break
        except ClientError as error:
            if error.response["Error"]["Code"] in {
                "BucketAlreadyOwnedByYou", "BucketAlreadyExists"
            }:
                break
            if attempt == 59:
                raise
        except BotoCoreError:
            if attempt == 59:
                raise
        time.sleep(2)
    cat = catalog()
    cat.create_namespace_if_not_exists("lab")
    cat.create_table_if_not_exists("lab.cdc_events", schema=RAW_SCHEMA)
    cat.create_table_if_not_exists("lab.accounts_scd2", schema=SCD_SCHEMA)
    return cat


def apply_batch(cat, events):
    raw = cat.load_table("lab.cdc_events")
    stored = raw.scan().to_arrow().to_pylist()
    seen = {r["event_id"] for r in stored}
    fresh = []
    for event in events:
        if event and event["event_id"] not in seen:
            seen.add(event["event_id"])
            fresh.append(event)
    if fresh:
        raw.append(pa.Table.from_pylist(fresh, schema=RAW_SCHEMA))
    # После сбоя между Bronze и Silver повторяем построение даже при fresh=[].
    # Это важно: атомарность Iceberg относится к одной таблице, а не к двум.
    all_events = stored + fresh
    if all_events:
        versions = build_scd(all_events)
        cat.load_table("lab.accounts_scd2").overwrite(
            pa.Table.from_pylist(versions, schema=SCD_SCHEMA)
        )
    return len(fresh), len(all_events)
