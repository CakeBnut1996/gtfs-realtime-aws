"""S3 Writer for GTFS snapshot files."""

from __future__ import annotations

import json
import logging
from datetime import datetime, timezone
from typing import Any, Iterable

import boto3

logger = logging.getLogger(__name__)


def write_snapshot_to_s3(
    bucket_name: str,
    rows: Iterable[dict[str, Any]],
    ingest_run_id: str,
    aws_region: str = "us-east-1",
) -> str:
    """Write GTFS vehicle position records to S3 as JSON lines or Parquet."""
    s3_client = boto3.client("s3", region_name=aws_region)

    rows_list = list(rows)
    if not rows_list:
        logger.warning("No rows to write to S3.")
        return ""

    now = datetime.now(timezone.utc)
    date_str = now.strftime("%Y-%m-%d")
    timestamp_str = now.strftime("%Y%m%d_%H%M%S")

    s3_key = f"raw_vehicle_positions/service_date={date_str}/{ingest_run_id}_{timestamp_str}.json"

    body_content = "\n".join(json.dumps(row) for row in rows_list)

    s3_client.put_object(
        Bucket=bucket_name,
        Key=s3_key,
        Body=body_content.encode("utf-8"),
        ContentType="application/json",
    )

    logger.info("Uploaded %s records to s3://%s/%s", len(rows_list), bucket_name, s3_key)
    return s3_key
