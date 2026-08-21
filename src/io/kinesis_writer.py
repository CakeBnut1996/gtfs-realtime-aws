"""Kinesis Writer for streaming (publishing) GTFS snapshot records to AWS Kinesis Data Streams."""

from __future__ import annotations

import json
import logging
from typing import Any, Iterable

import boto3

logger = logging.getLogger(__name__)


def write_records_to_kinesis(
    stream_name: str,
    rows: Iterable[dict[str, Any]],
    aws_region: str = "us-east-1",
) -> int:
    """Publish GTFS vehicle position records into AWS Kinesis Data Stream."""
    kinesis_client = boto3.client("kinesis", region_name=aws_region)

    rows_list = list(rows)
    if not rows_list:
        logger.warning("No rows to publish to Kinesis stream '%s'.", stream_name)
        return 0

    records = []
    for row in rows_list:
        partition_key = str(row.get("vehicle_id") or row.get("entity_id") or "default")
        records.append({
            "Data": json.dumps(row).encode("utf-8"),
            "PartitionKey": partition_key,
        })

    # Batch put_records in chunks of 500 (Kinesis API limit)
    chunk_size = 500
    successful_count = 0

    for i in range(0, len(records), chunk_size):
        chunk = records[i : i + chunk_size]
        response = kinesis_client.put_records(
            StreamName=stream_name,
            Records=chunk,
        )
        failed_count = response.get("FailedRecordCount", 0)
        successful_count += len(chunk) - failed_count

        if failed_count > 0:
            logger.warning(
                "Kinesis put_records had %s failed records out of %s in batch.",
                failed_count,
                len(chunk),
            )

    logger.info("Successfully published %s records to Kinesis stream '%s'.", successful_count, stream_name)
    return successful_count
