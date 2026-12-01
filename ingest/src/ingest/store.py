"""The lake bucket: rows as gzipped JSON lines."""

import gzip
import json
from typing import Any

import boto3
from botocore.config import Config

# Retry throttling and transient errors with backoff and jitter.
S3_CONFIG = Config(retries={"mode": "standard", "max_attempts": 5})


def encode_rows(rows: list[dict[str, Any]]) -> bytes:
    """One JSON object per line, gzipped: the format Athena's JSON tables read."""
    return gzip.compress("".join(json.dumps(row) + "\n" for row in rows).encode())


class S3Store:
    def __init__(self, bucket: str, client: Any = None):
        self.bucket = bucket
        self.s3 = client or boto3.client("s3", config=S3_CONFIG)
        self.rows_written = 0

    def write_rows(self, key: str, rows: list[dict[str, Any]], metadata: dict[str, str]) -> None:
        self.rows_written += len(rows)
        self.s3.put_object(
            Bucket=self.bucket,
            Key=key,
            Body=encode_rows(rows),
            ContentType="application/x-ndjson",
            ContentEncoding="gzip",
            Metadata=metadata,
        )
