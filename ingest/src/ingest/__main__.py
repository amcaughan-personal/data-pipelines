"""Land one Airflow run's worth (its data interval) of one feed:

    python -m ingest --pipeline sales --feed transactions \\
        --start 2026-11-29T10:00:00Z --end 2026-11-29T11:00:00Z

A window feed lands the interval's rows, a snapshot feed the whole dataset as the interval's day.

Configuration (environment variables):
- `API_URL`: the data-simulator API's base URL (default: the address the API publishes in SSM)
- `LAKE_BUCKET`: the lake bucket
- `PIPELINES_DIR`: where the pipeline files are (default: `pipelines`)

Run by Airflow's KubernetesPodOperator, it reports what it landed (rows, files) as the task's
result, in /airflow/xcom/return.json; Airflow turns that into metrics (dags/pipelines.py).
"""

import argparse
import json
import logging
import os
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import boto3

from ingest.api import ApiClient
from ingest.land import land_snapshot, land_window
from ingest.pipelines import load_feed
from ingest.store import S3Store

# Where the data-simulator API publishes its address (its front-door stack).
API_URL_PARAMETER = "/services/data-simulator-api/prod/url"

# Where KubernetesPodOperator collects a task's result from, when it asks for one.
RESULT_DIR = Path("/airflow/xcom")


def main() -> None:
    parser = argparse.ArgumentParser(prog="ingest", description="Land one interval of one feed in the lake.")
    parser.add_argument("--pipeline", required=True, help="a file in pipelines/, without .yaml")
    parser.add_argument("--feed", required=True, help="one of the pipeline's feeds")
    parser.add_argument(
        "--start", required=True, type=datetime.fromisoformat, help="interval start (ISO 8601)"
    )
    parser.add_argument("--end", required=True, type=datetime.fromisoformat, help="interval end (ISO 8601)")
    args = parser.parse_args()

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    feed = load_feed(Path(os.environ.get("PIPELINES_DIR", "pipelines")), args.pipeline, args.feed)
    api, store, now = ApiClient(api_url()), S3Store(os.environ["LAKE_BUCKET"]), datetime.now(UTC)
    if feed.kind == "snapshot":
        keys = land_snapshot(api, store, feed, args.start, now)
    else:
        keys = land_window(api, store, feed, args.start, args.end, now)
    logging.getLogger("ingest").info("wrote %d files, first %s", len(keys), keys[0])
    report(RESULT_DIR, rows=store.rows_written, files=len(keys))


def api_url(ssm: Any = None) -> str:
    """`API_URL` if it's set, otherwise the address the API publishes, so a new one needs no change here."""
    if url := os.environ.get("API_URL"):
        return url
    ssm = ssm or boto3.client("ssm", region_name=os.environ["AWS_REGION"])
    return ssm.get_parameter(Name=API_URL_PARAMETER)["Parameter"]["Value"]


def report(directory: Path, rows: int, files: int) -> None:
    """Leave what was landed for Airflow, if it's collecting (the directory exists)."""
    if directory.is_dir():
        (directory / "return.json").write_text(json.dumps({"rows": rows, "files": files}))


if __name__ == "__main__":
    main()
