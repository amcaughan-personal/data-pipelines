"""Land one Airflow run's worth (its data interval) of one feed:

    python -m ingest --pipeline sales --feed transactions \\
        --start 2026-11-29T10:00:00Z --end 2026-11-29T11:00:00Z

A window feed lands the interval's rows, a snapshot feed the whole dataset as the interval's day.

Configuration (environment variables):
- `API_URL`: the data-simulator API's base URL
- `LAKE_BUCKET`: the lake bucket
- `PIPELINES_DIR`: where the pipeline files are (default: `pipelines`)
- `STATSD_HOST` (optional): where to send what the run landed (see metrics.py)
"""

import argparse
import logging
import os
from datetime import UTC, datetime
from pathlib import Path

from ingest import metrics
from ingest.api import ApiClient
from ingest.land import land_snapshot, land_window
from ingest.pipelines import load_feed
from ingest.store import S3Store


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
    api, store, now = ApiClient(os.environ["API_URL"]), S3Store(os.environ["LAKE_BUCKET"]), datetime.now(UTC)
    if feed.kind == "snapshot":
        keys = land_snapshot(api, store, feed, args.start, now)
    else:
        keys = land_window(api, store, feed, args.start, args.end, now)
    logging.getLogger("ingest").info("wrote %d files, first %s", len(keys), keys[0])
    metrics.send(feed.pipeline, feed.name, store.rows_written, args.start, args.end)


if __name__ == "__main__":
    main()
