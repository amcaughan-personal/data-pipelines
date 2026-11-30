"""Land one window of one feed:

    python -m ingest --pipeline payments --feed transactions \\
        --start 2026-11-29T10:00:00Z --end 2026-11-29T11:00:00Z

Configuration (environment variables):
- `API_URL`: the data-simulator API's base URL
- `LAKE_BUCKET`: the lake bucket
- `PIPELINES_DIR`: where the pipeline files are (default: `pipelines`)
"""

import argparse
import logging
import os
from datetime import UTC, datetime
from pathlib import Path

from ingest.api import ApiClient
from ingest.land import land_window
from ingest.pipelines import load_feed
from ingest.store import S3Store


def main() -> None:
    parser = argparse.ArgumentParser(prog="ingest", description="Land one window of one feed in the lake.")
    parser.add_argument("--pipeline", required=True, help="a file in pipelines/, without .yaml")
    parser.add_argument("--feed", required=True, help="one of the pipeline's feeds")
    parser.add_argument("--start", required=True, type=datetime.fromisoformat, help="window start (ISO 8601)")
    parser.add_argument("--end", required=True, type=datetime.fromisoformat, help="window end (ISO 8601)")
    args = parser.parse_args()

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    feed = load_feed(Path(os.environ.get("PIPELINES_DIR", "pipelines")), args.pipeline, args.feed)
    keys = land_window(
        ApiClient(os.environ["API_URL"]),
        S3Store(os.environ["LAKE_BUCKET"]),
        feed,
        args.start,
        args.end,
        now=datetime.now(UTC),
    )
    logging.getLogger("ingest").info("wrote %d files, first %s", len(keys), keys[0])


if __name__ == "__main__":
    main()
