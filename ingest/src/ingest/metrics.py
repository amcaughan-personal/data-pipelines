"""What a run landed, sent to Airflow's StatsD exporter, which Prometheus scrapes:

- `ingest_rows_landed` (counter): rows written;
- `ingest_last_interval_end_seconds` (gauge): the end of the latest interval landed, as a Unix
  time, so the data's age is `time() - ingest_last_interval_end_seconds`;
- `ingest_interval_seconds` (gauge): how long the feed's intervals are, so an alert can say
  "more than two intervals behind" for every feed without knowing their schedules.

Each is labelled with the pipeline and feed (DogStatsD tags, which the exporter reads as labels).
Sent only when STATSD_HOST is set; a metric that can't be sent is logged, never an error: the
data has landed either way.
"""

import logging
import os
import socket
from datetime import datetime

log = logging.getLogger(__name__)


def lines(pipeline: str, feed: str, rows: int, start: datetime, end: datetime) -> list[str]:
    tags = f"#pipeline:{pipeline},feed:{feed}"
    return [
        f"ingest_rows_landed:{rows}|c|{tags}",
        f"ingest_last_interval_end_seconds:{int(end.timestamp())}|g|{tags}",
        f"ingest_interval_seconds:{int((end - start).total_seconds())}|g|{tags}",
    ]


def send(pipeline: str, feed: str, rows: int, start: datetime, end: datetime) -> None:
    host = os.environ.get("STATSD_HOST")
    if not host:
        return
    address = (host, int(os.environ.get("STATSD_PORT", "9125")))
    try:
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
            for line in lines(pipeline, feed, rows, start, end):
                sock.sendto(line.encode(), address)
    except OSError as error:
        log.warning("couldn't send metrics to %s:%s: %s", *address, error)
