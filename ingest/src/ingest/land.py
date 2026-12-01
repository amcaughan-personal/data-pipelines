"""Land a feed in the lake, one Airflow run's worth (its data interval).

- A window feed: one request for the interval, one file per hour. The interval must be whole
  hours, and every row must fall inside it.
- A snapshot feed: one request for the whole dataset, one file for the interval's day.

Each lands at fixed keys, so re-running an interval replaces its files rather than duplicating
rows. Every response is checked against the feed's columns before anything is written.
"""

import logging
from collections import defaultdict
from datetime import UTC, date, datetime, timedelta
from typing import Any, Protocol

from ingest.api import ContractError, check_contract
from ingest.pipelines import Feed

log = logging.getLogger(__name__)

HOUR = timedelta(hours=1)

# One request covers the whole window. A day of a feed stays far inside the API's
# 100,000-cell response limit at the rates the pipelines use.
MAX_WINDOW = timedelta(hours=24)


class Api(Protocol):
    def post(self, path: str, body: dict[str, Any]) -> dict[str, Any]: ...


class Store(Protocol):
    def write_rows(self, key: str, rows: list[dict[str, Any]], metadata: dict[str, str]) -> None: ...


def raw_key(feed: Feed, hour: datetime) -> str:
    """Where an hour of a feed lands, under the lake's raw/ prefix."""
    return (
        f"raw/{feed.pipeline}/{feed.name}/dt={hour:%Y-%m-%d}/hour={hour:%H}/"
        f"{feed.name}-{hour:%Y%m%dT%H}.jsonl.gz"
    )


def snapshot_key(feed: Feed, day: date) -> str:
    """Where a day's snapshot of a feed lands, under the lake's raw/ prefix."""
    return f"raw/{feed.pipeline}/{feed.name}/snapshot_date={day:%Y-%m-%d}/{feed.name}-{day:%Y%m%d}.jsonl.gz"


def land_snapshot(api: Api, store: Store, feed: Feed, start: datetime, now: datetime) -> list[str]:
    """Pull the whole dataset and write it as the snapshot of the interval's day (its start,
    which must be midnight UTC). Returns the key written."""
    start = start.astimezone(UTC)
    if start != start.replace(hour=0, minute=0, second=0, microsecond=0):
        raise ValueError(f"a snapshot's interval starts at midnight UTC, not {_iso(start)}")

    response = api.post(feed.endpoint, feed.spec)
    check_contract(response, feed.columns)

    key = snapshot_key(feed, start.date())
    metadata = {
        "seed": str(response["seed"]),
        "row-count": str(len(response["rows"])),
        "pulled-at": _iso(now),
    }
    store.write_rows(key, response["rows"], metadata)
    log.info("landed %s rows of %s/%s at %s", response["row_count"], feed.pipeline, feed.name, key)
    return [key]


def land_window(
    api: Api, store: Store, feed: Feed, start: datetime, end: datetime, now: datetime
) -> list[str]:
    """Pull `start <= timestamp < end` and write one file per hour. Returns the keys written."""
    hours = _hours(start, end)

    body = {"stream": feed.spec, "window": {"from": _iso(start), "to": _iso(end)}}
    response = api.post(feed.endpoint, body)
    check_contract(response, feed.columns)

    rows_by_hour = _split_by_hour(response["rows"], hours)
    keys = []
    for hour in hours:
        rows = rows_by_hour.get(hour, [])
        metadata = {"seed": str(response["seed"]), "row-count": str(len(rows)), "pulled-at": _iso(now)}
        store.write_rows(raw_key(feed, hour), rows, metadata)
        keys.append(raw_key(feed, hour))
    log.info(
        "landed %s rows of %s/%s for %s to %s",
        response["row_count"],
        feed.pipeline,
        feed.name,
        _iso(start),
        _iso(end),
    )
    return keys


def _hours(start: datetime, end: datetime) -> list[datetime]:
    start, end = start.astimezone(UTC), end.astimezone(UTC)
    for value in (start, end):
        if value != value.replace(minute=0, second=0, microsecond=0):
            raise ValueError(f"{_iso(value)} is not on the hour")
    if not start < end <= start + MAX_WINDOW:
        raise ValueError(f"window {_iso(start)} to {_iso(end)} must be 1 to 24 hours long")
    return [start + i * HOUR for i in range((end - start) // HOUR)]


def _split_by_hour(rows: list[dict[str, Any]], hours: list[datetime]) -> dict[datetime, list[dict[str, Any]]]:
    """Group rows by the hour they fall in. A row outside the window means the API broke its
    promise, so fail rather than drop it."""
    wanted = set(hours)
    by_hour = defaultdict(list)
    for row in rows:
        hour = datetime.fromisoformat(row["timestamp"]).replace(minute=0, second=0, microsecond=0)
        if hour not in wanted:
            raise ContractError(f"row at {row['timestamp']} is outside the window asked for")
        by_hour[hour].append(row)
    return by_hour


def _iso(value: datetime) -> str:
    return value.astimezone(UTC).isoformat().replace("+00:00", "Z")
