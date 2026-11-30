"""Land one window of a feed in the lake: one request, one file per hour.

The window comes from Airflow (a run's data interval) and must be whole hours. Each hour
lands at a fixed key, so re-running a window replaces its files rather than duplicating
rows. The response is checked against the feed's columns, and every row must fall inside
the window, before anything is written.
"""

import logging
from collections import defaultdict
from datetime import UTC, datetime, timedelta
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
