"""Land a feed in the lake, one Airflow run's worth (its data interval).

- A window feed: one request for the interval, one file per hour it covers (or per part of an
  hour: a 5-minute interval is one file in its hour's folder). The interval is whole minutes, 1
  minute to 24 hours, and every row must fall inside it.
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


def raw_key(feed: Feed, start: datetime, end: datetime) -> str:
    """Where a window feed's rows from `start` to `end` (within one hour) land, under the lake's
    raw/ prefix: in the hour's folder, named by the hour (a whole hour) or by its start minute."""
    name = f"{start:%Y%m%dT%H}" if end - start == HOUR else f"{start:%Y%m%dT%H%M}"
    return f"raw/{feed.pipeline}/{feed.name}/dt={start:%Y-%m-%d}/hour={start:%H}/{feed.name}-{name}.jsonl.gz"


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
    """Pull `start <= timestamp < end` and write one file per hour (or part of an hour) it
    covers. Returns the keys written."""
    pieces = _pieces(start, end)

    body = {"stream": feed.spec, "window": {"from": _iso(start), "to": _iso(end)}}
    response = api.post(feed.endpoint, body)
    check_contract(response, feed.columns)

    rows_by_piece = _split(response["rows"], pieces)
    keys = []
    for piece in pieces:
        rows = rows_by_piece.get(piece, [])
        metadata = {"seed": str(response["seed"]), "row-count": str(len(rows)), "pulled-at": _iso(now)}
        key = raw_key(feed, *piece)
        store.write_rows(key, rows, metadata)
        keys.append(key)
    log.info(
        "landed %s rows of %s/%s for %s to %s",
        response["row_count"],
        feed.pipeline,
        feed.name,
        _iso(start),
        _iso(end),
    )
    return keys


def _pieces(start: datetime, end: datetime) -> list[tuple[datetime, datetime]]:
    """The window cut at each hour: (start, end) of the part inside each hour it covers."""
    start, end = start.astimezone(UTC), end.astimezone(UTC)
    for value in (start, end):
        if value != value.replace(second=0, microsecond=0):
            raise ValueError(f"{_iso(value)} is not on a whole minute")
    if not start < end <= start + MAX_WINDOW:
        raise ValueError(f"window {_iso(start)} to {_iso(end)} must be 1 minute to 24 hours long")
    pieces, piece_start = [], start
    while piece_start < end:
        next_hour = piece_start.replace(minute=0) + HOUR
        pieces.append((piece_start, min(next_hour, end)))
        piece_start = next_hour
    return pieces


def _split(
    rows: list[dict[str, Any]], pieces: list[tuple[datetime, datetime]]
) -> dict[tuple[datetime, datetime], list[dict[str, Any]]]:
    """Group rows by the piece they fall in. A row outside the window means the API broke its
    promise, so fail rather than drop it."""
    by_piece = defaultdict(list)
    for row in rows:
        at = datetime.fromisoformat(row["timestamp"])
        piece = next((p for p in pieces if p[0] <= at < p[1]), None)
        if piece is None:
            raise ContractError(f"row at {row['timestamp']} is outside the window asked for")
        by_piece[piece].append(row)
    return by_piece


def _iso(value: datetime) -> str:
    return value.astimezone(UTC).isoformat().replace("+00:00", "Z")
