import gzip
import json
from datetime import UTC, datetime

import pytest

from ingest.api import ContractError
from ingest.land import land_snapshot, land_window, raw_key, snapshot_key
from ingest.pipelines import Feed
from ingest.store import encode_rows

FEED = Feed(
    "payments",
    "transactions",
    "window",
    "/v1/streams/window",
    {"timestamp": "timestamp", "amount": "number"},
    {"seed": 1},
)
TYPES = {"timestamp": "timestamp", "amount": "number"}
NOW = datetime(2026, 11, 30, 12, 5, tzinfo=UTC)


def at(hour, minute=0):
    return datetime(2026, 11, 29, hour, minute, tzinfo=UTC)


class FakeApi:
    def __init__(self, rows, types=TYPES):
        self.rows, self.types, self.calls = rows, types, []

    def post(self, path, body):
        self.calls.append((path, body))
        return {"seed": 1, "row_count": len(self.rows), "types": self.types, "rows": self.rows}


class FakeStore:
    def __init__(self):
        self.objects = {}

    def write_rows(self, key, rows, metadata):
        self.objects[key] = (rows, metadata)


def row(hour, minute):
    return {"timestamp": f"2026-11-29T{hour:02d}:{minute:02d}:00Z", "amount": 1.5}


def test_one_request_one_file_per_hour():
    api, store = FakeApi([row(10, 5), row(11, 30), row(11, 59)]), FakeStore()

    keys = land_window(api, store, FEED, at(10), at(12), NOW)

    assert api.calls == [
        (
            "/v1/streams/window",
            {"stream": {"seed": 1}, "window": {"from": "2026-11-29T10:00:00Z", "to": "2026-11-29T12:00:00Z"}},
        )
    ]
    assert keys == [raw_key(FEED, at(10), at(11)), raw_key(FEED, at(11), at(12))]
    assert [len(store.objects[k][0]) for k in keys] == [1, 2]
    assert store.objects[keys[1]][1] == {"seed": "1", "row-count": "2", "pulled-at": "2026-11-30T12:05:00Z"}


def test_an_hour_without_rows_still_lands_an_empty_file():
    store = FakeStore()
    keys = land_window(FakeApi([row(10, 5)]), store, FEED, at(10), at(12), NOW)
    assert store.objects[keys[1]][0] == []


def test_keys_are_partitioned_by_day_and_hour():
    assert (
        raw_key(FEED, at(7), at(8))
        == "raw/payments/transactions/dt=2026-11-29/hour=07/transactions-20261129T07.jsonl.gz"
    )


def test_a_five_minute_window_is_one_file_in_its_hour_named_by_its_minute():
    store = FakeStore()
    keys = land_window(FakeApi([row(10, 5), row(10, 9)]), store, FEED, at(10, 5), at(10, 10), NOW)
    assert keys == ["raw/payments/transactions/dt=2026-11-29/hour=10/transactions-20261129T1005.jsonl.gz"]
    assert len(store.objects[keys[0]][0]) == 2


def test_a_window_across_an_hour_is_cut_at_the_hour():
    store = FakeStore()
    keys = land_window(FakeApi([row(10, 50), row(11, 10)]), store, FEED, at(10, 45), at(11, 15), NOW)
    # Neither part is a whole hour, so both are named by their start minute.
    assert [k.rsplit("/", 1)[1] for k in keys] == [
        "transactions-20261129T1045.jsonl.gz",
        "transactions-20261129T1100.jsonl.gz",
    ]
    assert [len(store.objects[k][0]) for k in keys] == [1, 1]


def test_nothing_is_written_when_the_columns_differ():
    store = FakeStore()
    with pytest.raises(ContractError):
        land_window(FakeApi([row(10, 5)], types={"timestamp": "string"}), store, FEED, at(10), at(11), NOW)
    assert store.objects == {}


def test_nothing_is_written_when_a_row_is_outside_the_window():
    store = FakeStore()
    with pytest.raises(ContractError, match="outside the window"):
        land_window(FakeApi([row(10, 5), row(12, 0)]), store, FEED, at(10), at(12), NOW)
    assert store.objects == {}


@pytest.mark.parametrize(
    "start, end",
    [
        (at(10, 30).replace(second=15), at(11)),
        (at(10), at(10)),
        (at(11), at(10)),
        (at(0), datetime(2026, 11, 30, 1, tzinfo=UTC)),
    ],
)
def test_window_must_be_1_minute_to_24_hours_of_whole_minutes(start, end):
    with pytest.raises(ValueError):
        land_window(FakeApi([]), FakeStore(), FEED, start, end, NOW)


def test_rows_are_gzipped_json_lines():
    assert gzip.decompress(encode_rows([{"a": 1}, {"a": 2}])).decode().splitlines() == [
        json.dumps({"a": 1}),
        json.dumps({"a": 2}),
    ]


MERCHANTS = Feed("payments", "merchants", "snapshot", "/v1/datasets", {"merchant_id": "string"}, {"seed": 2})


def test_a_snapshot_is_the_whole_dataset_as_the_interval_s_day():
    api, store = (
        FakeApi([{"merchant_id": "a"}, {"merchant_id": "b"}], types={"merchant_id": "string"}),
        FakeStore(),
    )

    keys = land_snapshot(api, store, MERCHANTS, datetime(2026, 11, 29, tzinfo=UTC), NOW)

    assert api.calls == [("/v1/datasets", {"seed": 2})]
    assert keys == ["raw/payments/merchants/snapshot_date=2026-11-29/merchants-20261129.jsonl.gz"]
    assert keys == [snapshot_key(MERCHANTS, datetime(2026, 11, 29).date())]
    assert len(store.objects[keys[0]][0]) == 2


def test_a_snapshot_starts_at_midnight():
    with pytest.raises(ValueError, match="midnight"):
        land_snapshot(FakeApi([]), FakeStore(), MERCHANTS, datetime(2026, 11, 29, 1, tzinfo=UTC), NOW)


def test_nothing_is_written_when_a_snapshot_s_columns_differ():
    store = FakeStore()
    with pytest.raises(ContractError):
        land_snapshot(
            FakeApi([], types={"other": "string"}), store, MERCHANTS, datetime(2026, 11, 29, tzinfo=UTC), NOW
        )
    assert store.objects == {}
