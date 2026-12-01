import socket
from datetime import UTC, datetime

from ingest import metrics

START, END = datetime(2026, 12, 1, 10, tzinfo=UTC), datetime(2026, 12, 1, 11, tzinfo=UTC)


def test_lines_carry_rows_interval_end_and_length_labelled_by_feed():
    assert metrics.lines("sales", "transactions", 588, START, END) == [
        "ingest_rows_landed:588|c|#pipeline:sales,feed:transactions",
        f"ingest_last_interval_end_seconds:{int(END.timestamp())}|g|#pipeline:sales,feed:transactions",
        "ingest_interval_seconds:3600|g|#pipeline:sales,feed:transactions",
    ]


def test_sent_over_udp_when_a_host_is_set(monkeypatch):
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as server:
        server.bind(("127.0.0.1", 0))
        server.settimeout(2)
        monkeypatch.setenv("STATSD_HOST", "127.0.0.1")
        monkeypatch.setenv("STATSD_PORT", str(server.getsockname()[1]))
        metrics.send("sales", "transactions", 5, START, END)
        assert server.recv(1024).decode().startswith("ingest_rows_landed:5|c|")


def test_nothing_is_sent_without_a_host(monkeypatch):
    monkeypatch.delenv("STATSD_HOST", raising=False)
    metrics.send("sales", "transactions", 5, START, END)  # no error, nothing to check


def test_an_unreachable_host_is_only_logged(monkeypatch, caplog):
    monkeypatch.setenv("STATSD_HOST", "no-such-host.invalid")
    metrics.send("sales", "transactions", 5, START, END)
    assert "couldn't send metrics" in caplog.text
