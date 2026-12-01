import json

from ingest.__main__ import report


def test_reports_what_was_landed_when_airflow_collects(tmp_path):
    report(tmp_path, rows=588, files=1)
    assert json.loads((tmp_path / "return.json").read_text()) == {"rows": 588, "files": 1}


def test_reports_nothing_outside_airflow(tmp_path):
    report(tmp_path / "missing", rows=588, files=1)
    assert not (tmp_path / "missing").exists()
