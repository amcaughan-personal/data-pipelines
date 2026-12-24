import json

from ingest.__main__ import API_URL_PARAMETER, api_url, report


class FakeSsm:
    def get_parameter(self, Name):
        assert Name == API_URL_PARAMETER
        return {"Parameter": {"Value": "https://published.example.test/"}}


def test_uses_the_address_the_api_publishes(monkeypatch):
    monkeypatch.delenv("API_URL", raising=False)
    assert api_url(FakeSsm()) == "https://published.example.test/"


def test_api_url_overrides_the_published_address(monkeypatch):
    monkeypatch.setenv("API_URL", "https://local.example.test")
    assert api_url(FakeSsm()) == "https://local.example.test"


def test_reports_what_was_landed_when_airflow_collects(tmp_path):
    report(tmp_path, rows=588, files=1)
    assert json.loads((tmp_path / "return.json").read_text()) == {"rows": 588, "files": 1}


def test_reports_nothing_outside_airflow(tmp_path):
    report(tmp_path / "missing", rows=588, files=1)
    assert not (tmp_path / "missing").exists()
