import pytest

from ingest.pipelines import load_feed


def test_every_pipeline_feed_loads(pipelines_dir):
    import yaml

    for path in pipelines_dir.glob("*.yaml"):
        for feed in yaml.safe_load(path.read_text())["feeds"]:
            loaded = load_feed(pipelines_dir, path.stem, feed)
            assert loaded.columns and loaded.spec and loaded.endpoint.startswith("/")


def test_unknown_feed_names_the_feeds_there_are(pipelines_dir):
    with pytest.raises(ValueError, match="transactions"):
        load_feed(pipelines_dir, "payments", "nope")


def test_unknown_column_type_is_refused(tmp_path):
    (tmp_path / "p.yaml").write_text(
        "feeds:\n  f:\n    kind: window\n    endpoint: /x\n    columns: {a: datetime}\n    spec: {}\n"
    )
    with pytest.raises(ValueError, match="unknown types"):
        load_feed(tmp_path, "p", "f")


def test_unknown_kind_is_refused(tmp_path):
    (tmp_path / "p.yaml").write_text(
        "feeds:\n  f:\n    kind: stream\n    endpoint: /x\n    columns: {a: string}\n    spec: {}\n"
    )
    with pytest.raises(ValueError, match="kind"):
        load_feed(tmp_path, "p", "f")
