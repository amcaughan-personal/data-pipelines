"""The DAGs, checked in the Airflow image the cluster runs (see .github/workflows/dags.yml).

Catches what would otherwise only show up on a cluster: a DAG that doesn't import, a schedule
whose runs have no time window, or task arguments that don't render.
"""

from pathlib import Path

import pendulum
import pytest
import yaml
from airflow.models.dagbag import DagBag

DAGS_DIR = Path(__file__).resolve().parent.parent / "dags"
PIPELINE_FILES = {
    path.stem: yaml.safe_load(path.read_text()) for path in (DAGS_DIR.parent / "pipelines").glob("*.yaml")
}
CROSS_PIPELINE = yaml.safe_load((DAGS_DIR.parent / "dbt" / "cross_pipeline.yaml").read_text())
# (pipeline, feed) for every feed in the pipeline files.
FEEDS = sorted(
    (pipeline, feed) for pipeline, definition in PIPELINE_FILES.items() for feed in definition["feeds"]
)


@pytest.fixture(scope="module")
def dagbag():
    return DagBag(dag_folder=str(DAGS_DIR), include_examples=False)


def test_dags_import(dagbag):
    assert dagbag.import_errors == {}


def test_a_dag_per_feed_and_a_dbt_dag_per_pipeline_and_group(dagbag):
    expected = (
        [f"{pipeline}_{feed}" for pipeline, feed in FEEDS]
        + [f"{p}_dbt" for p in PIPELINE_FILES]
        + [f"{group}_dbt" for group in CROSS_PIPELINE]
    )
    assert sorted(dagbag.dag_ids) == sorted(expected)


@pytest.mark.parametrize("pipeline, feed", FEEDS)
def test_ingest_updates_its_feed_s_asset(dagbag, pipeline, feed):
    (task,) = dagbag.dags[f"{pipeline}_{feed}"].tasks
    assert [outlet.name for outlet in task.outlets] == [f"{pipeline}_{feed}"]


@pytest.mark.parametrize(
    "pipeline", sorted(p for p, definition in PIPELINE_FILES.items() if "dbt" not in definition)
)
def test_dbt_runs_when_every_window_feed_has_new_data(dagbag, pipeline):
    dag = dagbag.dags[f"{pipeline}_dbt"]
    feeds = PIPELINE_FILES[pipeline]["feeds"]
    window = sorted(f"{pipeline}_{feed}" for feed, spec in feeds.items() if spec["kind"] == "window")
    condition = dag.timetable.asset_condition
    assert sorted(asset.name for asset in condition.objects) == window
    # All of them, not any: one run once every window feed has landed.
    assert type(condition).__name__ == "AssetAll"
    (task,) = dag.tasks
    assert task.arguments == [
        "build",
        "--select",
        f"path:models/{pipeline}",
        *[a for g in CROSS_PIPELINE for a in ("--exclude", f"tag:{g}")],
    ]


@pytest.mark.parametrize("pipeline, feed", FEEDS)
def test_runs_cover_a_whole_interval(dagbag, pipeline, feed):
    dag = dagbag.dags[f"{pipeline}_{feed}"]
    run = dag.timetable.next_dagrun_info(last_automated_data_interval=None, restriction=_from(dag))
    assert run.data_interval.end > run.data_interval.start


@pytest.mark.parametrize("pipeline, feed", FEEDS)
def test_ingest_arguments_render(dagbag, pipeline, feed):
    dag = dagbag.dags[f"{pipeline}_{feed}"]
    run = dag.timetable.next_dagrun_info(last_automated_data_interval=None, restriction=_from(dag))
    context = {"data_interval_start": run.data_interval.start, "data_interval_end": run.data_interval.end}
    for task in dag.tasks:
        args = task.render_template(task.arguments, context)
        start, end = args[args.index("--start") + 1], args[args.index("--end") + 1]
        assert pendulum.parse(end) > pendulum.parse(start), task.task_id
        assert args[args.index("--pipeline") + 1] == pipeline
        assert args[args.index("--feed") + 1] == feed


def _from(dag):
    from airflow.timetables.base import TimeRestriction

    return TimeRestriction(earliest=dag.start_date, latest=None, catchup=True)


def test_images_are_the_checkout_commit_s(tmp_path, monkeypatch):
    # Laid out as git-sync checks a commit out: .worktrees/<commit>/{dags,pipelines}.
    import shutil

    checkout = tmp_path / ".worktrees" / "0123abc"
    shutil.copytree(DAGS_DIR, checkout / "dags")
    shutil.copytree(DAGS_DIR.parent / "pipelines", checkout / "pipelines")
    monkeypatch.delenv("IMAGE_TAG", raising=False)

    bag = DagBag(dag_folder=str(checkout / "dags"), include_examples=False)

    assert bag.import_errors == {}
    for dag in bag.dags.values():
        for task in dag.tasks:
            assert task.image.rsplit("/", 1)[1] in (
                "data-pipelines-ingest:0123abc",
                "data-pipelines-dbt:0123abc",
            )


FIXTURE_PIPELINES = {
    # 5-minute readings, with its own hourly dbt schedule.
    "fast.yaml": """
description: Fast.
start: "2026-11-01T00:00:00Z"
dbt: {schedule: "@hourly"}
feeds:
  readings: {kind: window, schedule: "*/5 * * * *", endpoint: /x, columns: {a: string}, spec: {}}
""",
    # Snapshots only: its dbt runs on all of them.
    "slow.yaml": """
description: Slow.
start: "2026-11-01T00:00:00Z"
feeds:
  places: {kind: snapshot, schedule: "@daily", endpoint: /x, columns: {a: string}, spec: {}}
  things: {kind: snapshot, schedule: "@daily", endpoint: /x, columns: {a: string}, spec: {}}
""",
}
FIXTURE_CROSS = """
together:
  description: Both.
  reads: [fast, slow]
"""


@pytest.fixture(scope="module")
def fixture_bag(tmp_path_factory):
    import shutil

    checkout = tmp_path_factory.mktemp("repo") / ".worktrees" / "0123abc"
    shutil.copytree(DAGS_DIR, checkout / "dags")
    (checkout / "pipelines").mkdir()
    for name, text in FIXTURE_PIPELINES.items():
        (checkout / "pipelines" / name).write_text(text)
    (checkout / "dbt").mkdir()
    (checkout / "dbt" / "cross_pipeline.yaml").write_text(FIXTURE_CROSS)
    return DagBag(dag_folder=str(checkout / "dags"), include_examples=False)


def test_a_pipeline_s_own_dbt_schedule_wins(fixture_bag):
    assert fixture_bag.import_errors == {}
    timetable = fixture_bag.dags["fast_dbt"].timetable
    assert type(timetable).__name__ == "CronTriggerTimetable"
    assert timetable.expression in ("@hourly", "0 * * * *")


def test_without_window_feeds_dbt_runs_on_all_feeds(fixture_bag):
    condition = fixture_bag.dags["slow_dbt"].timetable.asset_condition
    assert sorted(a.name for a in condition.objects) == ["slow_places", "slow_things"]


def test_each_pipeline_s_dbt_updates_its_models_asset_and_leaves_group_tests_out(fixture_bag):
    for pipeline in ("fast", "slow"):
        (task,) = fixture_bag.dags[f"{pipeline}_dbt"].tasks
        assert [o.name for o in task.outlets] == [f"{pipeline}_models"]
        assert task.arguments[-2:] == ["--exclude", "tag:together"]


def test_a_cross_pipeline_group_runs_when_all_its_pipelines_have_rebuilt(fixture_bag):
    dag = fixture_bag.dags["together_dbt"]
    condition = dag.timetable.asset_condition
    assert type(condition).__name__ == "AssetAll"
    assert sorted(a.name for a in condition.objects) == ["fast_models", "slow_models"]
    (task,) = dag.tasks
    assert task.arguments == ["build", "--select", "path:models/together", "tag:together"]
