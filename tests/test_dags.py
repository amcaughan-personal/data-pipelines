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
# (pipeline, feed) for every feed in the pipeline files.
FEEDS = sorted((pipeline, feed) for pipeline, definition in PIPELINE_FILES.items() for feed in definition["feeds"])


@pytest.fixture(scope="module")
def dagbag():
    return DagBag(dag_folder=str(DAGS_DIR), include_examples=False)


def test_dags_import(dagbag):
    assert dagbag.import_errors == {}


def test_a_dag_per_feed_and_a_dbt_dag_per_pipeline(dagbag):
    expected = [f"{pipeline}_{feed}" for pipeline, feed in FEEDS] + [f"{p}_dbt" for p in PIPELINE_FILES]
    assert sorted(dagbag.dag_ids) == sorted(expected)


@pytest.mark.parametrize("pipeline, feed", FEEDS)
def test_ingest_updates_its_feed_s_asset(dagbag, pipeline, feed):
    (task,) = dagbag.dags[f"{pipeline}_{feed}"].tasks
    assert [outlet.name for outlet in task.outlets] == [f"{pipeline}_{feed}"]


@pytest.mark.parametrize("pipeline", sorted(PIPELINE_FILES))
def test_dbt_runs_when_every_window_feed_has_new_data(dagbag, pipeline):
    dag = dagbag.dags[f"{pipeline}_dbt"]
    feeds = PIPELINE_FILES[pipeline]["feeds"]
    window = sorted(f"{pipeline}_{feed}" for feed, spec in feeds.items() if spec["kind"] == "window")
    condition = dag.timetable.asset_condition
    assert sorted(asset.name for asset in condition.objects) == window
    # All of them, not any: one run once every window feed has landed.
    assert type(condition).__name__ == "AssetAll"
    (task,) = dag.tasks
    assert task.arguments == ["build", "--select", f"path:models/{pipeline}"]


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
            assert task.image.rsplit("/", 1)[1] in ("data-pipelines-ingest:0123abc", "data-pipelines-dbt:0123abc")

