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
# (pipeline, feed) for every feed in the pipeline files.
FEEDS = sorted(
    (path.stem, feed)
    for path in (DAGS_DIR.parent / "pipelines").glob("*.yaml")
    for feed in yaml.safe_load(path.read_text())["feeds"]
)


@pytest.fixture(scope="module")
def dagbag():
    return DagBag(dag_folder=str(DAGS_DIR), include_examples=False)


def test_dags_import(dagbag):
    assert dagbag.import_errors == {}


def test_one_dag_per_feed(dagbag):
    assert sorted(dagbag.dag_ids) == sorted(f"{pipeline}_{feed}" for pipeline, feed in FEEDS)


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


def test_ingest_image_is_the_checkout_commit(tmp_path, monkeypatch):
    # Laid out as git-sync checks a commit out: .worktrees/<commit>/{dags,pipelines}.
    import shutil

    checkout = tmp_path / ".worktrees" / "0123abc"
    shutil.copytree(DAGS_DIR, checkout / "dags")
    shutil.copytree(DAGS_DIR.parent / "pipelines", checkout / "pipelines")
    monkeypatch.delenv("INGEST_IMAGE_TAG", raising=False)

    bag = DagBag(dag_folder=str(checkout / "dags"), include_examples=False)

    assert bag.import_errors == {}
    for dag in bag.dags.values():
        for task in dag.tasks:
            assert task.image.endswith("/data-pipelines-ingest:0123abc"), task.task_id

