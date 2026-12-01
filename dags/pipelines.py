"""The DAGs, generated from the pipeline files (pipelines/<name>.yaml).

- `<pipeline>_<feed>`, one per feed, on the feed's schedule (an hourly feed never waits on a
  daily one): the ingest image lands the run's data interval (`--start`/`--end`) in the lake,
  a window feed's rows for it or a snapshot feed's whole dataset as its day. A successful run
  updates the feed's asset.
- `<pipeline>_dbt`, one per pipeline: the dbt image builds the pipeline's models
  (dbt/models/<pipeline>/), whenever all of its window feeds have new data. Snapshot feeds
  don't trigger it: they're dimensions, read as of their latest snapshot.

Every task is its own pod in our namespace, as service account `tasks` (its IAM role). The
images are the ones tagged with the commit these DAGs were loaded from (the images workflow
tags every commit on main), unless IMAGE_TAG pins another. Image and bucket names come from
the platform's ConfigMap `aws` (account and region), so the account ID stays out of this repo.

Runs don't catch up from the pipeline's `start`: the first run is the latest complete interval.
Earlier intervals are backfilled on purpose (`airflow backfill create`).
"""

import functools
import operator
import os
from pathlib import Path

import pendulum
import yaml
from airflow.providers.cncf.kubernetes.operators.pod import KubernetesPodOperator
from airflow.sdk import DAG, Asset
from airflow.timetables.interval import CronDataIntervalTimetable
from kubernetes.client import models as k8s

# git-sync checks out the whole repo; this file is in its dags/.
PIPELINES_DIR = Path(__file__).resolve().parent.parent / "pipelines"


def commit() -> str:
    """The commit git-sync checked out: it keeps each one at .worktrees/<commit>/."""
    parts = Path(__file__).resolve().parts
    if ".worktrees" not in parts:
        raise RuntimeError("not in a git-sync checkout; set IMAGE_TAG")
    return parts[parts.index(".worktrees") + 1]


ACCOUNT = os.environ["AWS_ACCOUNT_ID"]
REGION = os.environ["AWS_REGION"]
IMAGE_TAG = os.environ.get("IMAGE_TAG") or commit()
LAKE_BUCKET = f"data-pipelines-lake-{ACCOUNT}"

# What every task pod gets besides its own arguments: the platform's account and region, and
# (only on the local kind cluster, which has no Pod Identity) short-lived AWS credentials.
TASK_ENV_FROM = [
    k8s.V1EnvFromSource(config_map_ref=k8s.V1ConfigMapEnvSource(name="aws")),
    k8s.V1EnvFromSource(secret_ref=k8s.V1SecretEnvSource(name="aws-credentials", optional=True)),
]


def image(name: str) -> str:
    return f"{ACCOUNT}.dkr.ecr.{REGION}.amazonaws.com/data-pipelines-{name}:{IMAGE_TAG}"


def feed_asset(pipeline: str, feed: str) -> Asset:
    """A feed's raw data in the lake, updated by each successful ingest run."""
    return Asset(name=f"{pipeline}_{feed}", uri=f"s3://{LAKE_BUCKET}/raw/{pipeline}/{feed}/")


def task_pod(task_id: str, pod_name: str, image_name: str, arguments: list[str], memory: str, **kwargs):
    return KubernetesPodOperator(
        task_id=task_id,
        name=pod_name.replace("_", "-"),
        image=image(image_name),
        arguments=arguments,
        env_from=TASK_ENV_FROM,
        # Its IAM role (data-pipelines-pod-tasks) comes with this service account.
        service_account_name="tasks",
        container_resources=k8s.V1ResourceRequirements(
            requests={"cpu": "100m", "memory": memory}, limits={"memory": memory}
        ),
        get_logs=True,
        on_finish_action="delete_pod",
        # Covers the minute after a merge when this commit's images aren't pushed yet, and
        # brief API, S3 or Athena failures.
        retries=2,
        retry_delay=pendulum.duration(minutes=5),
        **kwargs,
    )


for path in sorted(PIPELINES_DIR.glob("*.yaml")):
    pipeline, definition = path.stem, yaml.safe_load(path.read_text())
    start = pendulum.parse(definition["start"])

    for feed, spec in definition["feeds"].items():
        with DAG(
            dag_id=f"{pipeline}_{feed}",
            description=f"{definition['description']} Feed: {feed} ({spec['kind']}).",
            # Each run covers one interval of the schedule (an hour, a day), which ingest lands.
            # Airflow 3's default for a cron schedule gives runs no interval.
            schedule=CronDataIntervalTimetable(spec["schedule"], timezone="UTC"),
            start_date=start,
            catchup=False,
            max_active_runs=1,
            tags=["pipeline", pipeline, "ingest"],
        ):
            task_pod(
                "ingest",
                f"ingest-{pipeline}-{feed}",
                "ingest",
                [
                    "--pipeline", pipeline,
                    "--feed", feed,
                    "--start", "{{ data_interval_start.isoformat() }}",
                    "--end", "{{ data_interval_end.isoformat() }}",
                ],
                memory="512Mi",
                env_vars={"API_URL": os.environ["API_URL"], "LAKE_BUCKET": LAKE_BUCKET},
                outlets=[feed_asset(pipeline, feed)],
            )

    window_feeds = [feed for feed, spec in definition["feeds"].items() if spec["kind"] == "window"]
    with DAG(
        dag_id=f"{pipeline}_dbt",
        description=f"{definition['description']} dbt: bronze, silver and gold.",
        # When every window feed has new data (e.g. both hourly feeds have landed their hour).
        schedule=functools.reduce(operator.and_, (feed_asset(pipeline, feed) for feed in window_feeds)),
        start_date=start,
        catchup=False,
        max_active_runs=1,
        tags=["pipeline", pipeline, "dbt"],
    ):
        task_pod(
            "dbt_build",
            f"dbt-{pipeline}",
            "dbt",
            ["build", "--select", f"path:models/{pipeline}"],
            memory="1Gi",
        )
