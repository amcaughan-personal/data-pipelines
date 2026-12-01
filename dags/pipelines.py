"""One DAG per feed in the pipeline files (pipelines/<name>.yaml): `<pipeline>_<feed>`, on the
feed's schedule, so an hourly feed never waits on a daily one.

Each DAG's task is the ingest image, as its own pod in our namespace, landing the run's data
interval (`--start`/`--end`) in the lake: a window feed's rows for it, a snapshot feed's whole
dataset as its day. The image and
bucket names come from the platform's ConfigMap `aws` (account and region), so the account ID
stays out of this repo. The image is the one tagged with the commit these DAGs were loaded
from (the images workflow tags every commit on main), unless INGEST_IMAGE_TAG pins another.

Runs don't catch up from the pipeline's `start`: the first run is the latest complete interval.
Earlier intervals are backfilled on purpose (`airflow backfill create`).
"""

import os
from pathlib import Path

import pendulum
import yaml
from airflow.providers.cncf.kubernetes.operators.pod import KubernetesPodOperator
from airflow.sdk import DAG
from airflow.timetables.interval import CronDataIntervalTimetable
from kubernetes.client import models as k8s

# git-sync checks out the whole repo; this file is in its dags/.
PIPELINES_DIR = Path(__file__).resolve().parent.parent / "pipelines"


def commit() -> str:
    """The commit git-sync checked out: it keeps each one at .worktrees/<commit>/."""
    parts = Path(__file__).resolve().parts
    if ".worktrees" not in parts:
        raise RuntimeError("not in a git-sync checkout; set INGEST_IMAGE_TAG")
    return parts[parts.index(".worktrees") + 1]


ACCOUNT = os.environ["AWS_ACCOUNT_ID"]
REGION = os.environ["AWS_REGION"]
INGEST_IMAGE_TAG = os.environ.get("INGEST_IMAGE_TAG") or commit()
INGEST_IMAGE = f"{ACCOUNT}.dkr.ecr.{REGION}.amazonaws.com/data-pipelines-ingest:{INGEST_IMAGE_TAG}"
LAKE_BUCKET = f"data-pipelines-lake-{ACCOUNT}"

# What every task pod gets besides its own arguments: the platform's account and region, and
# (only on the local kind cluster, which has no Pod Identity) short-lived AWS credentials.
TASK_ENV_FROM = [
    k8s.V1EnvFromSource(config_map_ref=k8s.V1ConfigMapEnvSource(name="aws")),
    k8s.V1EnvFromSource(secret_ref=k8s.V1SecretEnvSource(name="aws-credentials", optional=True)),
]


def ingest_task(pipeline: str, feed: str) -> KubernetesPodOperator:
    return KubernetesPodOperator(
        task_id="ingest",
        name=f"ingest-{pipeline}-{feed}".replace("_", "-"),
        image=INGEST_IMAGE,
        arguments=[
            "--pipeline", pipeline,
            "--feed", feed,
            "--start", "{{ data_interval_start.isoformat() }}",
            "--end", "{{ data_interval_end.isoformat() }}",
        ],
        env_vars={"API_URL": os.environ["API_URL"], "LAKE_BUCKET": LAKE_BUCKET},
        env_from=TASK_ENV_FROM,
        # Its IAM role (data-pipelines-pod-tasks) comes with this service account.
        service_account_name="tasks",
        container_resources=k8s.V1ResourceRequirements(
            requests={"cpu": "100m", "memory": "256Mi"}, limits={"memory": "512Mi"}
        ),
        get_logs=True,
        on_finish_action="delete_pod",
        # Covers the minute after a merge when this commit's image isn't pushed yet, and
        # brief API or S3 failures.
        retries=2,
        retry_delay=pendulum.duration(minutes=5),
    )


for path in sorted(PIPELINES_DIR.glob("*.yaml")):
    definition = yaml.safe_load(path.read_text())
    for feed, spec in definition["feeds"].items():
        with DAG(
            dag_id=f"{path.stem}_{feed}",
            description=f"{definition['description']} Feed: {feed} ({spec['kind']}).",
            # Each run covers one interval of the schedule (an hour, a day), which ingest lands.
            # Airflow 3's default for a cron schedule gives runs no interval.
            schedule=CronDataIntervalTimetable(spec["schedule"], timezone="UTC"),
            start_date=pendulum.parse(definition["start"]),
            catchup=False,
            max_active_runs=1,
            tags=["pipeline", path.stem],
        ):
            ingest_task(path.stem, feed)
