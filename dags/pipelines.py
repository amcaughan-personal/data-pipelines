"""One DAG per pipeline file (pipelines/<name>.yaml), on the pipeline's schedule.

Each feed in the pipeline is an ingest task: the ingest image, as its own pod in our
namespace, landing the run's data interval (`--start`/`--end`) in the lake. The image and
bucket names come from the platform's ConfigMap `aws` (account and region), so the account ID
stays out of this repo; the ingest image's tag is pinned in k8s/values.yaml.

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

ACCOUNT = os.environ["AWS_ACCOUNT_ID"]
REGION = os.environ["AWS_REGION"]
INGEST_IMAGE = f"{ACCOUNT}.dkr.ecr.{REGION}.amazonaws.com/data-pipelines-ingest:{os.environ['INGEST_IMAGE_TAG']}"
LAKE_BUCKET = f"data-pipelines-lake-{ACCOUNT}"

# What every task pod gets besides its own arguments: the platform's account and region, and
# (only on the local kind cluster, which has no Pod Identity) short-lived AWS credentials.
TASK_ENV_FROM = [
    k8s.V1EnvFromSource(config_map_ref=k8s.V1ConfigMapEnvSource(name="aws")),
    k8s.V1EnvFromSource(secret_ref=k8s.V1SecretEnvSource(name="aws-credentials", optional=True)),
]


def ingest_task(pipeline: str, feed: str) -> KubernetesPodOperator:
    return KubernetesPodOperator(
        task_id=f"ingest_{feed}",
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
    )


for path in sorted(PIPELINES_DIR.glob("*.yaml")):
    definition = yaml.safe_load(path.read_text())
    with DAG(
        dag_id=path.stem,
        description=definition["description"],
        # Each run covers one interval of the schedule (e.g. an hour), which ingest lands.
        # Airflow 3's default for a cron schedule gives runs no interval.
        schedule=CronDataIntervalTimetable(definition["schedule"], timezone="UTC"),
        start_date=pendulum.parse(definition["start"]),
        catchup=False,
        max_active_runs=1,
        tags=["pipeline"],
    ):
        for feed in definition["feeds"]:
            ingest_task(path.stem, feed)
