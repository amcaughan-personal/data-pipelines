"""The DAGs, generated from the pipeline files (pipelines/<name>.yaml).

- `<pipeline>_<feed>`, one per feed, on the feed's schedule (an hourly feed never waits on a
  daily one): the ingest image lands the run's data interval (`--start`/`--end`) in the lake,
  a window feed's rows for it or a snapshot feed's whole dataset as its day. A successful run
  updates the feed's asset.
- `<pipeline>_dbt`, one per pipeline: the dbt image builds the pipeline's models
  (dbt/models/<pipeline>/) on the pipeline's `dbt.schedule` if it sets one (e.g. hourly for a
  5-minute feed), else whenever all of its window feeds have new data (snapshot feeds are
  dimensions, read as of their latest snapshot), or all of its feeds if it has no window feeds.
  A successful run updates the pipeline's models asset.
- `<group>_dbt`, one per cross-pipeline group in dbt/cross_pipeline.yaml: builds
  dbt/models/<group>/, and the tests tagged with the group's name, once every pipeline it
  reads has rebuilt its models.

Every task is its own pod in our namespace, as service account `tasks` (its IAM role). The
images are the ones tagged with the commit these DAGs were loaded from (the images workflow
tags every commit on main), unless IMAGE_TAG pins another. Image and bucket names come from
the platform's ConfigMap `aws` (account and region), so the account ID stays out of this repo.

Runs don't catch up from the pipeline's `start`: the first run is the latest complete interval.
Earlier intervals are backfilled on purpose (`airflow backfill create`). To run one interval by
hand, trigger it with the interval's start as its logical date (`airflow dags trigger <dag>
--logical-date <start>`): a run triggered without one has no interval to land, and one before
the pipeline's `start` has no tasks.
"""

import os
import socket
from pathlib import Path

import pendulum
import yaml
from airflow.providers.cncf.kubernetes.operators.pod import KubernetesPodOperator
from airflow.sdk import DAG, Asset, AssetAll
from airflow.timetables.interval import CronDataIntervalTimetable
from kubernetes.client import models as k8s

# git-sync checks out the whole repo; this file is in its dags/.
REPO_DIR = Path(__file__).resolve().parent.parent
PIPELINES_DIR = REPO_DIR / "pipelines"
CROSS_PIPELINE_FILE = REPO_DIR / "dbt" / "cross_pipeline.yaml"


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


def models_asset(pipeline: str) -> Asset:
    """A pipeline's dbt models (across the lake's layers), updated by each successful dbt run."""
    return Asset(name=f"{pipeline}_models")


def all_of(assets: list[Asset]) -> AssetAll:
    """A schedule that runs once every one of these assets has been updated (even just one)."""
    return AssetAll(*assets)


def dbt_task(models: str, selection: list[str], outlets: list[Asset]):
    return task_pod("dbt_build", f"dbt-{models}", "dbt", ["build", *selection], memory="1Gi", outlets=outlets)


def ingest_metrics(pipeline: str, feed: str):
    """A success callback sending what an ingest run landed (its result: rows, files) to the
    StatsD exporter, which Prometheus scrapes, labelled with the pipeline and feed:

    - `ingest_rows_landed` (counter): rows written;
    - `ingest_last_interval_end_seconds` (gauge): the end of the latest interval landed, as a
      Unix time, so the data's age is `time() - ingest_last_interval_end_seconds`;
    - `ingest_interval_seconds` (gauge): how long the feed's intervals are, so one alert can say
      "more than two intervals behind" for every feed, whatever its schedule.

    It runs in Airflow's worker, not the task's pod: a pod that only lives seconds may send
    before the cluster's network policies know its address, and its metrics get dropped. A
    metric that can't be sent is logged, never an error: the data has landed either way.
    """

    def send(context) -> None:
        host = os.environ.get("STATSD_HOST")
        result = context["ti"].xcom_pull(task_ids=context["ti"].task_id) or {}
        if not host or "rows" not in result:
            return
        start, end = context["data_interval_start"], context["data_interval_end"]
        tags = f"#pipeline:{pipeline},feed:{feed}"
        lines = [
            f"ingest_rows_landed:{result['rows']}|c|{tags}",
            f"ingest_last_interval_end_seconds:{int(end.timestamp())}|g|{tags}",
            f"ingest_interval_seconds:{int((end - start).total_seconds())}|g|{tags}",
        ]
        try:
            with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
                for line in lines:
                    sock.sendto(line.encode(), (host, int(os.environ.get("STATSD_PORT", "9125"))))
        except OSError as error:
            context["ti"].log.warning("couldn't send ingest metrics to %s: %s", host, error)

    return send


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
        # A failed task's pod stays, with its logs, until it's looked at (kubectl delete).
        on_finish_action="delete_succeeded_pod",
        # Covers the minute after a merge when this commit's images aren't pushed yet, and
        # brief API, S3 or Athena failures.
        retries=2,
        retry_delay=pendulum.duration(minutes=5),
        **kwargs,
    )


# Model groups that read several pipelines' models. A test that reads several pipelines (say,
# that every sensor's store is in sales' stores) is tagged with the group that reads them all,
# and runs in that group's build, not in each pipeline's.
CROSS_PIPELINE = (
    yaml.safe_load(CROSS_PIPELINE_FILE.read_text()) if CROSS_PIPELINE_FILE.exists() else None
) or {}
GROUP_TESTS = [arg for group in CROSS_PIPELINE for arg in ("--exclude", f"tag:{group}")]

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
                    "--pipeline",
                    pipeline,
                    "--feed",
                    feed,
                    "--start",
                    "{{ data_interval_start.isoformat() }}",
                    "--end",
                    "{{ data_interval_end.isoformat() }}",
                ],
                memory="512Mi",
                env_vars={"API_URL": os.environ["API_URL"], "LAKE_BUCKET": LAKE_BUCKET},
                outlets=[feed_asset(pipeline, feed)],
                # Ingest's result (rows, files), sent on as metrics.
                do_xcom_push=True,
                on_success_callback=ingest_metrics(pipeline, feed),
            )

    feeds = definition["feeds"]
    window_feeds = [feed for feed, spec in feeds.items() if spec["kind"] == "window"]
    if "schedule" in definition.get("dbt", {}):
        dbt_schedule = definition["dbt"]["schedule"]
    else:
        dbt_schedule = all_of([feed_asset(pipeline, feed) for feed in (window_feeds or feeds)])
    with DAG(
        dag_id=f"{pipeline}_dbt",
        description=f"{definition['description']} dbt: bronze, silver and gold.",
        schedule=dbt_schedule,
        start_date=start,
        catchup=False,
        max_active_runs=1,
        tags=["pipeline", pipeline, "dbt"],
    ):
        dbt_task(
            pipeline, ["--select", f"path:models/{pipeline}", *GROUP_TESTS], outlets=[models_asset(pipeline)]
        )

for group, spec in CROSS_PIPELINE.items():
    with DAG(
        dag_id=f"{group}_dbt",
        description=f"{spec['description']} dbt, reading {', '.join(spec['reads'])}.",
        schedule=all_of([models_asset(pipeline) for pipeline in spec["reads"]]),
        start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
        catchup=False,
        max_active_runs=1,
        tags=["cross-pipeline", group, "dbt"],
    ):
        dbt_task(group, ["--select", f"path:models/{group}", f"tag:{group}"], outlets=[])
