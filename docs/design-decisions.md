# Design decisions

Why this repo is built the way it is. The README says what's here; this says why, and what
each choice costs.

## One company, joined by store

The three pipelines are one business, a regional grocery chain with 20 stores: what it sells
(`sales`), whether its freezers and chillers hold temperature (`cold_chain`), and what's on its
shelves (`inventory`). Every feed carries `store_id`, so the models can answer questions no
single pipeline can, such as how much refrigerated stock was at risk when a unit failed
(`store_overview`). The data is synthetic, from the data-simulator API, with labelled
anomalies (card testing, refund bursts, doors left open, compressor failures) to check the
models' rules against.

## A pipeline is a file

`pipelines/<name>.yaml` holds everything about a pipeline: each feed's kind, schedule,
request, and the columns it must come back with. The DAGs, the ingest image and the raw Glue
tables all read it, so they can't disagree. Adding a feed is an entry there, two raw-table
units, its models, and its name in `k8s/values.yaml` for alerts; adding a pipeline is a new file. There is no per-pipeline code.

The columns are a contract: ingest checks every response's column types against them before
writing anything, so a change in the API fails the run instead of landing data the tables
can't read.

## One DAG per feed

Each feed has its own DAG on its own schedule: a 5-minute feed never waits on a daily one, and a
failed feed retries alone. The models are separate DAGs, triggered by data rather than time (see
"Triggered by data" below).

Feeds come in two kinds:

- **window**: an endless stream, landed one interval at a time. Each run lands exactly its
  interval, one file per hour or part of an hour, at a key that depends only on the interval.
  A rerun overwrites the same files, so runs are idempotent, and an hour with no rows still gets
  an (empty) file, so a rerun can't leave stale rows behind.
- **snapshot**: a whole dataset (the stores list), landed once a day as that day's snapshot. The
  models read the latest one.

Runs don't catch up from a pipeline's `start`: the first run is the latest complete interval.
History is filled on purpose. Small feeds can use Airflow's backfill, and big ones can call
ingest directly with longer windows of whole hours, which writes the same files hourly runs
would. The API's limit of 100,000 cells per response caps a window at about 14 hours for the
busiest feeds.

## Raw tables that never list the whole lake

The raw tables use Athena partition projection: partitions are computed from the date, with
no crawler and nothing to repair when files land. Projection has a cost, though: a query that
doesn't pin its dates lists one S3 prefix per possible partition. So each feed has two tables
over the same files:

- `<pipeline>_<feed>`: the last 14 days, read by every routine run;
- `<pipeline>_<feed>_history`: everything since `start`, read only for a deliberate rebuild
  (`--vars '{backfill: true}'`).

## dbt: views, then merged Iceberg tables

- **bronze**: views over the raw tables with types and names fixed, one row per raw row.
- **silver**: Iceberg tables, merged incrementally by key. Each run reprocesses from the day
  before its latest row (a missed hour gets picked up). That day is written into the query as a
  constant, because Athena prunes partitions only for constants. The run refuses to continue,
  saying how to catch up, if that day is older than the 14-day raw tables reach: a normal run
  would otherwise skip days silently.
- **gold**: tables rebuilt each run, small enough not to need merging. They leave out
  the latest day, which is still filling up (except the hourly temperature table). Earlier days
  can have gaps too, since the cluster goes down nightly and runs don't catch up, so tables that
  add up hourly or 5-minute feeds carry `hours_covered`. Dropping partial days instead would
  leave the tables almost empty between backfills.

Tests that read two pipelines' models (every sensor's store is a known store) are tagged with
the group that reads both, so they run where both are built.

## Triggered by data

Airflow Assets connect the DAGs:

- each ingest run updates its feed's asset;
- `<pipeline>_dbt` runs once all of the pipeline's window feeds have new data (snapshots are
  dimensions and don't trigger it). A pipeline can set its own schedule instead, like
  cold_chain's hourly dbt for 5-minute readings;
- each dbt run updates `<pipeline>_models`, and a cross-pipeline group (`dbt/cross_pipeline.yaml`)
  runs once every pipeline it reads has rebuilt.

So the store overview rebuilds after the latest sales hour, cold-chain hour and stock count
are all in, without a clock or a sensor polling for them.

## Images per commit

Every commit on main gets an `ingest` and a `dbt` image tagged with the commit (rebuilt only
when their inputs changed, retagged otherwise). The DAGs run the images tagged with the commit
git-sync loaded them from, so a DAG, the pipeline files and the code in its pods always match,
and rolling back the DAGs rolls back the code. A task retries for the minute after a merge when
its commit's images aren't pushed yet.

## A tenant of the platform

Airflow is this repo's, deployed by eks-platform's Argo CD into this repo's namespace, rather
than a shared Airflow or MWAA: the platform knows nothing about pipelines, and another team
could run something entirely different next to it.

- **KubernetesExecutor**, and every task a `KubernetesPodOperator` pod: no idle workers, and
  tasks scale onto Karpenter's spot nodes and away again.
- **Postgres from the platform's CloudNativePG**, declared here as a `Cluster`.
- **AWS access through Pod Identity**: `tasks` (the lake, Glue, Athena) and `airflow` (its own
  logs) are separate roles, each trusting only its own service account in this namespace.
- **Nothing durable in the cluster**: data, task logs and images live in S3 and ECR, so the
  cluster can be torn down any night.

On the local kind cluster there's no Pod Identity: a Secret holds short-lived credentials
(about an hour, `local-cluster.sh credentials`), and pods load it only if it exists, so the same
manifests run on both.

## Monitoring that knows each feed's schedule

Airflow's StatsD exporter is scraped by the platform's Prometheus, and every ingest run adds
three metrics: rows landed, the end of the latest interval landed, and the interval's length.
Ingest only reports what it landed, as its task result; Airflow's worker sends the metrics.
On EKS, network policies drop what a pod sends in its first few seconds, before the policies
know its address, and an ingest run can be over by then.
The last two make one alert rule work for every feed: `FeedBehind` fires when a feed is more
than two of its own intervals behind, whether it runs every 5 minutes or once a day, with
nothing to configure per feed. Alerts show in Alertmanager and Grafana, and are not sent
anywhere: the cluster only runs while someone is watching.

`scripts/status.sh` shows each DAG's latest run and any failed task pod, with the end of its log.
Failed pods are kept, because when a failure also stops the log upload, the pod is the only
record of why.
