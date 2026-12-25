# demo-eks-data-pipelines

> **Paused.** The AWS resources are torn down to save cost, so nothing is running. The code,
> infrastructure and CI are all here; [Resuming](#resuming) brings it back.

Data pipelines that run on Airflow on the shared EKS cluster from
[eks-platform](https://github.com/amcaughan-personal/eks-platform), as its first tenant team.
Each pipeline pulls a feed from the [data-simulator API](https://github.com/amcaughan-personal/data-simulator-api),
lands it in S3 and models it with dbt on Athena. Every Airflow task runs as its own pod, so
work scales onto spot nodes and back to nothing.

The data is one business, a regional grocery chain with 20 stores, in three pipelines that
join up by store. Why it's built this way, and what each choice gives up:
[design decisions](docs/design-decisions.md).

| Pipeline | Feeds | Models (gold) |
|---|---|---|
| `sales` | `transactions`, `refunds` (hourly), `stores` (daily snapshot) | daily sales by department, each store's month, the shape of a day, card-testing rule scored against the API's labels, refund reasons |
| `cold_chain` | freezer and chiller `readings` (every 5 minutes) | hourly temperatures per store, each sensor's day (completeness, excursions, false alarms) |
| `inventory` | `stock` per product line per store (daily) | daily stock and its value |
| `store_overview` (reads all three) | | refrigerated stock at risk when a unit went critical, a scorecard per store |

## How it fits with eks-platform

- **eks-platform** runs the cluster and the shared add-ons (Argo CD, Postgres, monitoring), and onboards this
  repo as a tenant with one file, `gitops/tenants/demo-eks-data-pipelines/values.yaml`: a namespace
  with a budget and default pod sizes, an Argo CD project limited to this repo's `k8s/`
  folder and that namespace, traffic into the namespace only from inside it, and Pod
  Identity links from its service accounts to this repo's roles.
- **Pod roles** must be named `demo-eks-data-pipelines-pod-<name>` (this repo's CI already creates
  roles only with its own prefix and permissions boundary). eks-platform's CI role may hand
  any such role to pods, so no personal-infra change is needed per role.
- **Each pod role trusts only its own pods.** Pod Identity tags every credential request with
  the cluster, namespace and service account; each role's trust policy requires
  `kubernetes-namespace = demo-eks-data-pipelines` and its own `kubernetes-service-account`, so the role
  refuses any other pods, even ones the platform linked it to by mistake.
- **This repo** owns the work: its own Airflow, pipeline definitions, DAGs, container images, and its own AWS
  resources (buckets, Glue databases, the IAM roles its pods use).
- Airflow pulls the DAGs from here with git-sync; anything else this repo runs on the cluster
  goes in `k8s/`, which Argo CD deploys into this repo's namespace.

## Layout

```
pipelines/     one file per pipeline: its feeds, each with its kind (window or snapshot),
               schedule, API spec and columns
dags/          one DAG generator reading pipelines/ and dbt/cross_pipeline.yaml
ingest/        one container image: an API spec in, raw JSON lines in S3 out
dbt/           one dbt project, models/<pipeline>/ and models/<group>/
k8s/           what Argo CD deploys into this repo's namespace: Airflow, its Postgres,
               monitoring (scrape config, alert rules, dashboards/)
infra/         Terragrunt. modules/: one AWS building block each (bucket, Glue database,
               Athena workgroup, ECR repository, raw table, pod role). live/<group>/<unit>/:
               one terragrunt.hcl per instance of a module, plus dependencies.hcl when it
               reads other units' outputs. Plan a group with `terragrunt run --all plan` from
               its folder. One environment, like the cluster. Pod roles: demo-eks-data-pipelines-pod-*
scripts/       status.sh: every DAG's latest run, and failed task pods with their logs
```

## How it runs

- **Ingest:** a DAG per feed (`<pipeline>_<feed>`) on the feed's schedule. Each run lands its
  interval at fixed keys in the lake (`raw/<pipeline>/<feed>/`), so reruns are idempotent, and
  updates the feed's Airflow asset.
- **Models:** `<pipeline>_dbt` runs when all of a pipeline's window feeds have new data (or on
  the pipeline's own `dbt.schedule`), and `store_overview_dbt` once all three pipelines have
  rebuilt. Raw tables are Glue tables with partition projection, recent ones (14 days) for
  routine runs and `_history` ones for rebuilds; silver is merged Iceberg, gold rebuilt.
- **Images:** every commit on main gets `ingest` and `dbt` images tagged with the commit, and
  the DAGs run the images of the commit they were loaded from.
- **Infrastructure:** pull requests get a plan comment; main applies after approval
  (`infra-production`). Destroys go by hand.

## Resuming

1. Run [terragrunt-apply](.github/workflows/terragrunt-apply.yml) (*Run workflow*) and approve it.
   It creates the lake, the image registries and the pod roles.
2. Revert the commit that paused it (`git log --grep '^Pause'`), which turns the automatic
   triggers back on. Merging that builds both images.
3. In eks-platform, set `enabled: true` in `gitops/clusters/main/tenants.yaml` and run its
   cluster-up, which links the pod roles (also needed if the cluster is already up).
4. Unpause the DAGs, as below. The lake starts empty and fills from the latest complete interval on.

## Running it

On the cluster (EKS, or kind from eks-platform's `scripts/local-cluster.sh`), every DAG
starts paused on each new cluster, as Airflow's database goes with the old one. Unpause them in
the UI or with `airflow dags unpause`. Then:

```bash
scripts/status.sh                                                    # runs, failed pods
kubectl -n demo-eks-data-pipelines port-forward svc/demo-eks-data-pipelines-api-server 8080   # Airflow UI
kubectl -n monitoring port-forward svc/monitoring-grafana 3000:80          # "Data pipelines" dashboard
```

Either way, tasks use this AWS account's image registry and lake bucket, so running them elsewhere
means applying `infra/` to your own account first. On kind, pods use your AWS session's
credentials, which last about an hour: when tasks fail
with expired credentials, run eks-platform's `scripts/local-cluster.sh credentials
demo-eks-data-pipelines tasks` again.

**Alerts** (in Grafana and Alertmanager): a DAG run failed, a feed more than two of its
intervals behind, a feed that hasn't started an hour after the cluster came up, Airflow's
scheduler stopped.

**Backfills:** runs start at the latest complete interval. To fill earlier days, run ingest for
whole hours (the same files hourly runs write; windows of up to about 14 hours for the busiest
feeds, the API's limit), then rebuild the models from the history tables:

```bash
docker run --rm --env-file aws.env <registry>/demo-eks-data-pipelines-ingest:<commit> \
  --pipeline sales --feed transactions --start 2026-11-24T00:00:00Z --end 2026-11-24T06:00:00Z
docker run --rm --env-file aws.env <registry>/demo-eks-data-pipelines-dbt:<commit> \
  build --full-refresh --vars '{backfill: true}'
```

(`aws.env`: AWS credentials, `AWS_REGION`, `LAKE_BUCKET`, `AWS_ACCOUNT_ID`.)

## Checks

Every pull request runs the org's security scan, formatting, ingest's tests, the DAG tests in
the Airflow image the cluster runs (`tests/`), `dbt parse`, kubeconform on `k8s/` (Airflow's
chart rendered with our values), and a Terragrunt plan when `infra/` or `pipelines/` change.
