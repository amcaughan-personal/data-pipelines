# data-pipelines

Data pipelines that run on Airflow on the shared EKS cluster from
[eks-platform](https://github.com/amcaughan-personal/eks-platform), as its first tenant team.
Each pipeline pulls a feed from the [data-simulator API](https://github.com/amcaughan-personal/data-simulator-api),
lands it in S3 and models it with dbt on Athena. Every Airflow task runs as its own pod, so
work scales onto spot nodes and back to nothing.

**Status: in progress.** The to-do list below is the plan, and tracks what's built.

## How it fits with eks-platform

- **eks-platform** runs the cluster, Airflow itself and the shared add-ons, and onboards this
  repo as a tenant with one file, `gitops/tenants/data-pipelines/values.yaml`: a namespace
  with a budget and default pod sizes, an Argo CD project limited to this repo's `k8s/`
  folder and that namespace, traffic into the namespace only from inside it, and Pod
  Identity links from its service accounts to this repo's roles.
- **Pod roles** must be named `data-pipelines-pod-<name>` (this repo's CI already creates
  roles only with its own prefix and permissions boundary). eks-platform's CI role may hand
  any such role to pods, so no personal-infra change is needed per role.
- **Each pod role trusts only its own pods.** Pod Identity tags every credential request with
  the cluster, namespace and service account; each role's trust policy requires
  `kubernetes-namespace = data-pipelines` and its own `kubernetes-service-account`, so the role
  refuses any other pods, even ones the platform linked it to by mistake.
- **This repo** owns the work: pipeline definitions, DAGs, container images, and its own AWS
  resources (buckets, Glue databases, the IAM roles its pods use).
- Airflow pulls the DAGs from here with git-sync; anything else this repo runs on the cluster
  goes in `k8s/`, which Argo CD deploys into this repo's namespace.

## Planned layout

```
pipelines/     one file per pipeline: its feeds, each with its kind (window or snapshot),
               schedule, API spec and columns
dags/          one DAG generator reading pipelines/
ingest/        one container image: an API spec in, raw JSON lines in S3 out
dbt/           one dbt project, models/<pipeline>/
k8s/           what Argo CD deploys into this repo's namespace
infra/         Terragrunt. modules/: one AWS building block each (bucket, Glue database,
               Athena workgroup, ECR repository, raw table, pod role). live/<group>/<unit>/:
               one terragrunt.hcl per instance of a module, plus dependencies.hcl when it
               reads other units' outputs. Plan a group with `terragrunt run --all plan` from
               its folder. One environment, like the cluster. Pod roles: data-pipelines-pod-*
```

## To do

### Foundations
- [x] Terragrunt layout like the other repos (`root.hcl`, `.tool-versions`, CI plan, drift check)
- [x] personal-infra: plan and apply roles for this repo, its `infra-production` environment, required checks; `terragrunt-apply` on main (plan in the run summary, then apply after approval)
- [x] ECR repositories for the `ingest` and `dbt` images, and CI that builds and pushes them (`images` workflow; ingest now, dbt once it exists)
- [x] `infra/`: the lake (one bucket, a Glue database per layer, an Athena workgroup), and the pod role `data-pipelines-pod-tasks` (S3, Glue, Athena), trusting only `pods.eks.amazonaws.com` with `kubernetes-namespace = data-pipelines` and `kubernetes-service-account = tasks`

### The pipelines: a grocery chain's 20 stores
- [x] `pipelines/sales.yaml`: `transactions` and `refunds` (window, hourly), `stores` (snapshot, daily)
- [x] `pipelines/cold_chain.yaml`: freezer and chiller `readings` (window, every 5 minutes; dbt hourly)
- [x] `pipelines/inventory.yaml`: `stock` per product line per store (window, daily)
- [x] `ingest/`: pull a window from the API and write it to S3, one file per hour or part of one (tested locally against the API)
- [x] `dbt/`: bronze, silver and gold models per pipeline (`models/<pipeline>/`), and `store_overview` (stock at risk, a store scorecard) reading all three (`cross_pipeline.yaml`); `dbt parse` in CI
- [x] `dags/`: a DAG per feed (`<pipeline>_<feed>`, on its schedule, ingest as a KubernetesPodOperator task that updates the feed's asset) a dbt DAG per pipeline (`<pipeline>_dbt`, when all its window feeds have new data, or on its own schedule) and per cross-pipeline group (`<group>_dbt`, when every pipeline it reads has rebuilt)

### On the cluster
- [x] Our own Airflow in `k8s/`, deployed into our namespace by eks-platform's Argo CD (KubernetesExecutor, git-sync from `dags/`, Postgres from the platform's CloudNativePG, task logs to S3), built on kind first
- [x] Task pods run in our namespace: they count against its budget and get its pod roles
- [x] Task logs: Airflow lives in our namespace, so it reads live logs directly; finished tasks' logs are in S3 (`logs/airflow` in the lake, role `data-pipelines-pod-airflow`)
- [x] eks-platform: onboarded (`gitops/tenants/data-pipelines/values.yaml`: repo, `tasks` and `airflow` pod roles)
- [ ] Run every pipeline end to end on kind, then once on EKS

### Next
- [ ] Dashboards and alerts for this repo's pipelines (rows per hour, last successful dbt run)
- [ ] Design decisions doc
