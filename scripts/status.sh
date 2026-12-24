#!/usr/bin/env bash
# What the pipelines are doing, on whichever cluster kubectl points at (kind or EKS):
#
#   scripts/status.sh
#
# - every DAG: paused or not, and its latest run (state, how it was started, its data interval
#   or when it ran, how many runs);
# - every task pod that failed (they're kept until deleted), with the end of its log.
#
# Airflow's UI shows the same and more: kubectl -n demo-eks-data-pipelines port-forward
# svc/demo-eks-data-pipelines-api-server 8080, then http://localhost:8080.
set -euo pipefail
ns=demo-eks-data-pipelines

echo "DAGs (latest run)"
kubectl -n "$ns" exec -i deploy/demo-eks-data-pipelines-scheduler -c scheduler -- python - 2>/dev/null <<'PY'
from airflow.models import DagModel, DagRun
from airflow.utils.session import create_session

with create_session() as s:
    for dag in s.query(DagModel).filter(DagModel.is_stale.is_(False)).order_by(DagModel.dag_id):
        runs = s.query(DagRun).filter(DagRun.dag_id == dag.dag_id)
        latest = runs.order_by(DagRun.id.desc()).first()
        line = f"  {dag.dag_id:24} {'paused' if dag.is_paused else 'active':7}"
        if latest is None:
            print(line, "no runs")
            continue
        # Ingest runs cover an interval; dbt runs (asset-triggered or manual) don't.
        interval = (
            f"{latest.data_interval_start:%m-%d %H:%M} to {latest.data_interval_end:%m-%d %H:%M}"
            if latest.data_interval_start else f"{latest.run_after:%m-%d %H:%M}"
        )
        print(line, f"{latest.state:8} {latest.run_type:16} {interval:24} {runs.count()} runs")
PY

failed="$(kubectl -n "$ns" get pods --field-selector=status.phase=Failed -o name)"
echo
if [ -z "$failed" ]; then
  echo "No failed task pods."
fi
for pod in $failed; do
  echo "Failed: ${pod#pod/} (kubectl -n $ns delete $pod once seen)"
  kubectl -n "$ns" logs "$pod" --tail=15 | sed 's/^/  /'
done
