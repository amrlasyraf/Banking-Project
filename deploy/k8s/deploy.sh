#!/usr/bin/env bash
# Deploys the whole pipeline to a local minikube cluster. Run from the repository root:
#   bash deploy/k8s/deploy.sh
# Needs minikube, Helm and kubectl. Safe to run again: every step installs or upgrades.
set -euo pipefail

PROFILE=${MINIKUBE_PROFILE:-banking-lakehouse}
NAMESPACE=${K8S_NAMESPACE:-banking-lakehouse}
AIRFLOW_CHART_VERSION=1.22.0

for tool in minikube helm kubectl; do
  command -v "$tool" >/dev/null || { echo "Missing $tool. See the Kubernetes section of the README."; exit 1; }
done

echo "== 1. Start the cluster (Docker driver) =="
if ! minikube -p "$PROFILE" status >/dev/null 2>&1; then
  minikube start -p "$PROFILE" --driver=docker --cpus="${MINIKUBE_CPUS:-4}" --memory="${MINIKUBE_MEMORY:-8g}"
fi
kubectl config use-context "$PROFILE" >/dev/null

echo "== 2. Build the images inside the cluster, so no registry is needed =="
# Each build gets its own tag, so an upgrade changes the pods and Kubernetes restarts them on
# the new code. The tag is the commit, with a time suffix when there are uncommitted changes.
COMMIT=$(git rev-parse --short HEAD)
if [ -n "${IMAGE_TAG:-}" ]; then
  TAG=$IMAGE_TAG
elif [ "${SKIP_IMAGE_BUILD:-false}" = "true" ] || git diff --quiet HEAD; then
  TAG=$COMMIT
else
  TAG="$COMMIT-dirty-$(date +%Y%m%d%H%M%S)"
fi
PIPELINE_IMAGE=banking-lakehouse/airflow
PRODUCER_IMAGE=banking-lakehouse/producer
if [ "${SKIP_IMAGE_BUILD:-false}" = "true" ]; then
  echo "Skipped (SKIP_IMAGE_BUILD=true): using the images tagged $TAG already in the cluster"
else
  minikube -p "$PROFILE" image build -t "$PIPELINE_IMAGE:$TAG" -f docker/airflow/Dockerfile .
  minikube -p "$PROFILE" image build -t "$PRODUCER_IMAGE:$TAG" -f docker/producer/Dockerfile .
fi
echo "Image tag: $TAG"

echo "== 3. Platform services: databases, object storage, producer, setup job, dbt docs =="
helm upgrade --install banking-platform deploy/helm/banking-platform \
  --namespace "$NAMESPACE" --create-namespace \
  --set-file initFiles.platformDbSql=docker/platform-db/01-databases.sql \
  --set-file initFiles.sourceDbSql=docker/source-db/01-schema.sql \
  --set-file initFiles.seaweedfsStart=docker/seaweedfs/start.sh \
  --set images.pipeline="$PIPELINE_IMAGE:$TAG" \
  --set images.producer="$PRODUCER_IMAGE:$TAG" \
  --wait --timeout 10m

echo "== 4. Airflow, from the official Apache Airflow chart =="
helm repo add apache-airflow https://airflow.apache.org >/dev/null 2>&1 || true
helm repo update apache-airflow >/dev/null
# The database migration and admin user Jobs run on every upgrade. A finished Job cannot be
# changed, and the chart only removes it 5 minutes after it ends, so remove it first.
kubectl -n "$NAMESPACE" delete job airflow-run-airflow-migrations airflow-create-user --ignore-not-found
helm upgrade --install airflow apache-airflow/airflow \
  --version "$AIRFLOW_CHART_VERSION" \
  --namespace "$NAMESPACE" \
  --values deploy/helm/airflow-values.yaml \
  --set defaultAirflowTag="$TAG" \
  --wait --timeout 15m

echo "== Done =="
kubectl -n "$NAMESPACE" get pods
cat <<EOF

Open the Airflow UI:  kubectl -n $NAMESPACE port-forward svc/airflow-api-server 8080:8080
Open the dbt docs:    kubectl -n $NAMESPACE port-forward svc/dbt-docs 8081:8081
Then follow README step 2 with: kubectl -n $NAMESPACE exec airflow-scheduler-0 -c scheduler -- airflow ...
EOF
