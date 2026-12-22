#!/usr/bin/env bash
# Local Kubernetes stack in kind: the Flink Kubernetes Operator, then this repo's chart.
# CI runs exactly this (job "kubernetes"), then scripts/k8s_smoke_test.py.
#
#   docker compose build             # the three images this repo builds
#   deploy/kind/up.sh                # cluster + operator + chart (about 3 to 5 minutes)
#   python scripts/k8s_smoke_test.py
#   kind delete cluster --name nurse-stress
#
# Needs docker, kind, kubectl and helm 3. Every image is loaded from the local Docker into the
# node (nothing is pulled inside the cluster), so the chart runs with imagePullPolicy: Never.
set -euo pipefail
cd "$(dirname "$0")/../.."

CLUSTER=${CLUSTER:-nurse-stress}
NS=${NS:-nurse-stress}
NODE_IMAGE=${NODE_IMAGE:-kindest/node:v1.31.4}
OPERATOR_VERSION=${OPERATOR_VERSION:-1.10.0}
OPERATOR_CHART=https://archive.apache.org/dist/flink/flink-kubernetes-operator-${OPERATOR_VERSION}/flink-kubernetes-operator-${OPERATOR_VERSION}-helm.tgz
# Apache publishes the operator image on Docker Hub as well as ghcr.io; Docker Hub is used here.
OPERATOR_IMAGE=apache/flink-kubernetes-operator:${OPERATOR_VERSION}

BUILT=(nurse-stress-prediction-stress-prediction-service:latest nurse-stress-flink:latest nurse-stress-producer:latest)
PULLED=(confluentinc/cp-kafka:7.6.1 confluentinc/cp-schema-registry:7.6.1 influxdb:1.8 "$OPERATOR_IMAGE")

for img in "${BUILT[@]}"; do
  docker image inspect "$img" >/dev/null 2>&1 || { echo "missing image $img: run docker compose build" >&2; exit 1; }
done
for img in "${PULLED[@]}"; do
  docker image inspect "$img" >/dev/null 2>&1 || docker pull -q "$img"
done

if ! kind get clusters | grep -qx "$CLUSTER"; then
  kind create cluster --name "$CLUSTER" --image "$NODE_IMAGE" --config deploy/kind/kind-config.yaml --wait 120s
fi
# Not `kind load docker-image`: it imports with --all-platforms, which fails for pulled
# multi-platform images under Docker's containerd image store (only one platform is local).
NODE="${CLUSTER}-control-plane"
for img in "${BUILT[@]}" "${PULLED[@]}"; do
  echo "loading $img"
  docker save "$img" | docker exec -i "$NODE" ctr --namespace=k8s.io images import \
    --platform "linux/$(docker exec "$NODE" uname -m | sed 's/x86_64/amd64/;s/aarch64/arm64/')" \
    --digests --snapshotter=overlayfs -
done

# The operator watches only our namespace; its chart creates the "flink" service account there.
kubectl create namespace "$NS" --dry-run=client -o yaml | kubectl apply -f -
helm upgrade --install flink-kubernetes-operator "$OPERATOR_CHART" \
  --namespace flink-operator --create-namespace \
  --set image.repository="${OPERATOR_IMAGE%:*}" --set image.tag="${OPERATOR_IMAGE##*:}" \
  --set image.pullPolicy=Never \
  --set webhook.create=false \
  --set "watchNamespaces={$NS}" \
  --wait --timeout 5m

helm upgrade --install nurse-stress deploy/helm/nurse-stress \
  --namespace "$NS" \
  -f deploy/helm/nurse-stress/values-kind.yaml \
  --set-file sitesJson=config/sites.ci.json \
  --wait --timeout 10m
kubectl -n "$NS" get pods,flinkdeployment
