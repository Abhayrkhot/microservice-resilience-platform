#!/usr/bin/env bash
# Create a kind cluster with the shop and its monitoring, or delete it.
#   scripts/cluster.sh up      build the image, create the cluster if needed, deploy
#   scripts/cluster.sh down    delete the cluster
set -euo pipefail
cd "$(dirname "$0")/.."

CLUSTER=${CLUSTER:-shop-resilience}
export KUBECONFIG=$PWD/tmp/kubeconfig  # Leaves the user's own configuration alone.
kubectl() { command kubectl --context "kind-$CLUSTER" "$@"; }

up() {
  mkdir -p tmp
  # Tagged by content, so only a changed image makes pods restart.
  local revision id image
  revision=$(git rev-parse --short HEAD)
  git diff --quiet HEAD -- src uv.lock Dockerfile || revision+=-modified
  id=$(docker build --quiet --build-arg REVISION="$revision" .)
  image=shop-resilience:${id:7:12}
  docker tag "$id" "$image"
  if ! kind get clusters | grep -qx "$CLUSTER"; then
    kind create cluster --name "$CLUSTER" --config deploy/kind.yaml --wait 120s
  fi
  kind load docker-image --name "$CLUSTER" "$image"

  # No controller replaces the bench pod.
  kubectl -n shop delete pod bench --ignore-not-found >/dev/null 2>&1 || true
  # The image is the only place with the Python environment the generator needs.
  docker run --rm "$image" shop-manifests --image "$image" --experiments | kubectl apply -f - >/dev/null

  kubectl apply -f deploy/observability.yaml >/dev/null
  config prometheus --from-file=deploy/prometheus.yaml --from-file=deploy/alerts.yaml
  config grafana --from-file=deploy/grafana
  kubectl -n observability rollout restart deployment/prometheus deployment/grafana >/dev/null

  kubectl -n shop rollout status deployment --timeout=300s >/dev/null
  kubectl -n observability rollout status deployment --timeout=300s >/dev/null
  echo "ready, use: export KUBECONFIG=$KUBECONFIG"
}

config() {
  local name=$1
  shift
  command kubectl create configmap "$name" -n observability "$@" --dry-run=client -o yaml |
    kubectl apply -f - >/dev/null
}

case "${1:-}" in
  up) up ;;
  down) kind delete cluster --name "$CLUSTER" ;;
  *) sed -n '2,4s/^# //p' "$0" >&2; exit 2 ;;
esac
