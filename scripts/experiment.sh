#!/usr/bin/env bash
# Run one experiment inside the cluster and copy its result to results/.
#   scripts/experiment.sh throughput --rate 1400
#   RESULT=detection-quiet scripts/experiment.sh detection --rate 140
set -euo pipefail
cd "$(dirname "$0")/.."

CLUSTER=${CLUSTER:-shop-resilience}
export KUBECONFIG=$PWD/tmp/kubeconfig  # Leaves the user's own configuration alone.
name=${RESULT:-$1}
output=/results/$name.json
kubectl() { command kubectl --context "kind-$CLUSTER" -n shop "$@"; }

revision=$(git rev-parse --short HEAD)
git diff --quiet HEAD -- src || revision+=-modified
kubectl exec bench -- env REVISION="$revision" shop-bench "$@" --output "$output"
mkdir -p results
kubectl exec bench -- cat "$output" >"results/$name.json"
