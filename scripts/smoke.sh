#!/usr/bin/env bash
# Check a running cluster: load without failures, then faults that callers have to notice.
set -euo pipefail
cd "$(dirname "$0")/.."

CLUSTER=${CLUSTER:-shop-resilience}
export KUBECONFIG=$PWD/tmp/kubeconfig  # Leaves the user's own configuration alone.
kubectl() { command kubectl --context "kind-$CLUSTER" -n shop "$@"; }

kubectl exec bench -- shop-bench throughput --rate 60 --duration 15 --load-processes 1 \
  --output /results/smoke.json
kubectl exec bench -- python -c '
import json
result = json.load(open("/results/smoke.json"))
print({key: result[key] for key in ("requests", "succeeded", "p99_ms", "service_requests_per_s")})
assert result["requests"] > 500
assert result["succeeded"] >= 0.99 * result["requests"]
assert all(rate > 0 for rate in result["requests_per_s_by_service"].values())
'

kubectl exec bench -- shop-bench detection --rate 60 --repeats 1 --services sessions pricing \
  --load-processes 1 --output /results/smoke.json
kubectl exec bench -- python -c '
import json
trials = json.load(open("/results/smoke.json"))["trials"]
assert len(trials) == 8
assert all(trial["missed"] == 0 for trial in trials), trials
'
