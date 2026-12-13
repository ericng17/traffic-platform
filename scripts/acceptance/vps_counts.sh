#!/bin/bash
set -euo pipefail
cd "$(dirname "$0")/../.."
# Run after vps_smoke.sh against its disposable demo, never the production project.
compose=(docker compose --env-file .env -p traffic-platform-demo -f infra/compose.yaml)
run_id="counts-28-13s-$(date -u +%Y%m%dT%H%M%SZ)"
mkdir -p data/validation
sampler_pid=
cleanup() {
  if [[ -n "$sampler_pid" ]]; then
    kill -TERM "$sampler_pid" 2>/dev/null || true
    wait "$sampler_pid" || true
  fi
  "${compose[@]}" cp "api:/data/validation/$run_id" data/validation/ || true
  "${compose[@]}" stop spark-backfill dispatch-backfill || true
}
trap cleanup EXIT
# Release the live fixture pipeline before starting the isolated backfill Spark worker.
"${compose[@]}" stop spark fixture-worker fixture-forecast archive
"${compose[@]}" --profile backfill up -d dispatch-backfill spark-backfill
python scripts/acceptance/sample_resources.py --run-id "$run_id" \
  --output "data/validation/$run_id-host" --duration-seconds 300 --interval-seconds 2 \
  --container traffic-platform-demo-postgres-1 --container traffic-platform-demo-kafka-1 \
  --container traffic-platform-demo-spark-backfill-1 &
sampler_pid=$!
"${compose[@]}" run --rm --no-deps --entrypoint python api \
  -m traffic_platform.acceptance_cli --execute --mode counts --duration-seconds 26 \
  --run-id "$run_id" --output-root /data/validation
