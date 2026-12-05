#!/bin/bash
set -euo pipefail
cd "$(dirname "$0")/.."
# Run on a VPS/CI with a generated .env. Real models and source services are not started here.
export DEMO_DIR="/data/demo-$(date +%s)"
compose=(docker compose --env-file .env -p traffic-platform-demo -f infra/compose.yaml)
if [[ "${BUDGET:-0}" == "1" ]]; then
  compose+=(-f infra/compose.budget.yaml)
fi
"${compose[@]}" --profile pipeline --profile demo build
"${compose[@]}" up -d --wait postgres kafka
"${compose[@]}" run --rm init
"${compose[@]}" run --rm --no-deps fixture-forecast fixture --output "$DEMO_DIR" --nodes 144
if [[ "${BUDGET:-0}" == "1" ]]; then
  "${compose[@]}" --profile pipeline --profile demo up -d api dispatch spark fixture-worker fixture-forecast
else
  "${compose[@]}" --profile pipeline --profile demo up -d api dispatch spark archive fixture-worker fixture-forecast
fi
"${compose[@]}" exec -T api traffic-platform publish --manifest "$DEMO_DIR/ready.jsonl"
# Load only the token from .env without executing it as shell code.
API_TOKEN="$(python3 -c 'from pathlib import Path; print(next(line.split("=",1)[1] for line in Path(".env").read_text().splitlines() if line.startswith("API_TOKEN=")))')"
export API_TOKEN
python3 scripts/verify_api.py --nodes 144 --timeout 240
