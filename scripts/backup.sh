#!/bin/bash
set -euo pipefail
umask 077
cd "$(dirname "$0")/.."
mkdir -p data/backups
stamp="$(date -u +%Y%m%dT%H%M%SZ)"
compose=(docker compose --env-file .env -f infra/compose.yaml)
"${compose[@]}" exec -T postgres pg_dump -U traffic -d traffic_platform -Fc > "data/backups/postgres-$stamp.dump.partial"
mv "data/backups/postgres-$stamp.dump.partial" "data/backups/postgres-$stamp.dump"
"${compose[@]}" exec -T api tar -C /data -czf - checkpoints lake > "data/backups/platform-$stamp.tar.gz.partial"
mv "data/backups/platform-$stamp.tar.gz.partial" "data/backups/platform-$stamp.tar.gz"
printf 'Backup saved in data/backups for %s\n' "$stamp"
