#!/usr/bin/env bash
# Kafka ApiVersions v0: bounded protocol probe without starting a second JVM.
set -euo pipefail
exec 3<>/dev/tcp/127.0.0.1/9092
# length=12, api_key=18, version=0, correlation=1, client_id="hc"; empty body.
printf '\x00\x00\x00\x0c\x00\x12\x00\x00\x00\x00\x00\x01\x00\x02hc' >&3
reply="$(dd bs=1 count=10 <&3 2>/dev/null | od -An -v -tu1)"
read -r -a bytes <<< "$reply"
[[ ${#bytes[@]} -eq 10 ]]
# Response header v0 correlation ID, then ApiVersions v0 error_code=0.
[[ ${bytes[4]} -eq 0 && ${bytes[5]} -eq 0 && ${bytes[6]} -eq 0 && ${bytes[7]} -eq 1 ]]
[[ ${bytes[8]} -eq 0 && ${bytes[9]} -eq 0 ]]
