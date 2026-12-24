#!/usr/bin/env bash
# Sends the telemetry that the timings are over through one stack's own collector, and says how fast it could be counted.
#   load.sh stock|fork [kinds: "logs traces metrics"]      SHARE=100 for a hundredth of it
# Of each kind a line of loadgen's (rows, seconds until the collector had taken all), and one of when the last row could be
# counted, which is what the rate is taken from. Then what each container used: CPU seconds.
set -euo pipefail
cd "$(dirname "$0")/../../.."
what=${1:?stock or fork}; share=${SHARE:-1}
case $what in stock) to=http://127.0.0.1:5318 project=signoz-stock ;; fork) to=http://127.0.0.1:4318 project=signoz-on-siglake ;; *) exit 2 ;; esac
made=$(mktemp -d); trap 'rm -rf "${made:?}"' EXIT
go build -o "$made/loadgen" ./tests/siglake/loadgen
count() { # <kind>
  if [[ $what == stock ]]; then
    local table=signoz_logs.logs_v2; [[ $1 == traces ]] && table=signoz_traces.signoz_index_v3; [[ $1 == metrics ]] && table=signoz_metrics.samples_v4
    curl -s -u signoz:password http://127.0.0.1:9123/ --data-binary "select count() from $table"
  else
    curl -s http://127.0.0.1:7280/api/v1/sql -H 'content-type: application/json' -d "{\"query\":\"select count(*) as n from signoz.$1\"}" | sed -E 's/.*"n": *([0-9]+).*/\1/; t; s/.*/0/'
  fi
}
for kind in ${2:-logs traces metrics}; do
  case $kind in
    logs) rows=$((100000000 / share)); more=(-rows $rows -span 24h -start 2026-12-21T12:00:00Z) ;;
    traces) rows=$((48000000 / share)); more=(-rows $rows -span 24h -start 2026-12-21T12:00:00Z) ;;
    metrics) series=$((1000000 / share)); rows=$((series * 120)); more=(-series $series -span 2h -start 2026-12-22T10:00:00Z) ;;
  esac
  began=$(date +%s%N); there=$(count $kind)
  "$made/loadgen" -to $to -workers 12 -kind $kind "${more[@]}"
  until (( $(count $kind) >= there + rows )); do sleep 0.5; done
  took=$(( ($(date +%s%N) - began) / 1000000 ))
  echo "$kind: $rows rows, the last one counted after $((took / 1000)) s, $((rows * 1000 / took)) rows/s"
done
for c in $(docker ps --filter "label=com.docker.compose.project=$project" --format '{{.Names}}'); do
  echo "$c: CPU $(docker exec "$c" cat /sys/fs/cgroup/cpu.stat 2>/dev/null | awk '/^usage_usec/ {printf "%.0f", $2 / 1e6}') s"
done
