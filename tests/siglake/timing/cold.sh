#!/usr/bin/env bash
# For `questions.py --cold`: the store started again and the machine's page cache emptied, so that nothing is held in memory.
#   cold.sh stock|fork [all]        all: SigNoz's own server too, which on the fork has learned the names of attributes
set -euo pipefail
cd "$(dirname "$0")"
case ${1:?stock or fork} in
  stock) stack=(docker compose -f stock/compose.yaml) store=clickhouse port=8081 ;;
  fork) stack=(docker compose -f ../../../deploy/siglake/compose.yaml -f fork.yaml) store=query port=8080 ;;
esac
"${stack[@]}" stop -t 60 $store 2>/dev/null
sync; echo 3 | sudo tee /proc/sys/vm/drop_caches >/dev/null
"${stack[@]}" up --detach --no-deps --wait $store 2>/dev/null
[[ ${2:-} != all ]] || "${stack[@]}" restart -t 5 signoz 2>/dev/null
for _ in $(seq 240); do curl -fs -o /dev/null "http://127.0.0.1:$port/api/v2/healthz" && break; sleep 0.25; done
sleep 1
