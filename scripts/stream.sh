#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
plan=$(scripts/stream-client.sh -m stream.control prepare "$@")
mode=$(python3 -c 'import sys,json,base64;print(json.loads(base64.b64decode(sys.argv[1]))["mode"])' "$plan")
flags=()
if [[ "$mode" == live ]]; then flags+=(-d); fi
log=$(mktemp)
trap 'rm -f "$log"' EXIT
docker compose exec -T flink-jobmanager flink run "${flags[@]}" -m flink-jobmanager:8081 -pyfs /workspace/src -py /workspace/src/stream/job.py "$plan" 2>&1 | tee "$log" >&2
job=$(sed -n 's/.*Job has been submitted with JobID \([a-f0-9]*\).*/\1/p' "$log" | tail -1)
[[ "$job" =~ ^[a-f0-9]{32}$ ]]
scripts/stream-client.sh -m stream.control finish "$plan" "$job"
