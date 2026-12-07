#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
args=("$@")
week=
batch=
run=
while (($#)); do
  case "$1" in
    --week-start) week=$2; shift 2;;
    --batch-run-id) batch=$2; shift 2;;
    --run-id) run=$2; shift 2;;
    --speedup|--partitions) shift 2;;
    --unpaced) shift;;
    *) echo "Unknown argument: $1" >&2; exit 2;;
  esac
done
if [[ -z "$week" ]]; then week=$(scripts/stream-client.sh -c 'from common.config import settings;print(settings()["replay"]["week_start"])'); fi
scripts/batch-runner.sh replay_export --run-id "$run" --batch-run-id "$batch" --week-start "$week"
exec scripts/stream-client.sh -m replay.producer "${args[@]}"
