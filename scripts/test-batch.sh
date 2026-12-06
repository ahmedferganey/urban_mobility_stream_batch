#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
run_id=${1:-fixture-batch-$(date -u +%Y%m%dT%H%M%S)-$$}
export BATCH_SHUFFLE_PARTITIONS=${BATCH_SHUFFLE_PARTITIONS:-2}
scripts/ingest.sh --dataset fixture --run-id "$run_id"
scripts/batch.sh --run-id "$run_id"
python3 tests/integration/test_batch.py "${BATCH_REPORT_ROOT:-reports}/$run_id"
echo "A1–A6 fixture accepted: $run_id"
