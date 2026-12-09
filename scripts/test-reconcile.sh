#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
prefix=${1:-c1-$(date -u +%Y%m%dT%H%M%S)-$$}
batch="$prefix-batch"
export BATCH_SHUFFLE_PARTITIONS=${BATCH_SHUFFLE_PARTITIONS:-2}
export PYTHONPATH="$PWD/src${PYTHONPATH:+:$PYTHONPATH}"
python3 tests/integration/test_reconcile.py
scripts/batch-runner.sh ../../tests/integration/stream_cohort "$batch" /workspace/tests/fixtures/reconcile/cohort.csv
scripts/replay.sh --run-id "$prefix-complete" --batch-run-id "$batch" --week-start 2025-07-07 --unpaced
for scenario in complete late; do
  run="$prefix-$scenario"
  if [[ $scenario == late ]]; then
    python3 tests/integration/reconcile_bounded_fault.py "$prefix-complete" "$run" "$batch"
  else
    scripts/stream.sh --mode bounded --run-id "$run" --batch-run-id "$batch"
  fi
  scripts/reconcile.sh --run-id "$run" --local-date 2025-07-08
  python3 tests/integration/test_reconcile.py "reports/$run"/bounded-*/reconcile-2025-07-08 "$scenario"
done
