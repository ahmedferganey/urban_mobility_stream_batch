#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
base=${1:-fixture-replay-$(date +%s)}
scripts/batch-runner.sh ../../tests/integration/stream_cohort "$base"
for mode in paced unpaced; do
  flags=(--speedup 864000)
  if [[ $mode == unpaced ]]; then flags=(--unpaced); fi
  scripts/replay.sh --run-id "$base-$mode" --batch-run-id "$base" "${flags[@]}"
  scripts/stream-client.sh /workspace/tests/integration/stream_probe.py paired "$base-$mode"
done
python3 tests/integration/test_replay.py "$base"
scripts/stream-client.sh /workspace/tests/integration/stream_interruption.py "$base-interrupted" "$base"
