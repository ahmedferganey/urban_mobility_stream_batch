#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
mkdir -p reports data/archive-cache
env_args=()
for key in ${!BIKE_STREAM_@} ${!BIKE_REPLAY_@} ${!BIKE_RECONCILIATION_@}; do
  env_args+=(-e "$key")
done
exec docker compose run "${env_args[@]}" --rm --no-deps --user "$(id -u):$(id -g)" -v "$PWD/reports:/evidence" -v "$PWD/data/archive-cache:/cache" -e "BATCH_REVISION=$(git rev-parse HEAD)" jobs python "$@"
