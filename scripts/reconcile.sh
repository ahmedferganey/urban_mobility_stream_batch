#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
# Resolve the project default in the jobs image, which supplies the YAML loader.
for arg in "$@"; do
  case "$arg" in
    --local-date|--local-date=*) exec scripts/batch-runner.sh ../reconcile/job "$@" ;;
  esac
done
day=$(scripts/stream-client.sh -c 'from common.config import settings; print(settings()["reconciliation"]["local_date"])')
exec scripts/batch-runner.sh ../reconcile/job --local-date "$day" "$@"
