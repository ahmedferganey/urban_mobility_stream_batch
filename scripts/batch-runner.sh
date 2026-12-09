#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
if [[ -f REVISION ]]; then revision=$(cat REVISION); else revision=$(git rev-parse HEAD); fi
job=$1
shift
report_root=${BATCH_REPORT_ROOT:-"$PWD/reports"}
mkdir -p "$report_root" data/archive-cache
driver="batch-driver-$$"
# Hadoop resolves the driver UID through the container's Unix account database.
passwd_file=$(mktemp)
trap 'rm -f "$passwd_file"' EXIT
printf 'root:x:0:0:root:/root:/bin/sh\nspark:x:185:185:Spark:/opt/spark:/bin/sh\n' > "$passwd_file"
if [[ $(id -u) != 0 && $(id -u) != 185 ]]; then
  printf 'batch:x:%s:%s:Batch driver:/tmp:/bin/sh\n' "$(id -u)" "$(id -g)" >> "$passwd_file"
fi
docker compose run --rm --no-deps --name "$driver" --user "$(id -u):$(id -g)" -v "$passwd_file:/etc/passwd:ro" -e HADOOP_USER_NAME=batch -e SPARK_SUBMIT_OPTS=-Duser.home=/tmp -e PYTHONPATH=/workspace/src -e "BATCH_REVISION=$revision" -v "$report_root:/evidence" -v "$PWD/data/archive-cache:/cache" spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --conf "spark.driver.host=$driver" --conf spark.executorEnv.PYTHONPATH=/workspace/src --conf spark.sql.shuffle.partitions="${BATCH_SHUFFLE_PARTITIONS:-16}" "/workspace/src/batch/$job.py" "$@"
