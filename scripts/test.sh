#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
docker compose run --rm --build jobs python -m unittest discover -s tests/unit -v
if [[ "${1:-unit}" == integration ]]; then
  scripts/start.sh
  docker compose exec -T spark-master spark-submit --master spark://spark-master:7077 --conf spark.driver.host=spark-master /workspace/tests/integration/test_compatibility.py
  topic="foundation-$(date +%s)-$$"
  kafka() { docker compose exec -T kafka "/opt/kafka/bin/kafka-$1.sh" --bootstrap-server kafka:9092 "${@:2}"; }
  for name in "$topic" "$topic-out"; do kafka topics --create --topic "$name" --partitions 1 --replication-factor 1; done
  printf 'A:A\n' | kafka console-producer --topic "$topic" --property parse.key=true --property key.separator=:
  [[ "$(kafka console-consumer --topic "$topic" --from-beginning --max-messages 1 --timeout-ms 30000 --property print.key=true --property key.separator=:)" == A:A ]]
  docker compose exec -T flink-jobmanager flink run -m flink-jobmanager:8081 -py /workspace/tests/integration/flink_smoke.py "$topic"
  [[ "$(kafka console-consumer --topic "$topic-out" --from-beginning --max-messages 1 --timeout-ms 30000)" == A=1 ]]
  python3 tests/integration/test_foundation.py
fi
