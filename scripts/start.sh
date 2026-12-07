#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
if [[ "${MOBILITY_USE_BUILT_IMAGES:-0}" != 1 ]]; then docker compose build namenode spark-master flink-jobmanager kafka jobs; fi
docker compose up -d --no-build
for ((i=0; i<90; i++)); do
  if docker compose exec -T namenode hdfs dfsadmin -fs hdfs://namenode:9000 -report | grep 'Live datanodes (1)' >/dev/null &&
     docker compose exec -T spark-master python3 -c 'import json,urllib.request; assert json.load(urllib.request.urlopen("http://spark-master:8080/json/", timeout=20))["aliveworkers"] >= 1' &&
     docker compose exec -T flink-jobmanager python3 -c 'import json,urllib.request; assert json.load(urllib.request.urlopen("http://flink-jobmanager:8081/overview", timeout=20))["slots-available"] >= 1' &&
     docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --list; then exit 0; fi
  sleep 2
done
docker compose ps
exit 1
