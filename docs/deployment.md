# Deploy and operate the local cluster

Run commands from the checkout root with Bash, Git, Python 3, a running Docker daemon and Docker Compose v2. The first build needs network access for pinned images and dependencies. Fixture inputs ship with the repository. Build before the presentation. The default settings work without creating an environment file.

```bash
docker compose version
docker compose config --quiet
scripts/start.sh
docker compose ps
scripts/test.sh
```

The startup script builds the images and waits for an HDFS DataNode, a registered Spark worker, a free Flink slot and a responsive Kafka broker. On the same machine with the project images already built, use `MOBILITY_USE_BUILT_IMAGES=1 scripts/start.sh`. Spark Standalone supplies a master and worker inside this single-host Compose network. Batch submission targets `spark://spark-master:7077`, so you can show real worker registration and application IDs without deploying a separate cluster manager. [Compose services](../compose.yaml) · [Startup checks](../scripts/start.sh) · [Batch submission](../scripts/batch-runner.sh)

| Component | Where to inspect it | What persists |
| --- | --- | --- |
| HDFS | [NameNode UI](http://localhost:9870), or the command below | Named volumes `name` and `blocks`. Per-run paths start at `/bike/runs/`. |
| Spark Standalone | [Master UI](http://localhost:8080) and [worker UI](http://localhost:8082) | Batch output in HDFS, application ID and CSV readbacks in `reports/<batch-id>/`. |
| Kafka | Internal bootstrap address `kafka:9092`. Use the service CLI below. | Named volume `broker` contains input and output topics. |
| Flink | [JobManager UI](http://localhost:8081), then select a job and its Checkpoints tab | JobManager and TaskManager share the `checkpoints` volume at `/opt/flink/checkpoints`. |
| Python jobs | Short-lived Compose jobs run the producer and readback | Host `reports/` maps to `/evidence`. Host `data/archive-cache/` maps to `/cache`. |

```bash
docker compose exec -T namenode hdfs dfs -ls hdfs://namenode:9000/bike/runs
docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --list
docker compose logs --tail 60 flink-taskmanager
```

## Resource settings and recovery

Each long-running service defaults to a two-CPU container limit. The Spark master has a 1 GiB memory limit, the Spark worker and Flink TaskManager each have 3 GiB, and each Hadoop service, Kafka and the Flink JobManager have 2 GiB. The Spark worker advertises two cores and 2 GiB to Spark. The TaskManager advertises two slots. Allow additional headroom for the temporary Spark driver, the jobs client and the Docker host. Set service overrides in the shell or the root Compose `.env` and inspect the effective values with `docker compose config`. [Variable names and defaults](configuration.md)

The one-shot `flink-checkpoints` service sets ownership of the shared checkpoint directory before the JobManager starts. An exited status with code zero is expected for this service. For a stopped TaskManager, use the following commands and wait for a registered worker and a free slot before submitting a new job.

```bash
docker compose ps -a flink-taskmanager flink-checkpoints
docker compose start flink-taskmanager
curl -fsS http://localhost:8081/overview
```

**Restart and recovery.** Use `docker compose stop` between sessions and run the startup script again to resume the services with their volumes. For the checkpoint demonstration, use the recovery harness in the [demo guide](demo.md) on an otherwise idle cluster. It restarts the TaskManager while a job has pending timers, checks the restored checkpoint and compares against a bounded control. A full cluster shutdown has different job lifecycle behavior. Save the completed reports before shutting down. Keep the named volumes when retaining prior offsets and HDFS paths.

**If a run stalls.** Check the Spark worker registration or the Flink slot count in the corresponding UI. For an empty live pass, verify that its run ID matches the producer and that it started before the events were sent. If a bounded pass reports unavailable offsets, replay with a fresh ID against the current broker. After a partial producer failure use a fresh replay ID because the broker may already contain acknowledged records.
