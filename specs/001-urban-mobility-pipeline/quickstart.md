# Quickstart for the planned pipeline

This is the acceptance walkthrough for the implementation. The inspected checkout contains planning artifacts. The wrappers and services below are planned interfaces, and their execution status is `NOT_RUN`. Run the commands from the repository root once those interfaces exist. [Operator contract](contracts/operator.md)

## Bring up the workstation stack

Use a Docker Engine installation with the Compose plugin, Bash and Git. Provide network access for the initial image build and assignment downloads. Budget approximately 16 GB RAM and 50–80 GB free disk for planning; measure actual usage on the selected host. A lower-concurrency deployment can release Spark worker resources after creating replay input and restore them for reconciliation.

```bash
docker compose version
docker compose config --quiet
scripts/start.sh
docker compose ps
```

Inspect service registration and readiness. The proposed host UI ports are 9870 for HDFS, 8080 for Spark master, 8082 for Spark worker, and 8081 for Flink. Capture actual mappings from Compose and running-cluster screenshots for the deployment guide. The Phase 0 smoke test must write an HDFS fixture, read it with Spark Standalone, and consume its Kafka replay with a PyFlink worker whose state, timer, and durable sink readback can be observed.

## Verify a fixture end to end

Use a clean fixture with six stations departing on July 8 and expected daily counts of 6, 5, 4, 3, 2, and 1. Include one 90-minute ride and make the remaining durations at most 60 minutes. Version the input and expected rows in `tests/fixtures/`. Use separate fault-injection fixtures for incomplete rides and event-time disorder.

```bash
batch_id=fixture-batch-01
replay_id=fixture-replay-01
scripts/ingest.sh --dataset fixture --run-id "$batch_id"
scripts/batch.sh --run-id "$batch_id"
scripts/stream.sh --mode live --run-id "$replay_id" --batch-run-id "$batch_id"
scripts/replay.sh --unpaced --run-id "$replay_id" --batch-run-id "$batch_id"
# After replay completes, cancel the detached live job via the Flink UI to free its slots.
scripts/stream.sh --mode bounded --run-id "$replay_id" --batch-run-id "$batch_id"
scripts/reconcile.sh --run-id "$replay_id" --local-date 2025-07-08
scripts/export-evidence.sh --run-id "$replay_id"
```

Inspect the referenced quality and batch tables, all-station windows, top five, alerts, and `reports/fixture-replay-01/`. Expected from this fixture are 42 acknowledged business events for 21 rides, 21 departures on each side, six exact station matches, and zero overdue alerts. Assert exact window boundaries and the station outside the top five using the fixture's expected rows. Use the bounded pass for final comparison. Keep the live job ID and its observed output in the manifest.

## Demonstrate a changed parameter

Reuse the completed fixture batch and allocate a new replay identity. The bounded pass may run independently of a live job. It uses the new replay's recorded offsets and its own clean state.

```bash
demo_id=fixture-demo-60min
scripts/replay.sh --unpaced --run-id "$demo_id" --batch-run-id "$batch_id"
scripts/stream.sh --mode bounded --run-id "$demo_id" --batch-run-id "$batch_id" --overdue-minutes 60
scripts/reconcile.sh --run-id "$demo_id" --local-date 2025-07-08
scripts/export-evidence.sh --run-id "$demo_id"
```

Compare the unique overdue alerts for the two runs. The 90-minute ride yields one under the 60-minute setting. Verify its ride ID, event-time deadline, and run settings in the exported evidence.

## Verify recovery

Use a paced, isolated fixture replay long enough to complete a checkpoint with an open ride. Record the job ID, checkpoint path and offsets. Restart its TaskManager with `docker compose restart flink-taskmanager`. Confirm recovery from that checkpoint, completion of the active timer, and the same set of logical alert IDs and window counts as an uninterrupted control. An interrupted producer with uncertain acknowledgments requires a new replay ID. A normal stack restart with `docker compose stop` followed by `scripts/start.sh` must preserve the raw manifest, HDFS bytes and checkpoints. Retain diagnostic logs for failed assertions.

## Run the assignment and verify the ZIP

Use fresh run IDs and the default analytical settings. For example:

```bash
batch_id=assignment-batch-01
replay_id=assignment-replay-01
scripts/ingest.sh --dataset assignment --run-id "$batch_id"
scripts/batch.sh --run-id "$batch_id"
scripts/stream.sh --mode live --run-id "$replay_id" --batch-run-id "$batch_id"
scripts/replay.sh --run-id "$replay_id" --batch-run-id "$batch_id" --week-start 2025-07-07 --speedup 60
# After replay completes, cancel the detached live job via the Flink UI to free its slots.
scripts/stream.sh --mode bounded --run-id "$replay_id" --batch-run-id "$batch_id"
scripts/reconcile.sh --run-id "$replay_id" --local-date 2025-07-08
scripts/export-evidence.sh --run-id "$replay_id"
```

Review the pre-load byte gate before starting batch. A conflict report for an oversized complete dataset requires an instructor ruling. Review final acknowledgments, bounded completion, window and alert exports, and every reconciliation difference. Reproduce all eleven fingerprint entries from the referenced batch and replay manifests.

Add the deployment guide and real cluster screenshots, commented programs, measured report, unified presentation, and a factual contribution paragraph per member. Once those artifacts exist, run:

```bash
scripts/package-submission.sh --run-id "$replay_id"
```

Open the resulting ZIP and follow its deployment instructions from a fresh checkout. Check that the report starts with the measured fingerprint and includes CSVs, stream logs, and the busiest-ten comparison. Compare the package inventory against the delivery requirements. [Assignment source](../../requirements/assignment-source.md)
