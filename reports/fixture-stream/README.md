# Phase 4 streaming fixture results

On December 7, 2026 the Compose fixture ran on Spark Standalone 3.5.3, HDFS 3.3.6, Kafka 3.9.0 and PyFlink 1.20.0. The manifests record base commit `5284ed0d807452f122ec47f65af951ea92edd099`. The tested Phase 4 implementation was in the working tree. Counts below describe the small synthetic fixtures.

## Replay and bounded completion

Spark selected three of four cleaned rides by New York start date for the week beginning July 7, 2025. The paced and unpaced producers each acknowledged six station-keyed events in the same order, including two ends at or after the next local midnight. Both recorded zero retries. The tie at 03:59 UTC on July 14 placed ride `c`’s start before ride `b`’s end. Kafka partition 0 contained offsets `[165,171)` for the paced pass and `[171,177)` for the unpaced pass. [Paced records](replay/fixture-cohort-02-paced/acknowledged.json) · [Unpaced records](replay/fixture-cohort-02-unpaced/acknowledged.json)

The bounded job read all six unpaced offsets and finished with nine demand rows, nine ranked rows and zero alerts or errors. A separate interrupted producer left one acknowledged record at offset 177 and rejected a retry of that run ID. [Bounded manifest](replay/fixture-cohort-02-unpaced/bounded-52f1af1f1edd4ad89254bb85bf8f81d9.json) · [Interrupted replay](replay/fixture-cohort-02-interrupted/interruption.json)

## Recovery and event time

The fault fixture used a separate two-partition topic. Partition 1 stayed idle. After the first 48 records, all seven subtasks acknowledged checkpoint 3. The TaskManager restarted with ten departures at station A and pending ride deadlines. Flink restored the same 41,321-byte checkpoint. The uninterrupted control read offsets `[0,78)` on partition 0 and `[0,0)` on partition 1, reached `FINISHED`, and reported zero restores. [Checkpoint evidence](recovery/checkpoint-recovery.json) · [Control status](recovery/control-status.json) · [Control offsets and settings](recovery/bounded-7c04f2c7c9274db78b68f112e812e291.json)

| Kafka result | Recovered live | Bounded control | Verified behavior |
| --- | ---: | ---: | --- |
| Station demand | 22 | 22 | 37 unique starts contributed to 111 counts in overlapping 15-minute windows. The 23:00 UTC window counted A–F as 11, 5, 4, 3, 2, 1. |
| Top five | 19 | 19 | Every rank matched its hand-calculated window. A through E ranked in the 23:00 window. |
| Drain alerts | 2 | 2 | Station A reached −11 at 23:09 UTC and again at 00:10 UTC when an arrival expired from the rolling window. |
| Overdue alerts | 2 | 2 | Ride A0 had no end. A3 ended after 121 minutes. The 119- and 120-minute rides completed without an alert. |
| Ingress audit | 2 | 1 | Both passes recorded the wrong station key at offset 48. The live-only probe at offset 78 arrived behind the observed watermark. |

The tests compared the logical payloads from both passes, including event times and alert identities. They excluded pass identifiers and the diagnostic watermark from equality and checked the live-only late audit separately. The fixture also delivered an end before its start and repeated that start. [Recovered Kafka export](recovery/live-ddaec0fc9ecc4174bdd43ae2f73ed56f/) · [Control Kafka export](recovery/bounded-7c04f2c7c9274db78b68f112e812e291/)

## Reproduce

From the repository root, start the Compose stack. The recovery harness reads the Phase 3 manifest at `reports/fixture-batch/batch.json`. Run the commands with fresh IDs. The recovery test deliberately restarts the Compose TaskManager, so run it when the cluster is free of other active jobs.

```bash
scripts/start.sh
run="fixture-cohort-$(date +%s)"
scripts/test-replay.sh "$run"
scripts/stream.sh --run-id "$run-unpaced" --batch-run-id "$run" --mode bounded
python3 tests/integration/test_stream_recovery.py "fixture-stream-$(date +%s)"
```
