# Present the project and make a live change

Use a prepared Compose cluster. Keep the [batch results](../reports/fixture-batch/README.md) and [stream results](../reports/fixture-stream/README.md) open so the examiner can inspect a completed run while a new job starts. Run the commands below from the repository root in the same Bash session. For the measured demo, leave the stream settings at their checked-in defaults and apply the two-minute override only on the second submission.

## Demonstrate the baseline

1. Open the Spark master and Flink JobManager UIs from the [deployment guide](deployment.md). Identify the worker and TaskManager. Explain that HDFS stores tables, Kafka stores ordered records per partition, and Flink checkpoints its keyed state and timers.
2. Open the measured batch fixture quality table and explain how a trip failing two rules still counts as one rejected row.
3. Run the replay cohort. Show that the last end belongs to a ride selected by its start date even though the end crosses midnight. Use the bounded pass to close windows whose end lies beyond the last trip.

```bash
tag=$(date -u +%Y%m%dT%H%M%SZ)
# Optional historical walkthrough (already measured in reports/fixture-batch).
# scripts/test-batch.sh "demo-batch-$tag"
cat reports/fixture-batch/quality.csv
batch="demo-cohort-$tag"
scripts/batch-runner.sh ../../tests/integration/stream_cohort "$batch"
replay="$batch-unpaced"
scripts/replay.sh --run-id "$replay" --batch-run-id "$batch" --unpaced
scripts/stream-client.sh /workspace/tests/integration/stream_probe.py paired "$replay"
scripts/stream.sh --mode bounded --batch-run-id "$batch" --run-id "$replay"
```

The cohort loader creates a small cleaned table in HDFS. The producer selects trips by New York start date. The Kafka probe checks their station keys and saves the actual six input records to `reports/<replay-id>/acknowledged.json`. Use the cohort batch ID in both stream submissions. [Input trips](../tests/fixtures/stream/cohort.csv) · [Replay harness](../scripts/test-replay.sh)

## Change the deadline while keeping the input fixed

**Prediction.** The included rides last five, one and one minutes. At the default 120-minute threshold there are zero overdue alerts. At two minutes, only ride `a` should alert, with a deadline of 04:00 UTC on July 14. The all-station departure counts should stay equal across passes because the change affects only ride pairing. The three unique starts belong to overlapping 15-minute windows with a five-minute slide, giving nine departure contributions. Compare each station and window as well as the total.

```bash
scripts/stream.sh --mode bounded --batch-run-id "$batch" --run-id "$replay" --overdue-minutes 2
python3 tests/integration/test_demo.py "reports/$replay"
```

**Measured rehearsal.** Both bounded jobs finished on partition 0 offsets 262 through 267. The baseline produced zero alerts. At two minutes Flink emitted exactly one overdue alert for ride `a`. All nine station-window counts matched across the two jobs. [Run evidence](../reports/fixture-demo/README.md)

Point out the identical input offsets and different pass IDs. For a persistent default, change `stream.overdue_minutes` in [project.yaml](../config/project.yaml) and submit a new pass without the override. A running job keeps the settings captured when it was submitted.

## If the examiner asks for a Python change

For example, change the **secondary** top-five sort from station ID ascending to descending for a hypothetical new tie rule. Find the sort in `Rank.process_element` in [stream/demand.py](../src/stream/demand.py). Keep departure count as the primary descending key. One readable implementation uses two stable sorts:

```python
rows.sort(key=lambda row: row["station_id"], reverse=True)
rows.sort(key=lambda row: row["departures"], reverse=True)
self.top.update(rows[:5])
```

The three cohort starts fall in the same five-minute block at stations A, C and E. Each contributes one departure to each of three windows. Predict ranks E, C, A under the changed tie rule, then resubmit the bounded baseline command and inspect `station_demand_top5.jsonl` in the new pass directory. The all-station table should still total nine contributions. The checkout is mounted into the containers and each submission ships the Python sources. Submit a new job after editing. Rebuild when changing image dependencies. Restore the assignment's ascending tie rule after the exercise and review `git diff -- src/stream/demand.py` to preserve any unrelated edits.

To display the most recently completed pass after resubmission, run:

```bash
python3 - "$replay" <<'PYTHON'
import json, sys
from pathlib import Path
folder = Path("reports") / sys.argv[1]
path = max(folder.glob("bounded-*.json"), key=lambda p: p.stat().st_mtime_ns)
manifest = json.loads(path.read_text())
output = folder / manifest["exports"] / "station_demand_top5.jsonl"
rows = [json.loads(line) for line in output.read_text().splitlines()]
print(manifest["pass_id"])
for row in sorted(rows, key=lambda r: (r["window_start"], r["rank"])):
    print(row["window_start"], row["rank"], row["station_id"], row["departures"])
PYTHON
```

The saved baseline export contains A, C, E in that order in all three windows. [Baseline Kafka rankings](../reports/fixture-stream/replay/fixture-cohort-02-unpaced/bounded-52f1af1f1edd4ad89254bb85bf8f81d9/station_demand_top5.jsonl)

## Show recovery

On an otherwise idle stack, run `python3 tests/integration/test_stream_recovery.py "demo-recovery-$tag"`. The harness uses the supplied `reports/fixture-batch/batch.json`, restarts the TaskManager and compares a recovered live pass with an uninterrupted bounded pass. Open the resulting `checkpoint-recovery.json` and `control-status.json`. Identify the checkpoint ID, matching restore path, and the control's zero restores. The live-only late event is outside the bounded interval. [Recorded comparison](../reports/fixture-stream/recovery/checkpoint-recovery.json)
