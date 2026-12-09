# Overdue deadline rehearsal

On December 9, 2026, Spark Standalone materialized the fixture cohort in HDFS. The producer published three starts and three ends once to `bike_events`, partition 0, offsets 262 through 267. Two sequential bounded PyFlink jobs finished over that interval. The baseline used the configured default. The second submission changed only `--overdue-minutes 2`. [Input records](runs/demo-t050-20261209T175646Z-unpaced/acknowledged.json) · [Predictions](predictions.json) · [Verified results and effective settings](actual.json)

| Deadline | Predicted overdue rides | Measured overdue rides | Unique departures | Station-window contributions |
| --- | --- | --- | ---: | ---: |
| 120 minutes | None | None | 3 | 9 |
| 2 minutes | a | a | 3 | 9 |

Ride `a` started at 03:58 UTC and ended at 04:03 UTC on July 14, 2025. Flink recorded its two-minute deadline at **04:00 UTC**. Rides `b` and `c` each lasted one minute. Both runs recorded zero drain alerts and zero ingress errors. [Default pass](runs/demo-t050-20261209T175646Z-unpaced/bounded-ea3937f631204c6cb6703ce2cb349712.json) · [Two-minute pass](runs/demo-t050-20261209T175646Z-unpaced/bounded-7801d114fbb644209ceb935fb44c5bd5.json) · [Alert record](runs/demo-t050-20261209T175646Z-unpaced/bounded-7801d114fbb644209ceb935fb44c5bd5/bike_alerts.jsonl)

Stations A, C and E each had one departure in each window starting at 03:45, 03:50 and 03:55 UTC. The verifier checked all nine counts and window boundaries against the Kafka records for each pass. This is a fixture measurement.

To recheck the saved evidence from the repository root, run:

```bash
python3 tests/integration/test_demo.py reports/fixture-demo/runs/demo-t050-20261209T175646Z-unpaced
```

For a new live rehearsal, follow the [demo commands](../../docs/demo.md).
