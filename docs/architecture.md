# How a trip moves through the system

```mermaid
flowchart LR
  CSV["Trip CSVs"] --> I["Ingest and inventory"]
  I --> H["HDFS raw trips"]
  H --> S["Spark Standalone"]
  S --> C["Clean Parquet by local trip date"]
  S --> A["A1–A6 tables and CSV readbacks"]
  C --> E["Spark selects week and sorts events"]
  E --> P["Paced or unpaced Python producer"]
  P --> K["Kafka bike_events"]
  K --> F["PyFlink event-time operators"]
  F --> O["Kafka demand, rankings, alerts, errors"]
  O --> R["Bounded readback and run manifest"]
  C --> J["Spark daily station comparison"]
  R --> J
  J --> FP["Results fingerprint and curated exports"]
  A --> FP
  F --> V["Persistent checkpoint volume"]
```

A batch run ID identifies an HDFS dataset and its reports. A replay run ID refers back to that batch. Each Flink submission gets its own pass ID. These three identifiers let the team run different alert thresholds over the same Kafka offsets and trace a reported row back to its input. [Stage manifests](../src/common/runs.py) · [Pass preparation and export](../src/stream/control.py)

| Requirement | Implementation and result |
| --- | --- |
| A1 cleaning | [ingest.py](../src/batch/ingest.py) inventories input. [clean.py](../src/batch/clean.py) handles local timestamps, station and coordinate checks, durations and speed. A row can violate multiple rules. One exclusive reason accounts for each rejection. |
| A2 station balance | [station_flow.py](../src/batch/station_flow.py) counts starts on the departure date and ends on the arrival date. Net equals arrivals minus departures. Zero-filled station days enter the mean. |
| A3 demand | [batch/demand.py](../src/batch/demand.py) produces hour and day-type profiles and peak hours. |
| A4 routes | [routes.py](../src/batch/routes.py) ranks routes and destinations. |
| A5 bike and rider comparison | [bike_types.py](../src/batch/bike_types.py) groups trip metrics by rideable type and membership. |
| A6 storage | [job.py](../src/batch/job.py) writes Parquet to HDFS and reads published data back into ordered CSV extracts of up to 1,000 rows per table. See the complete table locations in the batch manifest. |
| B1 replay | [replay_export.py](../src/batch/replay_export.py) selects by local start date, keeps spillover ends and orders by UTC time, start before end, then ride ID. [producer.py](../src/replay/producer.py) sends with a station key and waits for Kafka acknowledgments. |
| B2 demand | [source.py](../src/stream/source.py) reads Kafka metadata, applies watermarks, audits invalid or late input and suppresses duplicates. [stream/demand.py](../src/stream/demand.py) counts starts by station and ranks finalized windows by count descending, station ID ascending. |
| B3 drain | [drain.py](../src/stream/drain.py) groups simultaneous station deltas, expires them after the rolling interval, alerts below the threshold and rearms after recovery. An expired arrival can itself trigger an alert. |
| B4 overdue rides | [overdue.py](../src/stream/overdue.py) pairs events by ride ID and sets an event-time deadline. An end exactly at the deadline is timely. |
| B5 outputs and recovery | [job.py](../src/stream/job.py) wires checkpointed operators. [sinks.py](../src/stream/sinks.py) publishes keyed results with at-least-once delivery. [readback.py](../src/replay/readback.py) collapses identical logical duplicates and rejects conflicting ones. |

## Two ways to observe the same input

A live pass starts at the current Kafka end offsets and stays active for new events. Start it before replay. A bounded pass reads the producer manifest's start-inclusive, stop-exclusive offsets, finishes the remaining windows and timers, then exports each output topic. Use bounded readback for totals. A wall-clock pause alone cannot establish that an event-time window is complete.

For a 15-minute window sliding every five minutes, a start belongs to three windows. This is why 37 starts yielded 111 contributions in the fixture. Top-five output also omits lower-ranked stations. The daily comparison selects disjoint windows from the **all-station** output, joins Spark and Flink counts by station, and keeps stations present on either side. [Fixture results](../reports/fixture-stream/README.md) · [Reconciliation contract](../specs/001-urban-mobility-pipeline/contracts/stream-and-results.md)


## Follow a result back to the input

The producer records the acknowledged interval for each Kafka partition. Both sides of the deadline demo read the same interval in `bike_events`. Each pass writes keyed records to `station_demand`, `station_demand_top5`, `bike_alerts` and `bike_errors`. Readback selects the run and pass IDs, verifies keys and records the output offsets. A change to the overdue timer can therefore be checked independently of the demand windows. [Bounded operator](../scripts/stream.sh) · [Kafka readback](../src/stream/control.py)

Use `scripts/reconcile.sh --run-id "$replay" --pass-id "$pass" --local-date "$day"` for a day with departures, then `scripts/export-evidence.sh --run-id "$replay" --pass-id "$pass" --local-date "$day"` for its fingerprint. Select the pass explicitly when the replay has multiple bounded results. The six-station comparison has its own Spark batch and replay. [Reconciliation results](../reports/fixture-reconcile/README.md) · [Reporting results](../reports/fixture-reporting/README.md)
