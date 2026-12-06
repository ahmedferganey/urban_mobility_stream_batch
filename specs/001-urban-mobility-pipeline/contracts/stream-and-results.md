# Replay, stream results, and reporting contract

## Producer → Kafka (B1)

Publish UTF-8 JSON values on `bike_events` with a UTF-8 station ID key. This illustrative fixture record specifies the version-one fields.

```json
{
  "schema_version": 1,
  "run_id": "fixture-week-01",
  "event_id": "ride-42:TRIP_END",
  "ride_id": "ride-42",
  "event_type": "TRIP_END",
  "station_id": "B",
  "event_time": "2025-07-08T14:05:00.000Z",
  "rideable_type": "electric_bike",
  "member_casual": "member"
}
```

Require each field. Preserve category strings and station IDs including leading zeroes. Serialize UTC instants with explicit precision. Select the start or end station and instant according to event type. A logical input is identified by (run_id, ride_id, event_type). Unknown versions, missing identifiers, incompatible types, unparseable times, or a key/payload station mismatch go to the audit output. Preserve Kafka record metadata (key, partition and offset) in the internal source record for these checks. In the compatibility fixture, exercise a metadata-aware deserializer and round-trip a mismatched key. The value-only deserializer suffices for an initial connectivity smoke test. Withhold successful replay status if the source cohort has ambiguous ride IDs.

The producer reads all sorted partitions with bounded memory, emits in global event-time order, and breaks equal instants by start before end then ride ID. Derive pacing from elapsed time relative to the first event. Record one successful business acknowledgment per logical event. Kafka consumption is ordered within each partition. Partition count defaults to one for the demo. Test cross-partition disorder when enabled.

The run manifest records batch_run_id, run_id, population class, local week bounds, timezone, selected trips, speed, minimum and maximum event instants, spillover count, acknowledged count, retries, and per-partition inclusive start/exclusive stop offsets. Flush and verify exactly two acknowledged events per selected ride before publishing success. Mark a partially sent run incomplete. A new attempt uses an isolated run ID or resumes from a verifiable record of acknowledgments.

## Kafka → PyFlink (B2–B5)

Use the payload instant for event time; preserve original precision for business comparisons, including overdue equality. If the runtime timer clock is coarser than the payload, close a timer only after all admissible input at the business deadline has been considered. Configure a 30-second out-of-order allowance and partition idleness. At operator ingress audit events at or behind the finalized watermark and exclude them from analytical counts. An eventual end can release retained overdue state. Emit reason, stage, run/pass, event identity if available, source partition/offset and observed watermark for diagnosis. Keep diagnostic records with the run.

Start the live demo pass before producing events. Run final validation against the manifest's exact half-open ranges using a fresh bounded source, consumer group, state, and pass_id. Filter to the selected run ID and account for foreign records in shared offset ranges. A completed bounded pass must show source exhaustion, final windows and timers drained, and successful sink completion. Assign stable operator IDs and persist checkpoints. Verify recovery while timers and station state are active.

| Topic | Identity within run and pass | JSON payload in addition to schema_version, run_id, pass_id |
| --- | --- | --- |
| `station_demand` | Station ID, window start/end | station_id, window_start, window_end (UTC), departures (integer). Publish all stations with positive counts in each interval. |
| `station_demand_top5` | Window start/end, station ID | Same fields plus rank (1–5). Sort by departures descending, station ID ascending. Emit up to five distinct stations after all contributing counts are final. |
| `bike_alerts` / DRAIN_ALERT | Type, station ID, triggering instant | alert_id, alert_type, station_id, event_time, interval_start, interval_end, net_flow, threshold. The interval excludes its left endpoint. |
| `bike_alerts` / OVERDUE_TRIP | Type, ride ID, start instant | alert_id, alert_type, ride_id, started_at, deadline, start_station_id. The logical alert time is the deadline. |

Use a deterministic encoding of each output identity as its Kafka key. Export the chosen pass's bounded output ranges to run-specific JSONL/CSV. Identical redeliveries count once. Conflicting payloads with the same logical identity fail verification. Tag live and bounded outputs separately and select exactly one complete pass for submission. Preserve evidence of sink completion even when an alert type has zero records.

## Spark ↔ PyFlink comparison (C1)

1. Resolve local midnight and the next local midnight for the configured day, independently converting both to UTC. Count starts from the same clean batch and replay cohort.
2. Require a completed all-station export with compatible run IDs, bounds, and window configuration. With window length L and slide S, select windows starting at midnight + kL and ending within the day. Require L to be an integer multiple of S, the window grid to contain local midnight, and the real day length to be divisible by L. Reject incompatible settings before execution. At defaults, July 8 has 96 disjoint 15-minute intervals.
3. Verify completeness from source offsets and bounded job/sink completion. A quiet interval can legitimately have no result rows. Reject a top-five-only export, partial replay, unknown gaps, or an empty comparison population.
4. Aggregate by station, full outer join and zero-fill missing station totals. Write CSV with `station_id,batch_departures,stream_departures,difference,exact_match`. Difference equals stream minus batch. Carry day, input IDs and units in the export manifest.
5. Write both departure totals, matched and compared station counts, exact percentage, and the busiest ten sorted by batch departures descending then station ID ascending. For a mismatch, link counted causes to individual differing stations. The hand-checked six-station fixture must match 6/6 when complete and 5/6 when its sixth station loses its sole start.

## Full-run evidence interface (FP-01, DEL-03)

Generate JSON and the opening Markdown table of the report from the same eleven entries. Each entry carries status, typed value or values, units, source artifact and run/pass identity. Use `NOT_RUN` for pending measurements and `NOT_APPLICABLE` with reason for a verified absent category. A measured zero requires completed coverage. For artifact identities and aggregation grains see the [data model](../data-model.md).

| Fingerprint field | Value source |
| --- | --- |
| Raw bytes | Sum verified logical bytes of all loaded CSV parts |
| Raw rows | Sum parsed records excluding part headers |
| Kept rows | A1 retained count |
| Distinct start stations | Exact distinct start IDs in clean batch |
| First drain station | A2 drain rank 1 station ID |
| Busiest route | A4 rank 1 start ID, end ID and trip count |
| Electric/member p90 | A5 matching row, duration in minutes |
| Replay week and sends | Local week bounds and acknowledged business-event count |
| Drain alerts | Count distinct DRAIN_ALERT identities in completed pass |
| Overdue alerts | Count distinct OVERDUE_TRIP identities in the same pass |
| Comparison day and match percentage | Local day and 100 × matched / compared from C1 |

Store the execution revision, effective configuration, source checksums, image versions, job IDs, offsets, output paths and UTC timestamps alongside the actual report in the run evidence directory. Export small tabular data, stream records and discrepancies there. A packaging check must reject mixed run populations, unresolved measurements, missing artifact links, and insufficient evidence for a reported zero.
