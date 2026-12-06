# Urban mobility data model

This design defines the populations and identities used across the pipeline. The transport and evidence formats are in the [stream and results contract](contracts/stream-and-results.md). Requirement IDs refer to the [feature specification](spec.md).

## Source, load, and cleaning

| Entity and grain | Fields and relationships | Validation |
| --- | --- | --- |
| Archive, one NYC month | Month, URL, download bytes, SHA-256, ZIP member inventory | Exactly January–July 2025. Inspect every CSV member, excluding archive metadata. Fail on missing, corrupt, or unaccounted parts. |
| Load manifest, one row per CSV member | Batch run ID, archive SHA-256, relative member path, header, logical CSV bytes, content checksum, parsed data rows, HDFS path, verified size, UTC load time | Preserve original bytes. Sum verified CSV bytes once per member. Count records after each part's header. Record compressed and replicated sizes separately. |
| Raw trip, one parsed input record | Source part, ride ID, bike type, rider segment, start/end timestamp text, start/end station IDs and names, four endpoint coordinates | Use string IDs, explicitly parsed timestamps, nullable numeric coordinates and corrupt-record diagnostics. Retain original input for investigation. |
| Cleaning decision, one per record | Batch run ID, source part, independent rule flags, first applicable rejection reason | Count overlap in independent flags. Apply one stable precedence for exclusive accounting. Sum kept and exclusively rejected rows to reproduce raw rows. |
| Clean trip, one retained record | Raw trip fields, UTC instants, local start and arrival dates, start hour, ISO weekday, weekend, duration minutes, distance km, speed km/h | Use local New York dates for reporting and elapsed UTC time for duration. Partition Parquet by local start date. Report duplicate ride IDs and verify pairing before replay. |

Apply exclusive rejection precedence in this order: malformed record or timestamp (including local times without a unique interpretation), missing station ID, missing/non-finite coordinates, out-of-range coordinates, duration below 1 minute, duration above 1,440 minutes, speed above 40 km/h. Record invalid date/time subreasons. Evaluate each independent rule wherever its inputs permit evaluation. Derive Haversine distance using radius 6,371 km and speed only for positive duration. Preserve precise values for threshold comparisons. Equality at 1 minute, 1,440 minutes, and 40 km/h passes the corresponding rule.

## Historical outputs

All tables belong to one batch run. Write separate HDFS Parquet folders, with small CSV extracts retaining the same values. Use the logical keys below to detect accidental duplicates.

| Output | Logical key | Values and invariant |
| --- | --- | --- |
| Quality (A1) | Rule and count type | Independent and first-failure counts, raw and retained totals, parse diagnostics, duplicates and date spillovers. |
| Daily balance (A2) | Station ID, local date | Departures by local start date, arrivals by local end date, signed net = arrivals − departures. Include stations appearing on either side. Fill zero-activity days across 212 in-scope dates. |
| Drain/fill rankings (A2) | Direction, rank | Station ID and average daily net. Rank ten in each direction, with ascending station ID for ties. |
| Demand and peaks (A3) | Weekend flag, hour for pivot; weekend flag, segment for peak | Zero-filled member and casual counts, peak hour/count and tied hours. Choose earliest peak. |
| Overall routes (A4) | Ordered station pair | Count, rank. Take top 20, breaking ties by origin then destination ID. Preserve same-station rides. |
| Destinations (A4) | Origin and destination | Origin departure rank within the busiest 50, route count, destination rank 1–3 within origin. Break ties by station ID. |
| Bike comparison (A5) | Bike type, rider segment | Trip count, mean/median/p90 duration in minutes, mean endpoint distance in km. Record fixed quantile accuracy with the run. |

## Replay, windows, and alert state

A replay run references one verified batch run and the cleaned trips whose starts fall in the configured local week. Every selected ride contributes one start and one end, including end events beyond the week boundary. One replay may have several independently identified stream processing passes. Scope every key below to its run and pass.

| State owner | Data retained | Transition and cleanup |
| --- | --- | --- |
| Station and departure window (B2) | Half-open UTC boundaries and departure count | Each accepted start increments every containing window. At closure emit the count per station. Rank these rows for the same interval after upstream closure, with deterministic ID ties. Release interval state after finalization. |
| Station (B3) | Timestamped net deltas, pending deltas and expirations, running sum, suppression flag | At event time t, expire the bucket at t − horizon and apply all new deltas at t as one update. Evaluate once at t even when only expiry occurs. Below drain threshold while armed, emit once and suppress. At or above recovery threshold rearm. Drop expired state. |
| Ride (B4) | Start and end instants if known, start station, deadline, emitted flag | Keep an in-bound end received first until it can pair. On start register start + overdue duration. Timely end clears the timer. Decide at watermark finalization after considering all accepted ends at the deadline. A later end cannot invalidate an overdue result. Emit once, resolve on end, then release active state. |
| Duplicate and orphan handling | Logical event IDs, compact closed/alerted ride markers, error reasons | Deduplicate replayed input before fan-out. Retain markers through the admissible event-time horizon for that ride (maximum cleaned ride duration and watermark allowance). At bounded completion audit unmatched ends and clear residual state. A too-late end may close retained overdue state after audit, without revising emitted metrics. |

## Reconciliation and provenance

A comparison belongs to one local date, batch run, and completed bounded pass. Each station row holds both departure totals, signed difference (stream minus batch), and exact-match flag. The comparison summary holds total matched, total compared, both daily sums and exact-match percentage. The busiest-ten extract is a view over these rows.

The report links source and load manifests → batch summaries → replay manifest and offset range → bounded pass outputs → comparison → fingerprint. Preserve effective config, revision, component versions, UTC execution times and stage completion for that chain. Distinguish assignment, fixture, demo and fault-injection populations. Publish completed outputs only after verifying all expected artifacts. Incomplete or failed attempts retain their own diagnostics and cannot contribute measured values.
