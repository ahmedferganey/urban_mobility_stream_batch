# Feature Specification: Urban Bike-Share Mobility Pipeline

**Feature Branch**: `001-urban-mobility-pipeline`  
**Created**: 2026-12-05  
**Status**: Ready for planning  
**Input**: Specify the Fall 2026 historical and real-time Citi Bike analytics project and assess the existing implementation.

## User Scenarios & Testing *(mandatory)*

### User Story 1 - Explain historical demand and station balance (Priority: P1)

An analyst needs seven months of comparable station, route, rider, and bike-type results. They must be able to explain which trips were excluded and how each exclusion affects the reported population.

**Independent test.** Run a small set of trips with hand-calculated outcomes through the batch workflow. Compare every output table with its expected rows, including ordering and ties.

1. Given two valid weekday member rides from A to B starting at 08:00 and 08:15 and ending that morning, processing them yields two departures at A, two arrivals at B, daily balances of −2 and +2, a route count of two, and a weekday member peak at 08:00.
2. Given an additional trip with both a blank station ID and missing coordinates, the quality report counts both failures and exactly one excluded row. The original two rides still reach the analytical tables.
3. Given a missing monthly part or invalid header, ingestion identifies the offending source and withholds a complete-data status.

### User Story 2 - Monitor a replay week (Priority: P1)

An operator replays a chosen week to see the busiest stations, episodes of net bike loss, and rides whose ends are overdue. Changing the replay pace must preserve the analytical results.

**Independent test.** Replay a deterministic week fixture through Kafka and Flink. Compare persisted window counts, rankings, and alert identities with hand-calculated expectations, including after checkpoint recovery.

1. Given rides lasting 10:00–10:20 and 10:05–10:10, the producer emits starts at 10:00 and 10:05 followed by ends at 10:10 and 10:20. Each message carries the station for that event.
2. Given a departure at 10:15, it contributes to windows beginning at 10:05, 10:10, and 10:15. The window ending at 10:15 excludes it.
3. Given a station balance of −10, one further departure raises one drain alert. Further losses during that episode are suppressed. Recovery to zero followed by a new drop below −10 raises a second alert.
4. Given rides ending at 119, 120, and 121 minutes and one with no end in a test run, only the latter two yield overdue alerts. The deadline result survives in-bound out-of-order delivery and a restart.

### User Story 3 - Verify agreement for a local day (Priority: P1)

A reviewer compares daily departure totals station by station and can trace any discrepancy back to the selected trips and events.

**Independent test.** Compare known daily departures with overlapping window output from six active stations. Include a station absent from every top-five ranking.

1. Given daily station counts of 6, 5, 4, 3, 2, and 1 in both inputs, the comparison reports six of six exact matches and 21 departures on each side.
2. Given the same inputs with the sixth station's only event excluded as late, the comparison shows 1 versus 0 for that station, five of six matches, and the late record as evidence. A top-five-only input or incomplete day fails validation.

### User Story 4 - Reproduce, demonstrate, and submit the run (Priority: P2)

A teammate deploys the cluster from the instructions, changes an analytical parameter during the demo, and gives the instructor a single ZIP whose reported values can be checked against the run.

**Independent test.** From a fresh checkout, start the documented stack, run a fixture, change the overdue duration from 120 to 60 minutes, and replay a 90-minute ride. Inspect the evidence from each run independently.

1. Given that ride and a timely delivered end, the default run produces zero overdue alerts and the changed run produces one. Each run records its effective setting.
2. Given a completed assignment run, a reviewer opens the submission, finds all eleven fingerprint entries at the start of the report, and follows each to an artifact from that run.
3. Given only fixture outputs, the full-data measurements remain `NOT_RUN` and the submission cannot be marked complete.

### Edge Cases

- Trips crossing midnight contribute starts and ends on their respective local dates. Include spillover ends for trips starting on the last replay day. Flag the first 30 minutes as having no prior replay history.
- Count and diagnose ambiguous or nonexistent New York local timestamps. Reconciliation must respect local calendar-day length or explicitly reject an unsupported date before computing a percentage.
- Audit malformed input, duplicate ride IDs, late events, idle partitions, and unmatched ends. Record a pairing policy before replay if duplicate IDs make pairing ambiguous.
- Simultaneous arrivals and departures contribute their combined delta. Expiry alone can trigger an alert or rearm a station. A late end after an overdue alert closes the ride without creating a second alert.
- A finite replay must finish its last windows and timers. A missing output, empty comparison population, or incomplete offset range cannot establish a zero count or a successful comparison.

## Requirements *(mandatory)*

### Assignment coverage and evidence

The original assignment governs course requirements. The development brief supplies project decisions and acceptance IDs. The constitution governs reproducibility and evidence. [Original DOCX](../../requirements/BigData_Project_Fall%202026.docx) · [Assignment extraction](../../requirements/assignment-source.md) · [Development brief](../../plan.md) · [Constitution](../../.specify/memory/constitution.md)

| Coverage | How the reviewer verifies it | Evidence |
| --- | --- | --- |
| DATA-01, DATA-02 | Verify seven archives, every CSV part, exact bytes and parsed rows, and complete batch input | Source and HDFS load manifest |
| A1–A6 | Recompute fixture expectations and inspect full-run tables | Quality counts, partitioned clean data, analytical Parquet and report CSVs |
| B1–B5 | Compare ordered replay and durable outputs with expected events, windows, and alert episodes | Producer acknowledgments, offset bounds, window counts, top five, alert and late-event exports |
| C1 | Compare the same local day and population on both sides | Full station comparison, match summary, busiest-ten table, discrepancy evidence |
| FP-01 | Regenerate the opening table from identified artifacts | Run manifest and machine-generated Markdown and JSON fingerprint |
| DEL-01–DEL-04, DEMO-01 | Follow deployment instructions, inspect the ZIP, and change a parameter live | Deployment guide, screenshots, runnable programs, actual reports, presentation, contributions, demo run records |

#### Repository assessment

Baseline inspected at commit `4a27e1f`, including hidden and ignored workspace files, before this feature was created.

| Status | Evidence and disposition |
| --- | --- |
| Available to preserve | The root brief, assignment and extraction, constitution, README, and workflow guide document scope and decisions. The scripts under `.specify/` create feature branches and planning artifacts. Preserve this tooling and keep the root brief distinct from a feature plan. |
| Needs correction or verification | The brief calls some proposed runtime versions an “existing project baseline.” The checkout contains no runtime manifests or compatibility evidence. Treat these as candidates until a Compose smoke run verifies them. No application code defect could be established from this baseline. |
| Missing implementation | No Compose deployment, job configuration, ingestion, batch analytics, replay producer, stream jobs, reconciliation, fingerprint generator, packaging workflow, or pipeline fixtures/tests were present. All functional deliverables below require implementation or production of evidence. |
| Missing measured evidence | No load manifest, tables, sink outputs, screenshots, actual fingerprint, presentation, or team contribution statements were present. Full-run status is `NOT_RUN`. |

### Functional Requirements

**Dataset and historical analytics**

| ID | Required observable behavior |
| --- | --- |
| DATA-01 | Load every CSV part from exactly the seven January–July 2025 NYC Citi Bike archives into HDFS. Exclude Jersey City archives and archive metadata. Record URLs, checksums, compressed sizes, per-part logical bytes and parsed records excluding headers, load time, and destinations. Detect incomplete, corrupt, or schema-incompatible inputs. |
| DATA-02 | Run every batch task on the complete input. Before loading, compare uncompressed CSV bytes with the 5,000,000,000-byte cap. Verify loaded bytes independently of replication. If completeness conflicts with the cap, preserve measurements and seek an instructor ruling. Sampling, dropping parts, or substituting ZIP sizes invalidates a compliance claim. |
| A1 | Read trips under an explicit schema. Derive duration in minutes, Haversine distance in km (radius 6371 km), speed in km/h, local start hour, weekday, and weekend flag. Remove trips with duration below 1 or above 1440 minutes, missing station IDs or coordinates at either end, or speed above 40 km/h. Equality at each limit passes that rule. Diagnose malformed timestamps and invalid coordinates separately. Report independent rule counts and exclusive rejections in a documented order so raw = kept + exclusively rejected. Store cleaned Parquet partitioned by local start date. |
| A2 | For every station/day, full outer join counts of departures by start date and arrivals by end date. Zero-fill absent sides and compute arrivals minus departures. Report the ten lowest and ten highest average daily balances across all 212 in-scope days, including inactive days. Report boundary spillovers separately. Break ties by station ID. |
| A3 | Pivot counts by member/casual for every local start hour and weekday/weekend group. Zero-fill absent combinations. Identify the peak hour for all four combinations and disclose ties, selecting the earliest tied hour. |
| A4 | Rank directed station pairs by trip count for the overall top 20. Rank the 50 busiest start stations by departures and use a partitioned row-number ranking to return each station's top three destinations. Include same-station routes, use station IDs to break ties, and return all available rows when fewer qualify. |
| A5 | For each observed bike-type and rider-segment combination, report count, mean and median duration, mean distance, and 90th-percentile duration in one table. Use documented fixed accuracy for approximate quantiles. |
| A6 | Persist each batch result table in its own HDFS Parquet folder. Export small CSV copies for report review, with units, ranking keys, and run identity. |

**Replay and event-time analytics**

| ID | Required observable behavior |
| --- | --- |
| B1 | A Python producer must replay cleaned trips starting within one selected Monday–Sunday week. Send two JSON messages per ride to Kafka topic `bike_events` in global timestamp order with deterministic ties. Each includes ride_id, event_type (TRIP_START or TRIP_END), station_id, event_time, rideable_type, and member_casual. Use the corresponding start/end station as message key. Preserve spillover ends and record acknowledged business-event counts, retries, run identity, speed, and partition offsets. |
| B2 | Flink must count departures by station using embedded event time, bounded out-of-orderness, and half-open 15-minute windows advancing every 5 minutes. Persist every station count and the top five for each window, ordered by count descending then station ID ascending. Audit too-late and malformed events. Handle idle inputs and verify final-window completeness after bounded replay. |
| B3 | Maintain keyed station state for net flow over the preceding 30 minutes, excluding the left endpoint and including the current instant. Apply arrivals (+1), departures (−1), and expirations in event time. Emit DRAIN ALERT once below −10 and suppress repeats until net flow reaches at least zero. Persist station, event time, threshold, and triggering flow. |
| B4 | Key state by ride ID and register an event-time timer at start + 120 minutes. An end at or before the deadline resolves the ride. A missing or later end produces exactly one OVERDUE TRIP alert. Judge timeliness by the recorded end instant even if an overdue end reaches the operator before its timer fires. Clear resolved state and prevent duplicate alerts. |
| B5 | Write durable all-station counts, top-five results, and both alert types, with run-specific exports. Keep late/error records auditable. Record the offset interval and whether a result came from the live or bounded pass. Restore state after interruption and count each logical result once across retries. Demonstrate B3/B4 with stateful Flink DataStream processing. The assignment permits Flink SQL only for B2. |

**Reconciliation, reporting, and delivery**

- **C1.** Compare Spark departures with Flink output for one full New York day inside the replay week, using the same cleaned cohort. Select disjoint complete windows aligned to local midnight (every third window at the default settings), or use an equivalent local-day total. Compare the union of stations on both sides, filling an absent side with zero after verifying day coverage. Export both counts, signed difference (stream minus batch), and exact-match flag per station. Report matched and compared counts, percentage, total departures on each side, and the busiest ten by batch count with station-ID tie-break. Explain discrepancies with counts and run evidence.
- **FP-01.** Open the actual report with the eleven entries below. Trace every measured entry to the same assignment run or its explicitly linked batch/replay runs. Retain source checksums, revision, effective configuration, image versions, job IDs, offset bounds, and UTC execution times. Pending values are `NOT_RUN`. An observed absent category requires `NOT_APPLICABLE` with an explanation. A measured zero requires completed evidence.

| Fingerprint entry | Evidence used |
| --- | --- |
| 1. Exact raw bytes loaded into HDFS | Logical CSV bytes verified in the load manifest |
| 2. Raw rows loaded | Parsed data records across all parts |
| 3. Rows remaining after cleaning | A1 retained-row total |
| 4. Distinct start stations | Unique start IDs in cleaned trips |
| 5. Number-one drain station ID | First A2 drain ranking |
| 6. Busiest directed route and trip count | First A4 overall route |
| 7. Electric-bike member p90 duration in minutes | Corresponding A5 row |
| 8. Replay week and number of events sent | Selected local week and producer acknowledgments |
| 9. Total DRAIN ALERTs | Unique drain alerts in the completed run |
| 10. Total OVERDUE TRIP alerts | Unique overdue alerts in the completed run |
| 11. Reconciliation day and exact-match percentage | C1 local date and matched/compared station counts |

- **DEL-01.** Supply step-by-step Docker Compose deployment for HDFS, Spark Standalone, Kafka, Flink, and job runtimes. Explain the resource-manager choice, pinned compatible versions, resources, readiness, persistence, restart, and recovery. Include actual running cluster UI screenshots. Verify from a fresh checkout with an HDFS write, Spark read, replay through Kafka and Flink, and durable output readback.
- **DEL-02.** Supply commented runnable batch, producer, stream, and reconciliation programs with the configuration and commands needed to execute them. Verify analytical boundaries with hand-calculated fixtures and real Kafka/Flink integration tests covering windows, timers, state, finite input, and restart.
- **DEL-03.** Supply actual batch CSVs, stream window and alert logs or sink exports, the reconciliation report, and fingerprint. Isolate fixture, fault-injection, demo, and full-data runs so results cannot be combined accidentally.
- **DEL-04.** Package all required materials in one ZIP. Include one presentation covering architecture diagram, data flow, measured batch and replay insights, and reconciliation, plus one factual contribution paragraph per team member. Exclude credentials, raw archives, caches, and volume data.
- **DEMO-01.** Every team member must be able to explain and modify the pipeline. An operator must be able to change dates, speed, watermark delay, demand window/slide, net-flow horizon, drain/recovery thresholds, or overdue duration and rerun the affected job without source edits. Reject invalid dates, speeds, durations, threshold relationships, or unsupported window alignments before the run. Record the effective settings.

### Key Entities

- **Load manifest and trip.** Each source part links its identity, bytes, and rows to a load. A ride links start and end stations, local timestamps, coordinates, type, rider segment, and derived measures.
- **Analytical table.** Station-day, hour/segment, directed route, and bike-type summaries each identify the cleaned population and batch run.
- **Replay event and run.** Each ride produces two identifiable events. Run metadata connects the selected cohort, event-time bounds, acknowledgments, and offsets.
- **Window, alert, and comparison.** A window identifies a station and interval. An alert identifies one station episode or overdue ride. A comparison identifies a local day, station, both departure counts, and their difference.
- **Submission evidence.** The fingerprint and artifacts link each published claim to a completed run.

## Success Criteria *(mandatory)*

### Measurable Outcomes

1. A reviewer can account for all seven months, every input part, every loaded byte, and every accepted or rejected record. Any size conflict has measured evidence and a recorded ruling before compliance is claimed.
2. Every required historical table matches hand-calculated fixture expectations. The submission contains independently inspectable results for all six historical tasks on the complete dataset.
3. A completed replay acknowledges exactly twice the number of selected trips. All expected windows and alert episodes in boundary and recovery fixtures appear once in the logical results.
4. Every station with departures on either side appears in the daily comparison. A clean fixture matches 100%. For the assignment run, the reported percentage is reproducible and every difference is explained.
5. A teammate can reproduce a fixture from the deployment instructions and demonstrate a changed parameter with the predicted result. A reviewer can trace all eleven opening metrics and find all five required submission components in one ZIP.

## Assumptions

- The original DOCX controls assignment scope. Dataset availability, a host capable of running Docker Compose, and compatibility of the selected runtime versions are dependencies. Approximate volume and row counts in the assignment are planning estimates.
- Interpret source timestamps in America/New_York and normalize event instants to UTC. Default to July 7–13, 2025 inclusive for replay and July 8 for reconciliation. The full-data batch scope stays January through July.
- Project defaults are 60× replay, one Kafka partition, and a 30-second watermark delay. Apply overrides in descending priority of command line, environment, configuration file, then documented defaults.
- The drain indicator measures net departures over an interval. Physical inventory and station capacity are unavailable. Live feeds, web applications, cloud deployment, and inventory prediction are outside this assignment.
