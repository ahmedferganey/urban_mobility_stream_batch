# Urban Bike-Share Mobility — development brief for Spec Kit

Prepared for Ahmed Ferganey · Nile University · Big Data, Fall 2026

Source: `BigData_Project_Fall 2026.docx`, supplied by the user. A readable extraction is included at `requirements/assignment-source.md`.

**Status:** implementation input, not implemented software and not measured project results. The assignment is authoritative. Items labelled **design decision** below make its unspecified details concrete; they are not additional instructor requirements.

## 1. Instructions to the coding agent

Read this file and the assignment extraction in full before generating specifications or code. Preserve every mandatory assignment task. Convert the requirements into a Spec Kit specification, then a technical plan, then dependency-ordered tasks and tests. Implement in the phases in section 13.

Keep this root `plan.md` as the project brief. Let Spec Kit create its own feature-specific `plan.md` in its generated feature directory; do not overwrite this brief or skip specification generation. If source requirements and this brief conflict, identify the exact conflict and follow the source requirement.

Use Docker Compose for all application infrastructure and job runtimes. This carries forward the project's preferred deployment approach. Host tools are Git, Docker/Compose, the editor/AI agent, and Spec Kit. Do not require a separate host installation of Hadoop, Spark, Kafka, Flink, Java 11, or PyFlink.

Never invent counts, alert totals, screenshots, benchmark timings, or insights. Use `NOT_RUN` for evidence not yet produced. A fixture test cannot satisfy a full-data assignment deliverable.

## 2. Goal, users, and limits

Build a reproducible pipeline that analyzes NYC Citi Bike historical trips, replays a week as events, monitors station demand and anomalies, and proves consistency between Spark and Flink on one day.

| User | Required outcome |
| --- | --- |
| Student/developer | Deploy the stack and run each stage with documented commands |
| Analyst | Inspect historical demand, station imbalance, route ranking, and bike-type comparisons |
| Demo operator | Replay trips and observe persisted windows and alerts |
| Instructor/reviewer | Trace requirements to code, inspect real results, change a parameter, and rerun |

In scope: HDFS, Spark batch jobs, Kafka replay, Flink DataStream jobs, reconciliation, evidence, deployment guide, presentation, contribution statement, submission ZIP, and lightweight GitHub CI.

Out of scope unless later requested: web application, authentication, mobile application, machine learning, Kubernetes, Airflow, cloud deployment, and external live feeds. No actual bicycle inventory or station capacity is provided. A negative net-flow alert is a proxy for depletion risk, not proof of the number of bicycles remaining.

## 3. Assignment requirements and acceptance mapping

| ID | Mandatory behavior | Required evidence |
| --- | --- | --- |
| DATA-01 | All CSV parts from the seven NYC January–July 2025 archives; no JC archives or extra months | Manifest, exact raw bytes and rows, seven-month coverage |
| DATA-02 | Full batch dataset; no sampling or arbitrary row limits | Execution configuration and completed full-data run |
| A1 | Explicit Spark schema, derived features, invalid-trip removal, counts per rule, cleaned date-partitioned Parquet | Quality report, schema, clean HDFS output |
| A2 | Station/day arrivals and departures; full outer join; net = arrivals − departures; top ten drains and fills by average daily net | Daily table and two ranking tables |
| A3 | Counts by hour, member/casual, weekday/weekend; use pivot; peak for each of four combinations | Demand table and four peak rows |
| A4 | Top twenty routes and top three destinations for each of fifty busiest start stations; Spark window functions | Route tables and reproducible tie-breaking |
| A5 | By bike type and rider segment: count, mean/median duration, mean distance, p90 duration | Comparison table using approximate quantiles |
| A6 | All batch result tables in HDFS Parquet; small CSV report copies | HDFS paths and exported files |
| B1 | Replay a Monday–Sunday week; two ordered JSON events per trip; station-keyed `bike_events`; configurable speed | Producer code, run manifest, acknowledged event count |
| B2 | Event-time departures in 15-minute windows sliding every five minutes; top five stations per window | All station counts and ranked output |
| B3 | Rolling thirty-minute net flow; alert below −10; no repeat until recovery to at least zero | Stateful process function, alert records, rearming test |
| B4 | Ride-keyed event-time timer at start + 120 minutes; overdue alert if no matching end on time | Timer implementation, boundary tests, persisted alerts |
| B5 | Durable Flink window and alert outputs; print alone is insufficient | Sink records, export and restart evidence |
| C1 | One replay day reconciled between Spark and non-overlapping Flink counts | All-station comparison, exact-match count/percentage, busiest-ten table |
| FP-01 | Required fingerprint at the start of the actual report | Machine-produced metrics with provenance |
| DEL-01 | Deployment document and running cluster UI screenshots | Reproducible instructions and real screenshots |
| DEL-02 | Commented runnable Spark, producer, Flink, and reconciliation programs | Source code and automated checks |
| DEL-03 | Actual generated tables, logs, windows, and alerts | Run-specific evidence folder |
| DEL-04 | Unified presentation and contribution paragraphs per member | Presentation and honest contribution statement |
| DEMO-01 | Configurable dates, window sizes, thresholds, replay speed | Demonstration of parameter change and rerun |

SQL in Flink is permitted by the assignment for B2 only. **Design decision:** use PyFlink DataStream for B2–B4, including stateful process functions for B3/B4. Do not replace those tasks with SQL queries or offline Python calculations.

## 4. Dataset, source manifest, and size gate

Download exactly these archives:

| Month | URL |
| --- | --- |
| January | https://s3.amazonaws.com/tripdata/202501-citibike-tripdata.zip |
| February | https://s3.amazonaws.com/tripdata/202502-citibike-tripdata.zip |
| March | https://s3.amazonaws.com/tripdata/202503-citibike-tripdata.zip |
| April | https://s3.amazonaws.com/tripdata/202504-citibike-tripdata.zip |
| May | https://s3.amazonaws.com/tripdata/202505-citibike-tripdata.zip |
| June | https://s3.amazonaws.com/tripdata/202506-citibike-tripdata.zip |
| July | https://s3.amazonaws.com/tripdata/202507-citibike-tripdata.zip |

The assignment estimates approximately 25 million rows and 4.9 GB; these are not measured values. Extract every CSV part, ignoring archive metadata such as `__MACOSX`. Fail on missing months, unexpectedly missing parts, corrupt archives, or schema drift. Downloads must be restartable and cached with checksum verification.

Record archive URL, downloaded bytes, SHA-256, CSV relative path, CSV bytes, header, parsed data-row count, load time, and HDFS destination. Preserve original CSV bytes in the raw zone. Count data records with a CSV-aware parser/Spark, excluding headers; do not assume physical line counts equal records.

**Important source ambiguity:** compressed ZIP bytes and uncompressed CSV bytes are different quantities. The assignment limits raw bytes loaded into HDFS to 5 GB while requiring all seven months. Measure both before ingestion. Default interpretation: 5,000,000,000 logical uncompressed CSV bytes, independent of HDFS replication. Also report GiB and replicated storage separately. If the complete dataset exceeds the cap, produce a conflict report for the instructor. Do not silently omit files, sample rows, or present compressed bytes as raw CSV bytes. Continue unrelated implementation work while the dataset-policy conflict is resolved.

Use run-scoped HDFS paths, for example:

| Zone | Path pattern |
| --- | --- |
| Raw | `/bike/raw/month=YYYY-MM/<original-part>.csv` |
| Clean | `/bike/clean/<batch_run_id>/trip_date=YYYY-MM-DD/` |
| Quality | `/bike/quality/<batch_run_id>/` |
| Results | `/bike/results/<batch_run_id>/<table_name>/` |
| Replay export | `/bike/replay/<replay_run_id>/` |

Fixture data lives separately. Never mix fixture output into full-data results.

## 5. Architecture and proposed runtime choices

```mermaid
flowchart TD
    A["Seven NYC archives"] --> B["HDFS raw CSV"]
    B --> C["Spark cleaning and analytics"]
    C --> D["HDFS clean data and tables"]
    D --> E["Ordered replay producer"]
    E --> F["Kafka bike_events"]
    F --> G["Flink event-time jobs"]
    G --> H["Kafka results and evidence exports"]
    D --> I["Spark–Flink reconciliation"]
    H --> I
    I --> J["Fingerprint and submission"]
```

**Design decision:** Spark Standalone, not YARN. It meets the assignment's explicit alternative and reduces services and resource overhead on a student workstation. Spark must use the Standalone master/worker for the full run; `local[*]` is allowed for tests only.

Proposed version baseline, subject to Phase 0 compatibility verification:

| Component | Target | Reason / verification |
| --- | --- | --- |
| Hadoop HDFS | 3.3.6 | NameNode/DataNode and Spark client interoperability test |
| Spark / PySpark | 3.5.3, matching Python package | DataFrames, Parquet, window functions; verify runtime image |
| Kafka | 3.9.0, KRaft | Existing project baseline; no ZooKeeper requirement |
| Flink / PyFlink | 1.20.0, exact match | Existing project baseline; verify worker Python and state/timer APIs |
| Job Python | 3.10 | Isolated inside job images; compatible target for PyFlink 1.20 |
| JVM for Spark/Flink | Java 11 | Separate from host Java; verify base images and connector |
| Kafka connector candidate | `flink-sql-connector-kafka-3.4.0-1.20.jar` | Verify official artifact, checksum, and DataStream source/sink class loading before freezing |
| Spec Kit tooling | Its own Python 3.11+ environment | Separate from the project's Python 3.10 runtime |

These pins are proposed, not a claim that the combined stack has already been tested. Phase 0 must pin image tags/digests, dependency locks, and connector checksums in `docs/versions.md`. Do not use floating `latest` tags. If a pin is unavailable or incompatible, document a compatible replacement and rerun the smoke test; do not silently upgrade major versions.

Compose services: `namenode`, `datanode`, `spark-master`, `spark-worker`, `kafka`, `flink-jobmanager`, `flink-taskmanager`; plus containerized job runners for batch, replay, exports, reconciliation, and tests. Optional UIs must not become dependencies for correctness.

Use persistent volumes, service-name networking, health/readiness checks, explicit CPU/memory limits, and a one-time HDFS initialization guard. Never reformat HDFS at ordinary startup. Configure internal Kafka listeners for containers and a separate host listener only if needed. Avoid Spark/Flink UI host-port collisions. Document proposed local mappings: NameNode 9870, Spark master 8080, Spark worker 8082, Flink 8081. Verify actual mappings in Compose.

**Planning estimate, not a benchmark:** aim for 16 GB RAM and 50–80 GB free disk, then measure disk use and peak memory. Provide a lower-concurrency mode that runs full batch first, stops Spark workers, then runs streaming. Less memory must not imply less assignment data. Single-node replication factor 1 and a single Kafka broker are educational deployment choices, not high availability.

## 6. Shared data and time contract

Explicit raw schema: string identifiers/names/categories/timestamps; nullable double coordinates. Required fields are `ride_id`, `rideable_type`, `started_at`, `ended_at`, `start_station_name`, `start_station_id`, `end_station_name`, `end_station_id`, `start_lat`, `start_lng`, `end_lat`, `end_lng`, and `member_casual`. Validate source headers and parse timestamps explicitly; retain corrupt-record diagnostics.

**Design decision:** interpret timezone-naive source timestamps as `America/New_York`. Preserve original text, normalize event instants to UTC, and derive analytical dates/hours/weekdays in New York time. Record this assumption and validate it against source documentation or instructor guidance. Handle daylight-saving ambiguous/nonexistent local times explicitly and report their count; never use the host timezone implicitly. The proposed July replay avoids a DST transition.

Derived columns:

- `duration_min = (ended_at_utc - started_at_utc) / 60 seconds`.
- `distance_km`: Haversine distance using radius 6371 km. Convert degrees to radians, clamp numerical rounding in the intermediate value to [0,1].
- `speed_kmh = distance_km / (duration_min / 60)`, evaluated only for positive valid duration.
- `trip_date`, `hour_of_day`, `day_of_week`, `is_weekend` from local start time; use ISO weekday numbering Monday=1, Sunday=7.
- `arrival_date` from local end time for station arrivals.

Haversine is straight-line endpoint distance, not actual cycling route length. State that limitation in the report.

Apply required removal rules: duration below 1 minute or above 1440 minutes; blank/null station IDs at either end; missing/non-finite coordinates; speed above 40 km/h. Exactly 1 minute, 1440 minutes, and 40 km/h are allowed. Quarantine unparsable timestamps, malformed records, and out-of-range coordinates separately as additional validation rules.

Provide both independent rule-failure counts (may overlap) and exclusive first-failure counts using a documented rule order. Reconcile `raw_rows = kept_rows + exclusively_rejected_rows`. Assess duplicate `ride_id`s. Do not silently deduplicate or change assignment totals: report duplicates; if found, make the retained-record policy explicit before replay, where ride IDs must pair unambiguously.

## 7. Batch computation details

1. **Cleaning:** read all raw parts with the explicit schema; implement Haversine with Spark built-in expressions where practical; write Parquet partitioned by `trip_date`. No collection of the full dataset to pandas or the driver.
2. **Station daily net flow:** aggregate starts by `(start_station_id, trip_date)` and ends by `(end_station_id, arrival_date)`. Full outer join on station/date and fill missing counts with zero. Restrict reported calendar days to January 1–July 31; count/report boundary spillovers separately. A trip ending after midnight contributes its arrival to the following day.
3. **Average daily flow:** proposed denominator is all 212 calendar days in scope, including zero-activity days for each station appearing at either end in the clean data. Document that this differs from an active-days-only average. Rank drains ascending and fills descending, then station ID ascending for ties. Use IDs as keys; choose station display names deterministically and report name changes.
4. **Hourly demand:** group by weekend status/hour/rider segment, pivot `member_casual`, and zero-fill missing combinations. For tied peaks select earliest hour, retaining tie information in an auxiliary column or report note.
5. **Routes:** group by ordered `(start_station_id,end_station_id)`, including same-station trips. Rank overall counts. Find fifty busiest start stations by departures; apply `row_number()` within each start station to select up to three destinations. Break ties by station IDs. Include fewer rows only if fewer distinct stations/routes exist.
6. **Bike comparison:** group by actual `rideable_type` and `member_casual`; include observed categories instead of silently discarding them. Use `percentile_approx` for median/p90 with fixed documented accuracy, alongside count, mean duration, and mean distance.
7. **Storage:** write daily flow, drain/fill rankings, hourly demand, peaks, overall routes, destination rankings, bike comparison, and quality summaries to separate Parquet folders. Export genuinely small report tables as CSV; large results remain distributed.

## 8. Replay producer and event schema

**Proposed report week:** Monday 2025-07-07 00:00 inclusive through Monday 2025-07-14 00:00 exclusive, New York time. **Reconciliation day:** Tuesday 2025-07-08. Both must be configurable and validated as inside the assignment period.

Replay the cleaned cohort whose start timestamp falls inside the week. This is a design choice to make batch/stream populations identical. Emit both start and end events for every chosen trip, including ends after Sunday midnight. Record the actual last event timestamp and count spillover events. No injected anomalies belong in the real-run fingerprint; put fault-injection demos in separate runs.

At the start of the week, station flow has no prior history in this cohort. Mark the first thirty minutes as a warm-up interval in interpretation. Do not claim that week-boundary net flow covers trips excluded by the cohort definition.

Event contract, with illustrative values only:

```json
{
  "schema_version": 1,
  "run_id": "replay-20250707-example",
  "event_id": "example-ride:TRIP_START",
  "ride_id": "example-ride",
  "event_type": "TRIP_START",
  "station_id": "example-station",
  "event_time": "2025-07-07T04:00:00.000Z",
  "rideable_type": "electric_bike",
  "member_casual": "member"
}
```

Required assignment fields remain present. `run_id`, `schema_version`, and `event_id` are additions for auditing and repeatability. Kafka key is the UTF-8 station ID. End events use end station/time, not start station/time.

Export the full week's paired events from Spark and externally sort/merge by `(event_time, event_type tie order, ride_id)`. Do not send each trip's start immediately followed by its end: that violates global timestamp ordering. Stream the sorted records with bounded memory. `speedup=60` means sixty seconds of event time per wall-clock second; use elapsed time from the first event to pace without cumulative drift. Provide an explicit unpaced mode.

Use acknowledged sends and an idempotent producer configuration supported by the chosen Kafka client. Report successful business-event count separately from retries. For a successful normal replay, business events equal twice the selected-trip count. Record partition start/end offsets, minimum/maximum event time, speed, source batch ID, code commit, and config hash.

Default to one partition for transparent ordered classroom replay; retain station keys and allow partition count to be configured. Kafka ordering is partition-local: multi-partition mode needs cross-partition event-time tests, especially for start/end events at different stations.

## 9. Flink processing, state, and persisted results

### 9.1 Common event-time behavior

Use embedded `event_time`, a bounded out-of-orderness watermark defaulting to thirty seconds, and idle-partition detection. Validate schemas; route malformed and too-late records to auditable error/late output. A process function must explicitly implement its late-event policy; assigning watermarks alone does not automatically reject late records there.

Enable checkpoints to persistent storage and use stable operator identifiers. Prove state restoration on a small integration run. Define delivery guarantees honestly: an initial at-least-once Kafka sink plus deterministic output keys and deduplicated report exports is acceptable. Do not call that end-to-end exactly-once. If transactional sinks are added, test checkpoint, transaction-timeout, and read-committed behavior.

Finite replay must finish pending windows and timers. Idle detection alone does not advance event time when every partition stops. Provide two modes:

- Live mode for the demo, processing while the producer replays.
- A deterministic bounded validation pass over the completed run's recorded start/end offsets, with a fresh consumer group/state and isolated validation output. Use a supported bounded Kafka source so end-of-input advances the final watermark. Confirm this behavior in integration tests before using its outputs as final evidence.

Do not mix live-pass and bounded-pass results when counting alerts. Do not cancel the live job and assume its trailing results are complete. Do not manufacture trips to advance time. Record which pass produced each fingerprint metric.

### 9.2 B2: sliding station demand

Filter starts, key by station, and count in half-open fifteen-minute windows `[start,end)` advancing five minutes with `SlidingEventTimeWindows`. Persist **every station/window count**, then rank across stations for the same window and publish the top five with deterministic station-ID tie-breaking. Finalize ranking only after all eligible station counts are available at the watermark; test that two-stage timer ordering does not drop the final station.

Use `station_demand` for all counts and `station_demand_top5` for ranked rows. Suggested row fields: run ID, station ID, UTC window start/end, departure count, optional rank, schema version. Full station counts are essential: top-five results alone cannot reconcile all stations.

### 9.3 B3: thirty-minute depletion-risk alert

Key by station. Implement `KeyedProcessFunction` with `ListState` for timestamped deltas and `ValueState` for the suppression flag/running total; a more efficient equivalent may supplement these while preserving the assignment's stateful approach. A start contributes −1; an end contributes +1. Define the rolling interval as `(t−30 minutes,t]`. Use event-time timers to expire deltas even when that station receives no new events.

Buffer/reorder events up to the watermark, then process each timestamp deterministically. For events sharing a timestamp, apply their combined delta before checking the threshold. Evaluate after new events and expirations. When net flow is below −10 and suppression is false, emit one `DRAIN_ALERT` and set suppression. When net flow reaches at least zero, clear suppression. Expiring arrivals can cause a drop; expiring departures can cause recovery. Both require evaluation.

Persist alert ID, run ID, station, trigger event time, net flow, interval boundaries, and threshold. Test −10 produces no alert; −11 does; further negative flow is suppressed; recovery to zero rearms; a new drop emits another alert.

### 9.4 B4: overdue rides

Re-key the original event stream by `ride_id`; do not reuse the station key. Store start time, deadline, end information, and alert status. Register an event-time deadline at start + 120 minutes; delete/resolve the timer and clear active ride state on a timely matching end.

Decide timeliness using the end's event timestamp, not its processing arrival time. A 121-minute ride must still be overdue if its end record is processed before the deadline timer because of watermark delay. An end exactly at 120 minutes is on time. Buffer/reorder as needed to handle end-before-start arrival and same-deadline timer ordering; verify both explicitly. After an overdue alert, accept the eventual end, clean state, and prevent duplicate alerts. Use bounded deduplication/tombstone retention with a documented cleanup policy.

Persist run ID, alert ID, ride ID, start time, deadline, and known station information. Report unmatched ends and late records separately. Natural data may produce zero alerts; do not fabricate an alert to fill the fingerprint.

### 9.5 Sinks and exports

Persist windows to `station_demand`/`station_demand_top5`, both alert types to `bike_alerts`, and bad/late data to an auxiliary topic or files. Export consumed result records to run-specific JSONL/CSV for submission. Define deterministic identities: window key `(run_id,station_id,window_start,window_end)` and event-derived alert keys. Counts in the report use unique logical outputs, not raw retry-delivery counts. Keep consumer offsets and output completeness evidence.

## 10. Reconciliation contract

Compute Spark departure counts for the configured local day using the same cleaned dataset and replay cohort. Use **all-station** Flink counts. Do not sum all overlapping windows: each event normally appears in three fifteen-minute/five-minute windows.

Primary design: select the non-overlapping fifteen-minute windows whose starts align to local midnight plus multiples of fifteen minutes, fully inside the chosen day's `[midnight,next midnight)` interval. The default July day has 96 such intervals. Convert boundaries to UTC explicitly. Check interval coverage from run offsets/completion metadata; stations with no events need not have emitted zero rows.

An assignment-permitted alternative is an additional daily aggregation; if chosen, implement New York calendar-day boundaries instead of assuming a UTC-aligned 24-hour window. General date changes must handle 23/25-hour DST days or clearly reject unsupported reconciliation dates.

Full outer join Spark and Flink station totals; zero-fill absent sides. Store `station_id,batch_departures,stream_departures,difference,exact_match`. Denominator is the union of stations with departures in either result for that day. Report matched stations, compared stations, exact-match percentage, total counts, and a busiest-ten table ordered by Spark departures then station ID. Treat an empty comparison as invalid evidence, not 100% success.

Expected result for the clean deterministic bounded replay is 100% exact match. Otherwise show concrete reasons and counts: excluded late events, source filters, cohort/date boundaries, duplicates, incomplete windows, timezone mismatch, or failed sends. Do not hide mismatched stations or loosen equality.

## 11. Configuration and proposed repository layout

All paths below are proposed outputs to implement; their existence is not claimed.

| Path | Responsibility |
| --- | --- |
| `plan.md` | This input brief |
| `requirements/assignment-source.md` | Readable assignment source |
| `.specify/`, generated feature directory | Spec Kit metadata, specification, plan, contracts, and tasks |
| `compose.yaml`, `.env.example` | Services, resources, image pins, non-secret defaults |
| `docker/` | Reproducible runtime images and entrypoints |
| `config/project.yaml` | Dates, timezone, thresholds, resources, paths |
| `src/common/` | Contracts, configuration, time conversion, validation helpers |
| `src/batch/` | Ingestion, cleaning, analytical tables, replay export |
| `src/replay/` | Event merge/order, pacing, Kafka producer, run offsets |
| `src/stream/` | Windows, drain state, overdue timers, durable sinks |
| `src/reconcile/` | Non-overlapping-window selection and comparison |
| `src/reporting/` | Sink exports, fingerprint generation, package checks |
| `scripts/` | Deployment and runnable stage wrappers |
| `tests/unit/`, `tests/integration/`, `tests/fixtures/` | Small deterministic tests and expected outputs |
| `docs/` | Deployment, architecture, version matrix, demo, contribution statement |
| `reports/<run_id>/` | Actual fingerprint, CSVs, JSONL, screenshots and logs |
| `.github/workflows/ci.yml` | Lightweight checks and fixture tests |

Suggested configuration defaults:

```yaml
dataset:
  months: ["2025-01", "2025-02", "2025-03", "2025-04", "2025-05", "2025-06", "2025-07"]
  max_raw_bytes: 5000000000
time:
  source_timezone: America/New_York
replay:
  week_start: "2025-07-07"
  week_end_exclusive: "2025-07-14"
  speedup: 60
  partitions: 1
  use_cleaned_trips: true
stream:
  watermark_seconds: 30
  demand_window_minutes: 15
  demand_slide_minutes: 5
  netflow_window_minutes: 30
  drain_threshold: -10
  recovery_threshold: 0
  overdue_minutes: 120
  checkpoint_interval_ms: 10000
reconciliation:
  local_date: "2025-07-08"
```

Define precedence CLI arguments > environment > configuration file > documented defaults. Validate positive window sizes, week boundaries, dates, threshold relationships, and run IDs. Changing demand windows requires recomputing the non-overlap selection; reject unsupported combinations instead of hard-coding every third window forever.

Provide documented wrappers, such as `scripts/start.sh`, `scripts/ingest.sh`, `scripts/batch.sh`, `scripts/replay.sh`, `scripts/stream.sh`, `scripts/reconcile.sh`, `scripts/export-evidence.sh`, and `scripts/package-submission.sh`. These are implementation requirements, not commands available in this planning package.

## 12. Tests and evidence gates

| Test group | Necessary cases |
| --- | --- |
| Data quality | Null/blank station; bad timestamp; zero/negative duration; 1/1440-minute boundaries; 40 km/h boundary; overlapping failure counts; same coordinates |
| Batch | Arrival-only/departure-only stations survive outer join; midnight crossing; zero-day averaging; ties; pivot zero filling; expected route ranks |
| Replay | Two events/trip; true global order; end station key; spillover end; acknowledged count; deterministic pacing calculation |
| Sliding windows | Hand-computed overlap boundaries; top-five ties; more than five stations; late and idle inputs; final window completeness |
| Drain state | −10/−11; suppression; recovery; repeated episode; expiration without new events; same-time arrivals/departures; out-of-order input |
| Overdue timers | End before/at/after 120 minutes; no end; end-before-start processing order; late end; duplicate events; state cleanup |
| Reconciliation | Overlap overcount detected; top-five-only input rejected; all-station exact match; explicit late mismatch; New York midnight |
| Recovery | TaskManager restart/checkpoint restore; deterministic output deduplication; isolated rerun does not double fingerprint totals |
| Deployment | Build/import/connect smoke tests; persistent volume restart; no accidental HDFS reformat; container hostnames/listeners |

Use synthetic fixtures with hand-calculated expectations for semantic tests. Integration tests must exercise actual Flink timers/windows and Kafka, not only an unrelated Python simulation. Keep CI small and network-independent after required image setup; never make every push download the full dataset. Full-data verification is a separate documented local/manual workflow.

## 13. Implementation phases

| Phase | Work | Exit criterion |
| --- | --- | --- |
| 0 — Compatibility | Inspect source assumptions; lock versions; prove HDFS write, Spark read, Kafka send, PyFlink source/state/timer/sink | Reproducible fixture smoke test and version matrix |
| 1 — Foundation | Repository, Compose, config, schemas, fixtures, readiness and restart behavior | Stack healthy and config validation passing |
| 2 — Batch | Download/size manifest, ingestion, A1–A6, quality reports | Fixture analytical checks pass; complete-data batch run scheduled separately |
| 3 — Replay | Clean cohort export, event ordering/pacing, offsets and run manifest | Exactly two acknowledged events per fixture trip in correct order |
| 4 — Streaming | B2 windows, B3 drain state, B4 timers, B5 sinks, bounded finish | Semantic integration tests and recovery test pass |
| 5 — Reconciliation | Non-overlapping selection, complete comparison and exports | Fixture 100% exact match and intentional mismatch diagnosed |
| 6 — Full run | All seven months, real week, complete stream evidence, real reconciliation | Measured fingerprint; every mismatch explained |
| 7 — Submission | Deployment/screenshots, real report, presentation, contributions, ZIP | Fresh-reader reproduction and submission contents verified |

Finish one phase with evidence before moving to the next. Break phases into small tasks linked to the requirement IDs. Maintain separate code-complete and data-run-complete statuses. Do not mark Phase 6 complete because tests passed.

## 14. Fingerprint and final submission

Start the final **actual results report** with the assignment's table. Until executed, every measured value is `NOT_RUN`.

| Required metric | Authoritative computation |
| --- | --- |
| Raw bytes loaded, ≤5 GB | Logical CSV bytes verified in HDFS manifest |
| Raw rows loaded | All parts, parsed records excluding headers |
| Rows after cleaning | A1 clean count |
| Distinct start stations | Clean dataset distinct start station IDs; state this population |
| Number-one drain station ID | A2 ascending average net-flow ranking |
| Busiest route and count | A4 first route with deterministic ties |
| Electric/member p90 duration | A5 matching category row, minutes |
| Replay week and events sent | Producer acknowledged business-event count |
| Total drain alerts | Unique real-run logical drain alerts |
| Total overdue alerts | Unique real-run logical overdue alerts |
| Reconciliation day and exact-match percentage | C1 full-station comparison |

Generate JSON and Markdown fingerprint forms from evidence, including run IDs, code commit, configuration, source checksums, image versions, job IDs, offset bounds, and UTC execution timestamps. Use `NOT_APPLICABLE` with explanation only where an observed category is absent; never invent zero.

Final submission ZIP must contain runnable programs/configuration, deployment document with real cluster screenshots, actual report and CSVs/sink logs, unified presentation, and true contribution paragraphs for supplied team members. Do not invent teammates. Suggested presentation flow: problem/data → architecture → quality → imbalance/demand → routes/bike types → streaming/time/state → alerts → reconciliation → limits/demo/contributions.

Exclude raw multi-GB archives, credentials, `.env`, virtual environments, volume directories, and downloaded dependency caches from Git and the submission unless the instructor explicitly requires them. Include small curated actual outputs, manifests, and instructions to reproduce the full results. Review third-party data licensing before publishing data extracts.

## 15. Final definition of done

- [ ] Every requirement in section 3 maps to implemented code and evidence.
- [ ] Full required batch data is processed and the byte-cap policy is satisfied or instructor clarification is recorded.
- [ ] All batch tables exist in HDFS and small report copies are exported.
- [ ] Replay, event-time windows, stateful suppression, overdue timers, and durable sinks pass meaningful integration tests.
- [ ] Completed real-run outputs are isolated from fixture/fault-injection runs and duplicate deliveries.
- [ ] Reconciliation includes all relevant stations and an honest exact-match result.
- [ ] Fingerprint values are calculated from actual evidence.
- [ ] A changed demo parameter works without editing core source code.
- [ ] Submission includes deployment, source, results, presentation, and contributions.

## 16. Technical references

The architecture and detailed semantics above are proposed project decisions derived from the supplied assignment. Verify exact package/image availability in Phase 0.

- [Citi Bike system data](https://citibikenyc.com/system-data)
- [Flink 1.20 Python environment documentation](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/python/installation/) — documents Python 3.8–3.11; the project chooses 3.10.
- [Flink Kafka DataStream connector](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/connectors/datastream/kafka/)
- [Flink event-time watermarks](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/datastream/event-time/generating_watermarks/)
- [Spec Kit installation](https://github.github.io/spec-kit/installation.html)
- [Spec Kit workflow](https://github.github.io/spec-kit/quickstart.html)
