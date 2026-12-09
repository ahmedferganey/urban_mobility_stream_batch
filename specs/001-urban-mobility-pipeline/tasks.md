# Tasks: Urban Bike-Share Mobility Pipeline

**Input**: [Plan](plan.md), [specification](spec.md), [research](research.md), [data model](data-model.md), [operator contract](contracts/operator.md), [stream contracts](contracts/stream-and-results.md), and [quickstart](quickstart.md).

All paths below are relative to the repository root. The checkout currently supplies planning artifacts and Spec Kit tooling. Tests are required by the specification and constitution. Write assertions before their implementation and run them through the normal operator entry points. Setup and foundation fixture results are recorded in [the verification report](../../reports/fixture-foundation/status.md).

## Phase 1 — Setup

Establish the container project while preserving the existing planning sources.

- [X] T001 Inspect the current checkout against the plan and record reusable artifacts and any changed baseline in docs/implementation-baseline.md.
- [X] T002 Create Python package and locked dependency configuration in pyproject.toml and docker/requirements.lock for Python 3.10 and matching Spark/PyFlink versions.
- [X] T003 Create versioned container build definitions in docker/hadoop.Dockerfile, docker/spark.Dockerfile, docker/kafka.Dockerfile, docker/flink.Dockerfile and docker/jobs.Dockerfile for HDFS, Spark, Kafka, Flink and job clients using the candidate versions from research.md.
- [X] T004 Define the seven infrastructure services and job runners in compose.yaml with service-name networking, reachable Spark client driver, persistent volumes, resources and separate UI ports.
- [X] T005 Implement readiness and guarded first-time HDFS initialization in docker/entrypoints/hdfs.sh and scripts/start.sh.
- [X] T006 Implement and run the compatibility smoke path in tests/integration/test_compatibility.py covering HDFS round-trip, distributed Spark, Kafka keys, PyFlink state/timer and durable sink readback.
- [X] T007 Lock verified image digests, connector checksum and dependency versions in docs/versions.md and compose.yaml after the smoke path passes.

## Phase 2 — Foundation

Complete shared contracts before story work. Run all checks through Compose.

- [X] T008 Implement validated configuration and override precedence in src/common/config.py and config/project.yaml, covering dates, durations, thresholds, resources and disjoint-window alignment.
- [X] T009 Implement source timestamp parsing, UTC conversion and New York calendar boundaries in src/common/time.py with explicit ambiguous/nonexistent-time diagnostics.
- [X] T010 Implement run manifests and atomic completion publication in src/common/runs.py with safe IDs, dataset class, revision, effective settings, checksums, concurrent-writer exclusion and isolated failed attempts.
- [X] T011 Implement shared versioned input/output identities and validation in src/common/schemas.py, including run/pass isolation and conflicting duplicate detection.
- [X] T012 Add shared contract tests in tests/unit/test_common.py for settings precedence, invalid dates, DST, duplicate identities, manifest retries and publication failures.
- [X] T013 Create fixture Compose test commands in scripts/test.sh and .github/workflows/ci.yml with small unit/integration suites and cached image setup.
- [X] T014 Verify persistent volume restart and settings validation in tests/integration/test_foundation.py and retain the results in reports/fixture-foundation/.

## Phase 3 — Historical demand and balance

P1. Independently verify A1–A6 on hand-calculated trips. Two A→B rides produce daily −2/+2, count two and an 08:00 member peak.

- [X] T015 [US1] Create raw and expected batch fixtures in tests/fixtures/batch/ covering overlapping rejection rules, boundary durations/speed, one-sided stations, midnight, ties, zero days and category gaps.
- [X] T016 [US1] Write batch acceptance tests in tests/integration/test_batch.py against the fixture expectations before implementing A1–A6.
- [X] T017 [US1] Implement restartable verified archive acquisition and CSV-part inventory in src/batch/ingest.py for DATA-01/DATA-02, including coverage, logical byte cap, checksums, parsed counts and instructor conflict evidence.
- [X] T018 [US1] Expose container ingestion in scripts/ingest.sh with fixture/assignment selection and verified original-byte HDFS publication.
- [X] T019 [US1] Implement explicit raw schema, derived features, independent and exclusive rejection counts and date-partitioned clean Parquet in src/batch/clean.py for A1.
- [X] T020 [P] [US1] Implement full outer station/day flow and deterministic 212-day drain/fill averages in src/batch/station_flow.py for A2.
- [X] T021 [P] [US1] Implement zero-filled member/casual pivot and four peak groups in src/batch/demand.py for A3.
- [X] T022 [P] [US1] Implement overall top-20 routes and window-ranked top-three destinations for the busiest 50 origins in src/batch/routes.py for A4.
- [X] T023 [P] [US1] Implement observed category comparisons with fixed approximate-quantile accuracy in src/batch/bike_types.py for A5.
- [X] T024 [US1] Wire distributed execution and per-table HDFS publication in src/batch/job.py and scripts/batch.sh, with small CSV exports and manifest lineage for A6.
- [X] T025 [US1] Run batch acceptance through scripts/batch.sh and retain matching expected/actual tables and quality accounting in reports/fixture-batch/.

## Phase 4 — Replay and station monitoring

P1. Independently verify event order, exact sliding boundaries, suppression, deadlines and checkpoint recovery on Kafka/PyFlink.

- [X] T026 [US2] Create replay and alert fixtures in tests/fixtures/stream/ with six stations, spillover ends, simultaneous deltas, expired arrivals/departures and 119/120/121-minute rides.
- [X] T027 [US2] Write replay assertions in tests/integration/test_replay.py for global order, station keys, two acknowledgments per ride, offsets and speed independence.
- [X] T028 [US2] Write real operator assertions in tests/integration/test_stream.py for late/idle input, top-five completeness, end-before-start, exact deadlines, duplicate suppression and final watermark completion.
- [X] T029 [US2] Implement cleaned-week selection and distributed sorted event export in src/batch/replay_export.py, preserving both events and all spillover ends.
- [X] T030 [US2] Implement bounded-memory sorted merge, deterministic pacing and acknowledged Kafka sends in src/replay/producer.py and scripts/replay.sh with isolated interrupted-run handling.
- [X] T031 [US2] Implement metadata-aware Kafka decoding and audit in src/stream/source.py, retaining key, partition and offset with payload validation and explicit watermark lateness handling.
- [X] T032 [US2] Implement live and exact-offset bounded modes in src/stream/job.py and scripts/stream.sh with stable operator IDs, persistent checkpoints and separate pass identities.
- [X] T033 [P] [US2] Implement all-station sliding departure windows and complete-window top-five ranking in src/stream/demand.py for B2.
- [X] T034 [P] [US2] Implement timestamp-bucket net flow, event-time expiry and suppression/rearming in src/stream/drain.py for B3.
- [X] T035 [P] [US2] Implement ride pairing, event-time deadlines, late-end cleanup and bounded duplicate markers in src/stream/overdue.py for B4.
- [X] T036 [US2] Implement durable keyed sinks and bounded export readback in src/stream/sinks.py for B5, rejecting conflicting logical duplicates.
- [X] T037 [US2] Wire source, all operators, sinks and completion manifests in src/stream/job.py and exercise both stream modes via scripts/stream.sh.
- [X] T038 [US2] Add and run TaskManager checkpoint restoration against an uninterrupted control in tests/integration/test_stream_recovery.py.
- [X] T039 [US2] Run all replay/window/alert acceptance fixtures and preserve exact outputs and offset completeness in reports/fixture-stream/.

## Phase 5 — Daily agreement

P1. Independently compare six known stations with 21 departures. Require 6/6 matches, then 5/6 with a deliberate late exclusion.

- [X] T040 [US3] Create expected complete and deliberately mismatched day inputs in tests/fixtures/reconcile/ including the station outside top five.
- [X] T041 [US3] Write comparison tests in tests/integration/test_reconcile.py for overlapping overcount, partial exports, empty populations, incompatible windows and New York day boundaries.
- [X] T042 [US3] Implement complete bounded-pass validation and disjoint all-station window selection in src/reconcile/inputs.py for C1.
- [X] T043 [US3] Implement Spark daily counts, full outer comparison, signed differences, exact percentage, busiest ten and evidence-linked discrepancy accounting in src/reconcile/job.py.
- [X] T044 [US3] Expose the comparison through scripts/reconcile.sh and run both six-station scenarios, preserving results in reports/fixture-reconcile/.

## Phase 6 — Reproduce, demonstrate and submit

P2. Verify 42 events for 21 fixture rides, the 120→60-minute demo, and traceable submission evidence. Full-data execution tasks require actual run artifacts.

- [ ] T045 [US4] Write evidence and package acceptance tests in tests/integration/test_reporting.py for missing values, measured zero, mixed passes, duplicate deliveries and absent ZIP contents.
- [ ] T046 [US4] Implement deduplicated exports and eleven-field JSON/Markdown fingerprint in src/reporting/evidence.py and scripts/export-evidence.sh with typed statuses and artifact lineage.
- [ ] T047 [US4] Implement ZIP inventory validation and assembly in src/reporting/package.py and scripts/package-submission.sh including all five assignment components.
- [ ] T048 [P] [US4] Write reproducible Compose deployment instructions, Standalone justification, resources, restart and recovery commands in docs/deployment.md for DEL-01.
- [ ] T049 [P] [US4] Write demo instructions and architecture flow in docs/demo.md and docs/architecture.md for DEMO-01 and DEL-04.
- [ ] T050 [US4] Run the quickstart fixture and changed-overdue-duration demo and preserve both configurations and predicted outputs in reports/fixture-demo/.
- [ ] T051 [US4] Execute full seven-month preflight and ingestion, recording measured sizes, rows, coverage and any instructor ruling in reports/assignment-batch-01/.
- [ ] T052 [US4] Execute A1–A6 on the complete loaded dataset and retain job identities, all outputs and observed resource/timing measurements in reports/assignment-batch-01/.
- [ ] T053 [US4] Execute the configured full replay week and completed bounded validation pass, saving acknowledged offsets and durable outputs in reports/assignment-replay-01/.
- [ ] T054 [US4] Execute the chosen day's reconciliation, explain each difference and regenerate all eleven fingerprint fields in reports/assignment-replay-01/.
- [ ] T055 [US4] Capture running cluster UI screenshots and prepare the unified measured-results presentation in docs/submission/ for DEL-01/DEL-04.
- [ ] T056 [US4] Collect factual contribution paragraphs for the supplied team members and record live-demo rehearsal outcomes in docs/submission/contributions.md.
- [ ] T057 [US4] Build and inspect the final ZIP from scripts/package-submission.sh and perform the fresh-checkout reproduction, recording its inventory and outcome in reports/assignment-replay-01/package-verification.md.

## Phase 7 — Final review

Review completion claims against actual evidence.

- [ ] T058 Review all requirement IDs and evidence references against specs/001-urban-mobility-pipeline/spec.md and record final traceability in docs/acceptance.md.
- [ ] T059 Verify instructions, generated artifacts and task statuses against the completed run in specs/001-urban-mobility-pipeline/tasks.md; retain open status for any unexecuted assignment task.

## Requirement coverage

| Requirements | Tasks |
| --- | --- |
| DATA-01, DATA-02 | T017–T018, T051 |
| A1–A6 | T015–T025, T052 |
| B1 | T026–T030, T039, T053 |
| B2–B5 | T028, T031–T039, T053 |
| C1 | T040–T044, T054 |
| FP-01, DEL-03 | T045–T046, T051–T054 |
| DEL-01, DEL-02 | T001–T014, T048, all story implementations, T055, T057 |
| DEL-04, DEMO-01 | T047, T049–T050, T055–T057 |

## Dependencies and execution strategy

The parallel groups are T020–T023 after T019, T033–T035 after T032, and T048–T049 after T047.

Follow the numbered tasks sequentially except for the explicit parallel groups below. Within each group all predecessors must already be complete. The task numbering phases organize stories, while the plan’s stages organize compatibility through submission.

Setup → Foundation → US1 → US2 → US3 → US4 → Final review. US3 consumes published batch and completed stream output. US4 documentation and reporting development may begin after its shared contracts stabilize, but its actual-run tasks depend on US1–US3 acceptance.

The MVP is Setup, Foundation and US1 through a successful fixture batch. Then add replay and stream evidence, daily comparison, and delivery. Passing fixture checks establishes the story’s implementation acceptance. Full-data completion requires the explicit assignment run tasks in US4.

## Parallel execution examples

- US1 — After cleaning, implement station flow, hourly demand, routes and bike comparison concurrently in their separate modules. Join them before the batch job wiring.
- US2 — After source and runtime setup, implement demand, drain and overdue modules concurrently. Join them before sink and pipeline integration.
- US3 — Execute comparison cases for complete and mismatched inputs concurrently using separate run IDs after the comparison command exists. Implementation tasks remain sequential.
- US4 — Write deployment guidance and demo/architecture documentation concurrently after the package interface is defined. Execute full-run stages in dependency order.

## Evidence and completion

Record commands, effective configuration, run IDs, artifact paths and failures when closing a task. An unavailable dataset, unresolved size conflict, missing team input or failed runtime check leaves its affected task open with the precise blocker. Continue independent tasks. Never substitute fixture evidence for the full-data run.
