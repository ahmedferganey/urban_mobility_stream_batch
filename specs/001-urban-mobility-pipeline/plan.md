# Implementation Plan: Urban Bike-Share Mobility

**Branch**: `001-urban-mobility-pipeline` | **Date**: 2026-12-05 | **Spec**: [Feature specification](spec.md)

## Summary

Build two views of the same Citi Bike trips. Spark will process all seven NYC monthly archives in HDFS. A producer will replay one cleaned week through Kafka, and PyFlink will compute event-time windows and alerts. A reconciliation job will compare both layers for one New York calendar day. Every published result will link back to the inputs and settings that produced it.

The original assignment controls the deliverables. The root brief supplies the design choices, including Compose, Spark Standalone, and the default replay dates. [Assignment DOCX](../../requirements/BigData_Project_Fall%202026.docx) · [Readable assignment](../../requirements/assignment-source.md) · [Root technical brief](../../plan.md)

### Repository baseline

At planning time, commit `4a27e1f` and the working tree contain the assignment sources, technical brief, README, Spec Kit scripts and templates, constitution, and the feature specification and checklist. Reuse the requirement IDs, workflow, and acceptance scenarios. The checkout contains no pipeline jobs, service definitions, fixture suite, or measured results. Implement these as additions. The brief's suggested component versions need a compatibility test before they can become deployment pins.

## Technical Context

**Language/Version**: Python 3.10 for job containers, Java 11 for Spark and Flink runtimes.  
**Primary Dependencies**: Docker Compose, Hadoop HDFS 3.3.6, Spark Standalone/PySpark 3.5.3, Kafka 3.9.0 in KRaft mode, Flink/PyFlink 1.20.0. Candidate versions from the brief.  
**Storage**: HDFS raw CSV and Parquet, Kafka input and output topics, persistent Flink checkpoints, run-scoped JSONL/CSV and report files.  
**Testing**: Deterministic unit fixtures, distributed Spark checks, Compose integration with actual Kafka and PyFlink, restart/restore and bounded completion checks.  
**Target Platform**: A student workstation running Docker Compose. Containerize the job clients as well as the cluster.  
**Project Type**: Batch and streaming data pipeline with command-line operators.  
**Performance Goals**: Process the full batch without driver-side collection. Pace the replay at configurable speed (default 60×). Record observed throughput, elapsed time, peak memory and disk in the full run.  
**Constraints**: Seven complete NYC archives, logical raw CSV cap of 5,000,000,000 bytes, durable outputs, configurable demo settings. Budget roughly 16 GB RAM and 50–80 GB free disk for initial sizing. Offer sequential batch/stream operation on smaller hosts.  
**Scale/Scope**: January–July 2025, approximately 25 million trips per the assignment. Actual row counts and byte totals are pending.

## Constitution Check

The initial design covers all six principles. The post-design review below identifies the verification required at implementation and full-run time. [Project constitution](../../.specify/memory/constitution.md)

| Principle | Post-design review | Implementation evidence required |
| --- | --- | --- |
| I. Assignment compliance | All IDs appear in the delivery sequence. The full-input size gate precedes ingestion. | Archive and HDFS manifests, file-by-file reconciliation, instructor ruling if the full input exceeds the cap |
| II. Reproducible deployment | Service, client, readiness, persistence and compatibility checks are defined. | Pinned versions in `docs/versions.md`, fresh-checkout smoke run and restart record |
| III. Event-time correctness | The model defines local dates, windows, keyed state and deadlines. The bounded pass and all-station comparison provide a completion check. | Timestamped fixture events, final windows, boundary alerts, matched and mismatched station exports |
| IV. Meaningful tests | The specification's independent scenarios have numerical expectations. Stages 2–5 below assign them to actual jobs. | Fixture tables, assertions, integration results and recovery evidence |
| V. Configurable parameters | Operator contract and quickstart cover validation, precedence and an overdue-duration override. | Two isolated fixture runs with the same 90-minute ride and distinct effective configurations |
| VI. Actual results | The report derives its eleven entries from linked run artifacts. Real data verification has its own exit gate. | Completed full-data manifests, sink exports, opening fingerprint and checked ZIP |

The design satisfies the planning gates without an exception. Runtime verification and measured results are `NOT_RUN`.

## Project Structure

### Documentation (this feature)

| Artifact | Use |
| --- | --- |
| [Research decisions](research.md) | Compatibility choices, alternatives, and verification gates |
| [Data model](data-model.md) | Identities, lineage, analytical grains, and state transitions |
| [Stream and result contracts](contracts/stream-and-results.md) | Producer, consumers, sinks, and batch/stream comparison |
| [Operator contract](contracts/operator.md) | Commands, configuration, validation, and evidence |
| [Quickstart](quickstart.md) | Planned operator sequence for fixtures, full data, and demo |
| [Specification](spec.md) | Acceptance cases and fingerprint definitions |

### Source code (proposed additions at repository root)

| Location | Responsibility |
| --- | --- |
| `compose.yaml`, `docker/`, `.env.example` | Seven infrastructure services, containerized job runners, image builds and non-secret configuration |
| `config/project.yaml`, `src/common/` | Validated settings, schemas, run identity, timestamps and manifests shared across jobs |
| `src/batch/`, `src/replay/` | Load and audit trips, calculate A1–A6, export the sorted weekly event stream, pace acknowledged sends |
| `src/stream/`, `src/reconcile/` | PyFlink operators, checkpointed state, sink identities and daily comparison |
| `src/reporting/`, `scripts/` | Commands, evidence export, fingerprint generation and ZIP assembly |
| `tests/fixtures/`, `tests/unit/`, `tests/integration/`, `.github/workflows/` | Small versioned datasets with expected outputs, checks against the real jobs, fixture CI |
| `docs/`, `reports/<run_id>/` | Deployment, architecture, demo and actual run artifacts. Exclude raw archives, volumes and secrets from Git and the ZIP. |

## Implementation sequence

Stage numbers below refer to implementation phases in the root brief. Complete each exit check before using that stage's outputs as evidence. The planning package ends with this sequence. Task decomposition follows in the Spec Kit tasks workflow.

| Stage and prerequisites | Work | Exit check |
| --- | --- | --- |
| 0 · Compatibility | Build candidate containers. Match Python/JVM libraries across submitters and workers. Verify the Kafka connector on the Flink classpath. Write/read a small HDFS file through Spark Standalone, then send a keyed Kafka record through an actual PyFlink window, timer and sink. | Pin working image digests, dependency versions and connector checksum. Record commands and results. Replace a failing candidate and repeat the entire smoke path. |
| 1 · Foundation, after 0 | Configure NameNode/DataNode, Spark master/worker, Kafka broker/controller and Flink JobManager/TaskManager on the Compose network. Mount persistent storage, initialize once, check service readiness and enforce resource limits. Implement settings, manifests and isolated fixture/full runs. | Fresh checkout runs on Compose alone. A restart preserves input. Invalid settings fail before jobs start. |
| 2 · Batch, after 1 · DATA-01, DATA-02, A1–A6 | Verify all seven ZIPs, enumerate parts, check CSV logical size and preserve originals. Ingest with explicit schema. Compute duration, Haversine, speed and local time features. Record independent and exclusive failures. Write clean Parquet by start date. Full outer join starts/ends by station and their respective dates, include zero days in 212-day averages, pivot hourly demand, rank directed routes overall and within busy origins, and aggregate per bike type and rider segment. Export each required table. | Raw rows equal kept plus exclusively rejected. Test 1/1440 minutes and 40 km/h, one-sided stations, midnight arrivals, tied ranks and approximated quantiles. Verify each A1–A6 artifact in HDFS and small report copies. |
| 3 · Producer, after 2 · B1 | Select by local start inside the week, retain spillover ends, and sort both event types globally using distributed sorted output and a bounded-memory merge. Send keyed JSON to Kafka using the respective event station, deterministic tie order and elapsed-time pacing. Save source batch ID and partition offset bounds. | Each accepted ride produces two acknowledged business events. Assert correct key, order, payload, speed and final Sunday spillover on a known fixture. |
| 4 · Stream, after 3 · B2–B5 | Consume live for demo. Process the recorded offset range separately to completion for authoritative evidence. Use embedded timestamps, watermarks and late audit. Persist all station counts before top-five ranking. Implement station drain and ride overdue state with event-time timers. Keep live and bounded outputs distinct. | Verify final window/timer delivery, six active stations, out-of-order ends, idle partitions, −10/−11, expiry-only recovery, 119/120/121-minute rides, and checkpoint recovery without extra logical alerts. |
| 5 · Reconciliation, after 2 and 4 · C1 | Select all-station departures on disjoint windows aligned to local midnight. Verify complete offset/day coverage, then full outer join to Spark station counts, zero-fill, calculate signed differences and rank the busiest ten. Reject incomplete inputs and unsupported window/day alignments. | Clean six-station fixture matches six of six. With a deliberately late departure the comparison retains the missing station, yields five of six and points to the late event. |
| 6 · Full run, after 5 · FP-01, DEL-03 | Execute all months, the default July 7–13 replay and July 8 reconciliation (or record the chosen valid alternatives). Generate the eleven fingerprint entries from manifests, A1/A2/A4/A5, producer acknowledgments, unique sink alerts and C1 outputs. Retain actual resource measurements and discrepancy explanations. | Every value in the opening report table regenerates from the identified assignment run. The manifest satisfies the cap or cites the instructor's ruling. Record a measured zero only after verified completion. |
| 7 · Delivery, after 6 · DEL-01, DEL-02, DEL-04, DEMO-01 | Assemble commented programs and settings, deployment instructions with real UI screenshots and Spark Standalone justification, actual reports, one unified presentation and factual contribution paragraphs. Rehearse the changed-parameter demo and inspect the ZIP from a fresh checkout. | All five submission components can be located and reproduced. The changed setting yields its predicted result in a separate demo run. |

### Failure and rerun boundaries

Use run-scoped staging and publish a completion manifest only after validation. A retry can verify completed immutable inputs or start an isolated run. Never merge partial analytical tables, offsets or counts across attempts. Keep full-data execution separate from fixture CI. If preflight finds a cap conflict, retain the measured sizes for an instructor decision and continue independent fixture work.

For a completed bounded run, verify offset coverage for every partition and explicitly identify the pass used for evidence. The watermark must advance at end of input even when every partition is idle. Restore the same checkpoint and sink identities when testing recovery. Reconcile using unique logical outputs so at-least-once delivery cannot inflate the report.
