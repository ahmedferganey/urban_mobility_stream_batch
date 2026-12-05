<!--
Sync Impact Report
Version change: unratified template → 1.0.0 (initial adoption)
Modified principles: none previously ratified.
Added: six principles (I–VI), Submission Evidence, Change Review, and Governance.
Removed: no ratified sections.
✅ updated .specify/templates/plan-template.md
✅ updated .specify/templates/spec-template.md
✅ updated .specify/templates/tasks-template.md
Runtime guidance: README.md links to this constitution.
Command templates: no .specify/templates/commands/ directory in this checkout.
Deferred items: none.
-->

# Urban Bike-Share Mobility Constitution

## Core Principles

### I. Assignment compliance

The original Fall 2026 assignment governs scope. Each feature MUST trace its deliverables to the
requirement IDs in section 3 of the root development brief, with a verification method and an
evidence location. The batch run MUST process every CSV part from exactly the seven NYC archives
for January–July 2025. Measure archive sizes and logical uncompressed CSV bytes before ingestion,
then verify loaded bytes and row counts in HDFS. If the complete input exceeds 5,000,000,000
logical bytes, record the manifest and seek an instructor ruling before claiming compliance.
Sampling, omitting parts, and substituting compressed sizes invalidate the fingerprint.

Sources: [original assignment](../../requirements/BigData_Project_Fall%202026.docx),
[readable extraction](../../requirements/assignment-source.md), [development brief](../../plan.md).

### II. Reproducible Docker Compose deployment

All services and job runtimes MUST run through Docker Compose. Pin compatible images, runtimes,
and connectors. Document the commands, resource settings, readiness checks, and persistent
volumes a teammate needs from a fresh checkout. Use Spark Standalone master and worker for the
full run and explain the choice in the deployment document. Verify the stack with an HDFS write
and Spark read, a Kafka replay consumed by Flink, and a durable sink read. A documented restart
MUST preserve HDFS data and allow recovery from a Flink checkpoint.

### III. Event-time correctness

Spark and Flink MUST interpret source timestamps in America/New_York, compare instants in UTC,
and derive reporting days in local time. Document daylight-saving handling. Replay a full
Monday–Sunday cohort of cleaned trip starts, including ends beyond the week boundary. Send
two timestamp-ordered events per trip to Kafka, keyed by each event's station. Flink MUST use
embedded event time, bounded watermarks, an explicit late-event policy, and a verified way to
advance the final watermark so the last windows and timers complete.

Persist every station's departure counts in half-open 15-minute windows sliding every 5 minutes
and publish the top five. Evaluate 30-minute net flow on arrivals, departures, and expirations.
Fire once below −10 and rearm at zero or above. Key overdue timers by ride ID. An end exactly
120 minutes after the start is timely, even when records arrive out of order within the watermark
allowance. Reconcile one replay day against Spark using non-overlapping, day-aligned counts for
the union of stations seen on either side. Report exact matches, the busiest ten side by side,
and the cause of each discrepancy.

### IV. Meaningful tests

Changes to pipeline behavior MUST include reproducible tests with hand-calculated expectations.
Cover the affected cleaning boundaries, station joins, replay ordering, window edges, late
events, drain suppression and recovery, overdue deadlines, and reconciliation counts. For example,
a fixture with six active stations MUST retain the sixth station in reconciliation even when
it falls outside the published top five. Kafka/Flink integration tests MUST exercise real windows,
keyed state, timers, durable output, and checkpoint recovery. Keep fixture CI small. Verify
full-data completion in a separately recorded run.

### V. Configurable parameters

Operators MUST be able to change replay week and speed, reconciliation day, watermark delay,
window sizes and slide, alert thresholds, and overdue duration without editing source code.
Use documented precedence from highest to lowest priority — CLI, environment, configuration
file, defaults. Validate dates, positive durations, threshold relationships, and window alignment
before a job starts. Record the effective configuration and demonstrate one changed parameter
by rerunning the affected job. Assignment runs MUST use the prescribed analytical settings.

### VI. Actual measured results

The final report MUST open with all eleven Results Fingerprint entries derived from the team's
completed assignment run. Each value MUST trace to a run ID, code revision, effective settings,
input manifest, and durable output. Count acknowledged Kafka business events and distinct
logical alerts within the recorded run offsets so retries cannot inflate totals. Preserve CSVs,
window and alert records, and the reconciliation table. Use `NOT_RUN` for pending measurements.
Report zero only when a completed measurement establishes zero. Keep fixture and fault-injection
outputs separate from submission evidence.

## Submission Evidence

The team MUST deliver one ZIP with commented runnable programs and configuration, deployment
instructions with real cluster UI screenshots, generated reports and outputs, one presentation
covering both layers and reconciliation, and one factual contribution paragraph per team member.
Each member MUST be able to explain and modify the pipeline during the live demo.

## Change Review

Before proposing changes, inspect existing code, configuration, tests, and documentation.
Feature plans MUST identify what can be reused and explain any proposed replacement. Preserve
working behavior and entry points unless the requirement calls for a change. Review the applicable
principles at planning, after design, and at completion. Record verification commands and evidence
paths. Track implementation, fixture verification, and full-data execution separately.

## Governance

The assignment takes precedence over this constitution. Record any conflict against the exact
source requirement. For an amendment, propose the text and rationale in a reviewed change,
identify affected features and migration work, and update dependent templates in the same
change. Reviewers MUST verify traceability and applicable evidence before accepting a completion
claim. Increment MAJOR for incompatible changes or removals, MINOR for added principles or
materially expanded rules, and PATCH for clarifications. Update the amendment date and sync
impact report with each amendment.

**Version**: 1.0.0 | **Ratified**: 2026-12-05 | **Last Amended**: 2026-12-05
