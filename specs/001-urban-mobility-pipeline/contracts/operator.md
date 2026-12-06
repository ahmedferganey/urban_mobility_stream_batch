# Operator contract

These are target interfaces for implementation. Run wrappers from the repository root. Every data-processing command submits work to a Compose service. A successful command prints its run ID, job or stage status, and the path to the stage manifest. Errors return a nonzero exit code, identify the failed check, and leave the stage incomplete.

## Stage commands

| Wrapper | Required input | Completion evidence |
| --- | --- | --- |
| `scripts/start.sh` | Resolved Compose configuration and pinned images | Services pass protocol-level readiness, one DataNode and Spark worker are registered, Flink has an available task slot, and Kafka topics can be addressed from job containers. Ordinary startup preserves existing volumes. |
| `scripts/ingest.sh` | `--run-id B --dataset fixture\|assignment` | A batch manifest for B with source and HDFS paths, byte counts, checksums and parsed rows. Fixture input comes from versioned test data. Assignment input must pass coverage and size checks before publishing raw files. |
| `scripts/batch.sh` | `--run-id B` with complete ingestion | Spark Standalone job IDs, input and output totals, quality diagnostics and A1–A6 paths. Persist sorted replay input or enough partition metadata to generate it for the selected week. |
| `scripts/stream.sh` | `--run-id R --batch-run-id B --mode live\|bounded` | Live submits a detached job, captures its initial input positions, and returns once ready for replay. Bounded awaits successful job completion and durable sink readback for the producer's recorded offset interval. Use separate consumer groups, checkpoints, pass labels, and output identities for both passes. |
| `scripts/replay.sh` | `--run-id R --batch-run-id B`, completed batch and configured week | Manifest containing trip count, acknowledged unique business-event count, per-partition start-inclusive/end-exclusive offsets, timestamps and spillovers. Require twice the selected-trip count for a completed replay. |
| `scripts/reconcile.sh` | `--run-id R`, linked B and completed bounded pass | Compare the chosen day using all-station counts, verify temporal coverage, and write station-level comparison, busiest-ten CSV, totals and discrepancy report. |
| `scripts/export-evidence.sh` | `--run-id R`, linked stage manifests | Write curated batch CSVs, deduplicated stream exports, and fingerprint JSON/Markdown under `reports/R/`. The report opens with the eleven assignment fields and names its dataset class. Missing measurements are `NOT_RUN`. |
| `scripts/package-submission.sh` | `--run-id R`, complete assignment evidence and delivery documents | Verify the manifest and archive inventory. Produce one ZIP with deployment guide/screenshots, runnable programs/config, actual report/outputs, unified presentation, and team contributions. Exclude secrets, raw data, volumes, build caches and fixture evidence. |

B and R stand for filesystem-safe batch and replay identifiers. A replay references one published batch and inherits its dataset class. A fresh replay may reference the same successful batch. Select a new ID for a changed configuration. Completed stages under an existing ID can be reused after matching manifest identities and checksums. A conflicting ID or concurrent writer to the same stage must fail before publication. Partial downloads can resume after verification. A producer interrupted with uncertain acknowledgments leaves an incomplete replay; a fresh replay ID and fresh offset span isolate the retry. Scope reads by run and pass even when topics contain several runs.

## Effective configuration

The implementation resolves values in descending priority of CLI, environment, `config/project.yaml`, then documented defaults. Expose analytical overrides as kebab-case options on the stage that consumes them, such as `--week-start`, `--speedup`, `--watermark-seconds`, `--overdue-minutes`, and `--local-date`. For environmental overrides use the section and key, e.g. `BIKE_STREAM_OVERDUE_MINUTES`. Record non-secret effective settings, hash, source batch, code revision, image versions, UTC times and stage IDs with every run. A later pass reads its run's settings and checks consistency before starting.

| Setting | Default or rule |
| --- | --- |
| Assignment months and cap | All January–July 2025 NYC archives, every CSV part, at most 5,000,000,000 logical uncompressed bytes absent an instructor ruling |
| Timezone, week, comparison day | America/New_York, July 7 inclusive through July 14 exclusive, July 8. Derive the exclusive end from the Monday start; validate the entire week is in scope and the day falls in the week. |
| Replay pacing and partitions | 60×, one partition; allow positive finite factors or explicit `--unpaced`, and a positive integer partition count |
| Event time | 30-second bounded out-of-orderness, 15-minute demand window, 5-minute slide, 30-minute net flow |
| Alerts and recovery | Drain below −10, rearm at 0 or above, overdue after 120 minutes, persistent checkpoint every 10,000 ms |
| Runtime | Documented per-service CPU, memory, ports, HDFS destinations and checkpoint locations configurable for the host |

Validate positive durations and slide, nonnegative watermark allowance, drain threshold below recovery, and legal run IDs. For reconciliation, require disjoint windows that tile the entire local day with boundaries on the slide grid, including any clock change. Reject unsupported alignments before comparison. Keep assignment analytical settings in the reported run. Parameter experiments carry a separate replay ID and explicit demo provenance.

## Completion and recovery

Publish each stage manifest only after durable outputs are committed and read back. Record failed stages and their diagnostics separately. A bounded stream pass must verify end offsets for every input partition, terminal window/timer output and exporter readback through recorded output bounds. Count unique logical alert and window IDs; repeated deliveries with conflicting payloads fail verification. Fresh bounded runs use independent state. Recovery of the same job restores its own compatible checkpoint.

A size conflict records both compressed and uncompressed totals with the complete file manifest and awaits instructor clarification before claiming dataset compliance. A failed completeness check blocks packaging. Successful fixture or demo runs can export their own evidence but cannot satisfy assignment packaging.
