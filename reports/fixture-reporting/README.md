# Reporting and submission acceptance

The [fixture fingerprint](daily-fixture/fingerprint.md) and its [JSON source](daily-fixture/fingerprint.json) were generated from the saved July 8 reconciliation run. The replay acknowledged 42 events. The finished bounded pass recorded zero drain alerts and zero overdue alerts. Six of six stations matched. Its linked cohort was prepared for reconciliation and has no A1–A5 analytical tables, so the seven historical measurements are `NOT_RUN`.

The acceptance suite separately reads the historical batch fixture and checks 962 raw bytes, nine raw rows, four kept trips, two distinct start stations, drain station A, the two-trip A → B route, and an electric/member p90 of 1,440 minutes. It also exercises alert redelivery using saved recovery-fixture payloads. Each fingerprint uses only its own linked data.

From the repository root:

```bash
PYTHONPATH=src python3 tests/integration/test_reporting.py -v
scripts/export-evidence.sh --reports-root reports/fixture-reconcile --run-id c1-july08-complete
```

The export command prints the Markdown path under the run’s content-addressed evidence directory. Use `--pass-id` or `--local-date` when a run has multiple bounded passes or reconciliation days. To render pending fields for a run with no manifests, supply its intended `--dataset` explicitly.

## Packaging interface

Once full assignment measurements and delivery documents exist, run:

```bash
scripts/package-submission.sh --run-id assignment-replay-01
scripts/package-submission.sh --validate reports/assignment-replay-01/submission.zip
```

The packager expects the deployment guide at `docs/deployment.md`, running UI screenshots at `docs/submission/screenshots/{hdfs,spark,flink}.png`, one `docs/submission/presentation.pdf` or `.pptx`, and `docs/submission/contributions.md`. It includes the runtime source, configuration, Dockerfiles, operator scripts and curated assignment results. Validation checks the ZIP inventory and SHA-256 digests, rebuilds the fingerprint from the archived artifacts and verifies all required result tables and exports.

The positive ZIP test assembles temporary synthetic inputs. The real fixture is separately tested for rejection by the assignment packager. Checking screenshot contents, slide accuracy and individual contribution statements requires human review during submission preparation.
