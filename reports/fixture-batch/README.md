# Phase 3 batch fixture results

On 2026-12-06 Spark Standalone application `app-20261206160521-0003` processed 9 synthetic trips (962 CSV bytes) from HDFS. The driver read each published Parquet table back to produce the CSVs in this directory. All hand-calculated acceptance checks passed. The manifests identify the input checksum, HDFS paths, Spark application and Git base revision. The run included the working-tree Phase 3 implementation.

| Task | Verified result |
| --- | --- |
| A1 | Four trips retained, five rejected. Six independent rule failures include one trip with both a missing station and a missing coordinate. The DST gap was diagnosed. The 1-minute and 1,440-minute trips were retained. |
| A2 | All three stations have rows for all 212 days. A totals −2, B totals +1 and C totals +1. The arrival after midnight is counted on Sunday. |
| A3 | All 48 hour/day-type combinations are present. Weekday members peak at 08:00 with two trips. Weekend casual riders have one departure at both 09:00 and 23:00, with 09:00 selected. |
| A4 | A → B ranks first with two trips. B → B and B → C tie with one trip each and destination ID determines their order. |
| A5 | Electric members have mean duration 720.5 minutes, median 1 and p90 1,440. Classic casual riders have mean duration 40 minutes and mean distance 20 km. |
| A6 | Ten HDFS outputs cover the partitioned clean data and nine analytical or quality tables. This directory contains a CSV readback of each. |

Compare [expected values](expected.json) with [observed values](actual.json). The [fixture explanation](../../tests/fixtures/batch/README.md) gives the hand calculations. Floating-point measurements are compared with a tolerance. See the [ingestion manifest](ingest.json) and [batch manifest](batch.json) for lineage.

With the Compose batch services running, execute `scripts/test-batch.sh` from the repository root to run the fixture under a fresh ID. To check the saved evidence independently, execute `python3 tests/integration/test_batch.py reports/fixture-batch`. The seven-month assignment run is a later milestone.

A fresh run, `fixture-batch-check` (Spark application `app-20261206161102-0005`), also passed the acceptance script and reproduced the same observed values. The [HDFS listing](hdfs-inventory.txt) records the published tables and clean partitions for the original run.
