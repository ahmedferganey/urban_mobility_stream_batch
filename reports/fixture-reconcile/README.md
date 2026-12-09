# July 8 six-station reconciliation

Spark Standalone counted departures from the same cleaned HDFS batch for both cases. Each bounded PyFlink pass consumed 42 Kafka events. The comparison selected 96 disjoint 15-minute intervals from the all-station output for July 8, 2025 in New York, starting at 04:00 UTC.

| Fixture | Spark departures | Flink departures | Exact station matches |
| --- | ---: | ---: | ---: |
| Complete | 21 | 21 | 6/6 (100%) |
| Late F0 start | 21 | 20 | 5/6 (83.33%) |

Flink audited F0’s start on partition 0 at offset 40 after the watermark reached 12:19:30 UTC. Its event time was 12:01 UTC. The full outer comparison retains station F with one Spark departure, zero Flink departures and a difference of −1. [Complete station comparison](c1-july08-complete/bounded-bb2ab47e2b944ef18ee58feabde8973e/reconcile-2025-07-08/stations.csv) · [Late station comparison](c1-july08-late/bounded-1e6475065ba94711aa1b06af0cb2cd37/reconcile-2025-07-08/stations.csv) · [Discrepancy evidence](c1-july08-late/bounded-1e6475065ba94711aa1b06af0cb2cd37/reconcile-2025-07-08/discrepancies.json)

The archived manifests record the base Git revision for the working-tree Phase 5 implementation. Each pass includes Kafka exports, Spark and Flink job IDs, the busiest-station CSV and the comparison summary. With Compose running, execute `scripts/test-reconcile.sh` from the repository root to reproduce the pair under fresh run IDs.
