# Foundation verification

On 2026-12-06, `MOBILITY_USE_BUILT_IMAGES=1 scripts/test.sh integration` exited 0 against the local Linux Compose cluster. The suite used synthetic fixtures.

| Check | Observed result |
| --- | --- |
| Shared contracts | Eight tests passed in Python 3.10. [Test output](compose-unit.txt) |
| HDFS and Spark Standalone | Two partitions wrote eight integers to Parquet. A distributed read returned every integer from 0 through 7. |
| Kafka key and value | A console consumer returned the expected `A:A` record. |
| PyFlink state and event-time timer | Bounded job `b0ceb8be66f3945300986be38ccd85ed` finished. The durable Kafka output contained `A=1`. |
| Restart | NameNode, DataNode and TaskManager restarted. Both the HDFS record and checkpoint-volume probe matched their original bytes. |

The restart fixture verifies volume persistence. Stateful recovery during a running stream is scheduled under T038. The final build pins were recorded from the tested images and installed libraries. A cold rebuild with the recorded pins remains untested.
