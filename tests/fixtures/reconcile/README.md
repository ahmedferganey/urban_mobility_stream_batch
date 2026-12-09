# Daily departure comparison fixture

All 21 rides in `cohort.csv` depart at 08:01 New York time on July 8, 2025. Twenty end at 08:20 and F0 ends at 08:30. Count the starts by station to obtain `expected.csv`. F ranks sixth. The 15-minute windows starting at 07:50, 07:55 and 08:00 each contain the same departures. Adding the complete case's overlapping windows yields 63. Selecting the 08:00 window on the midnight-aligned grid yields 21.

The complete producer sends all 42 events in order. The fault injector reads the same events back from Kafka, changes their run ID and uses an isolated Kafka partition. It holds F0's pair back while the other 40 records advance event time. The bounded job has a fixed stop at offset 42. The harness waits until the demand operator's watermark passes the 08:15 local window end, then releases F0's delayed start at offset 40 and its timely end at offset 41. The 30-second watermark allowance, analytical windows and Spark cohort are identical in both cases. The expected fault-case stream total is 20. A full outer join retains F with a zero stream count.

With Compose running, execute `scripts/test-reconcile.sh` from the repository root for a fresh pair of runs.
