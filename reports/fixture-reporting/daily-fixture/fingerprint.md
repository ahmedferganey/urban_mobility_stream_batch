# Results fingerprint (fixture)

| Metric | Value | Units | Status | Evidence |
|---|---|---|---|---|
| raw_bytes | — | bytes | NOT_RUN |  |
| raw_rows | — | rows | NOT_RUN |  |
| kept_rows | — | rows | NOT_RUN |  |
| distinct_start_stations | — | stations | NOT_RUN |  |
| first_drain_station | — | station ID | NOT_RUN |  |
| busiest_route | — | station IDs and trips | NOT_RUN |  |
| electric_member_p90 | — | minutes | NOT_RUN |  |
| replay_week | {"week_start": "2025-07-07", "week_end_exclusive": "2025-07-14", "acknowledged": 42} | local dates and events | MEASURED | [replay.json](c1-july08-complete/replay.json) |
| drain_alerts | 0 | alerts | MEASURED | [bounded-bb2ab47e2b944ef18ee58feabde8973e.json](c1-july08-complete/bounded-bb2ab47e2b944ef18ee58feabde8973e.json), [bike_alerts.jsonl](c1-july08-complete/bounded-bb2ab47e2b944ef18ee58feabde8973e/bike_alerts.jsonl) |
| overdue_alerts | 0 | alerts | MEASURED | [bounded-bb2ab47e2b944ef18ee58feabde8973e.json](c1-july08-complete/bounded-bb2ab47e2b944ef18ee58feabde8973e.json), [bike_alerts.jsonl](c1-july08-complete/bounded-bb2ab47e2b944ef18ee58feabde8973e/bike_alerts.jsonl) |
| comparison | {"local_date": "2025-07-08", "percentage": 100.0} | local date and percent | MEASURED | [summary.json](c1-july08-complete/bounded-bb2ab47e2b944ef18ee58feabde8973e/reconcile-2025-07-08/summary.json), [stations.csv](c1-july08-complete/bounded-bb2ab47e2b944ef18ee58feabde8973e/reconcile-2025-07-08/stations.csv) |
