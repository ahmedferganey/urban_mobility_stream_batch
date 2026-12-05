# Assignment source: BigData_Project_Fall 2026.docx

Text and tables extracted from the supplied assignment. The original DOCX is authoritative; the other files distinguish assignment requirements from proposed design choices.

Urban Bike-Share Mobility: Batch & Real-Time Analytics Pipeline

Big Data Course Project — Fall 2026

| Dataset: Citi Bike NYC System Data (public) | Data scope: Jan–Jul 2025, ~4.9 GB, ~25M trips | Stack: HDFS · Spark · Kafka · Flink |
| --- | --- | --- |

Data source: https://citibikenyc.com/system-data (monthly trip files: https://s3.amazonaws.com/tripdata/index.html)

Overall Project Objective

Build an end-to-end Big Data pipeline for a city bike-sharing network using two complementary layers: a Batch layer that analyses about 25 million trips (January–July 2025, ~4.9 GB of raw CSV) to understand demand, station balance and route patterns, and a Stream layer that replays trips as live events to detect stations running out of bikes and abnormal trips in real time. The two layers must agree: a final reconciliation step checks the streaming results against the batch results for the same period.

Data Scope

All teams use the same data: the seven NYC monthly files for January to July 2025. Together they hold about 4.9 GB of raw CSV (roughly 25 million trips), which keeps every team under the 5 GB limit for this project.

| Direct download link | Month | Size |
| --- | --- | --- |
| https://s3.amazonaws.com/tripdata/202501-citibike-tripdata.zip | January 2025 | 0.41 GB |
| https://s3.amazonaws.com/tripdata/202502-citibike-tripdata.zip | February 2025 | 0.40 GB |
| https://s3.amazonaws.com/tripdata/202503-citibike-tripdata.zip | March 2025 | 0.62 GB |
| https://s3.amazonaws.com/tripdata/202504-citibike-tripdata.zip | April 2025 | 0.73 GB |
| https://s3.amazonaws.com/tripdata/202505-citibike-tripdata.zip | May 2025 | 0.84 GB |
| https://s3.amazonaws.com/tripdata/202506-citibike-tripdata.zip | June 2025 | 0.93 GB |
| https://s3.amazonaws.com/tripdata/202507-citibike-tripdata.zip | July 2025 | 0.97 GB |
| Total | ≈ 25 million trips | ≈ 4.90 GB |

Each ZIP contains several CSV parts (about 1 million trips each). Unzip them and load every part into HDFS.

Use only these seven files. Do not use the Jersey City files (names starting with JC-) and do not add other months.

Do not sample or subset the data in the batch layer: every task must run on the full January–July 2025 data.

Report the exact number of bytes and rows you loaded into HDFS (see Results Fingerprint).

Dataset and Key Features

Every CSV part contains one row per trip with the same columns. The following columns are used in this project:

| Feature | Role in Project |
| --- | --- |
| ride_id | Unique trip key; used to pair start and end events in the stream layer. |
| started_at, ended_at | Event timestamps. Used to derive trip duration, hour-of-day, day-of-week, and event time in Flink. |
| start_station_id, end_station_id (+ names) | Keys for station-level aggregation, net-flow calculation and route analysis. |
| start_lat, start_lng, end_lat, end_lng | Used to compute trip distance (Haversine) and to map stations. |
| rideable_type | Classic vs. electric bike comparison. |
| member_casual | Rider segment (annual member vs. casual rider) for demand profiling. |

Derived features you must compute: duration_min (ended_at − started_at), distance_km (Haversine formula on start/end coordinates, Earth radius 6371 km), hour_of_day, day_of_week, is_weekend, and speed_kmh.

I. Part A: Batch Processing Layer (Historical Demand & Balance)

This layer loads all of the January–July 2025 data (~4.9 GB) into HDFS and uses Apache Spark to produce cleaned data and aggregated analytical tables.

Tools & Technologies

Storage: Hadoop HDFS

Processing: Apache Spark (PySpark or Scala)

Resource Management (CHOOSE ONE): YARN (Optional) OR Spark Standalone Mode (Mandatory Alternative). State your choice and justify it in the deployment document.

Batch Layer Tasks (Mandatory Deliverables)

| Task | Objective | Key Implementation Focus |
| --- | --- | --- |
| 1. Ingestion & Data Quality | Load all seven months (every CSV part) from HDFS into one DataFrame, compute all derived features, and remove invalid trips: duration < 1 min or > 24 h, missing station IDs, missing coordinates, or speed > 40 km/h. Report how many rows were removed for each rule. | Explicit schema (no inferSchema), Spark DataFrame transformations, a user-defined or built-in-function Haversine computation. Save cleaned data as Parquet partitioned by date. |
| 2. Station Net-Flow (Imbalance) Score | For every station and every day, compute departures, arrivals and net flow = arrivals − departures. Produce the Top 10 “drain” stations (most negative average daily net flow) and Top 10 “fill” stations (most positive). | Two groupBy aggregations combined with a full outer join (stations may appear only as start or only as end). |
| 3. Hourly Demand Profile | Build a table of trip counts by hour of day × rider type (member/casual), separately for weekdays and weekends. Identify the peak hour for each of the four combinations. | Use pivot() on member_casual; filter or group on is_weekend. |
| 4. Route Ranking | Find the Top 20 station-to-station routes overall, and for each of the 50 busiest start stations, its Top 3 destination stations. | Implement Spark Window Functions (row_number() over a window partitioned by start_station_id, ordered by count). |
| 5. Electric vs. Classic Comparison | For each rideable_type and rider segment, compute trip count, mean and median duration, mean distance, and the 90th percentile of duration. | Use percentile_approx / approxQuantile; present the result as one comparison table. |
| 6. Batch Result Storage | Store all result tables (Net-Flow, Demand Profile, Routes, Bike-Type Comparison) back to HDFS. | Use DataFrame.write.parquet(...); one folder per table. Also export small CSV copies for the report. |

II. Part B: Stream Processing Layer (Real-Time Station Monitoring)

This layer replays one week of your choice (any Monday–Sunday within January–July 2025; state which week in your report) as a live event stream through Kafka and processes it with Apache Flink using event time (not processing time).

Tools & Technologies

Ingestion: Apache Kafka

Processing: Apache Flink (PyFlink or Java/Scala DataStream API; Flink SQL is allowed for Task 2 only)

Stream Layer Tasks (Mandatory Deliverables)

| Task | Objective | Key Implementation Focus |
| --- | --- | --- |
| 1. Event Replay Producer | Write a Kafka Producer that splits every trip into two events — TRIP_START (at started_at, start station) and TRIP_END (at ended_at, end station) — and sends them in timestamp order to the topic bike_events. Support a speed-up factor (e.g. 1 hour of data replayed per 1 minute). | Python script producing JSON messages with ride_id, event_type, station_id, event_time, rideable_type, member_casual. Use station_id as the Kafka message key. |
| 2. Sliding-Window Station Demand | Compute, for every station, the number of departures in a 15-minute sliding window that advances every 5 minutes, and output the Top 5 busiest stations for each window. | Event-time processing with a WatermarkStrategy (bounded out-of-orderness, e.g. 30 s), keyed stream, and a SlidingEventTimeWindows assigner. |
| 3. “Running Empty” Alert | For each station, track a running net flow over the last 30 minutes (arrivals − departures). Fire a DRAIN ALERT when the net flow falls below −10. Do not fire the same alert again for that station until its net flow has recovered to at least 0. | Stateful KeyedProcessFunction with ValueState/ListState; the “do not repeat” rule must be implemented with state. |
| 4. Overdue-Trip Detection | When a TRIP_START arrives, register a timer. If the matching TRIP_END for the same ride_id has not arrived within 120 minutes, emit an OVERDUE TRIP alert. | Key by ride_id; use event-time timers (registerEventTimeTimer) and clear state when the end event arrives. |
| 5. Stream Result Storage | Write the window results (Task 2) and all alerts (Tasks 3–4) out of Flink. | Use a Kafka sink (topics station_demand and bike_alerts) or a file/database sink. A Print sink alone is not sufficient. |

III. Part C: Batch–Stream Reconciliation

A real pipeline must be trustworthy. Choose one full day inside your replay week and show that the two layers agree:

Total departures per station for that day computed by Spark vs. the sum of the corresponding Flink window outputs (tumbling-equivalent: use every third sliding window, or add a temporary 24-hour tumbling window).

Report the number of stations that match exactly and explain any differences (late events beyond the watermark, trips that cross midnight, removed invalid rows, etc.).

Include a short table with the 10 busiest stations of that day showing both numbers side by side.

IV. Results Fingerprint (Required)

Your report must start with this table filled in from your own run.

| Metric | Your value |
| --- | --- |
| Raw bytes loaded into HDFS (must be ≤ 5 GB) |  |
| Raw rows loaded |  |
| Rows remaining after cleaning (Task A1) |  |
| Number of distinct start stations |  |
| ID of the #1 “drain” station (Task A2) |  |
| Busiest route (start → end) and its trip count (Task A4) |  |
| 90th-percentile duration, electric bikes, members (Task A5) |  |
| Replay week chosen, and number of events sent to Kafka (Task B1) |  |
| Total DRAIN ALERTs fired (Task B3) |  |
| Total OVERDUE TRIP alerts fired (Task B4) |  |
| Reconciliation day chosen, and % of stations matching exactly (Part C) |  |

V. Assignment Delivery Requirements

The final submission is a single ZIP file containing all of the following:

Deployment Document: step-by-step instructions to deploy every component (HDFS, Spark, Kafka, Flink), including the resource-manager choice (YARN or Standalone) with justification, and screenshots of the running cluster UIs.

Programs Implemented: the Spark program (Batch Analytics), the Kafka Producer script (Event Replay), the Flink program(s) (Stream Analytics), and the reconciliation script/notebook. Code must be commented and runnable with the instructions in the deployment document.

Actual Reports Generated: the Results Fingerprint table, output tables/CSVs from the batch layer, and logs or sink output showing windows and alerts from the stream layer.

Unified Presentation: one presentation covering the full data flow, architecture diagram, key insights from the January–July 2025 data and your replay week, and the reconciliation result.

Contribution Statement: one paragraph per team member stating which components they built. Every member must be able to explain and modify any part of the code during the live demo.

Live Demo

Each team will run the pipeline live. The instructor may ask you to change a parameter on the spot (e.g. a window size, a threshold, or a date) and re-run the relevant job, so make sure your parameters are configurable rather than hard-coded.
