import argparse
import gzip
import json
import os
import time
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from kafka import KafkaProducer
from kafka.metrics.stats import Total
from common.config import settings
from common.runs import publish, stage_attempt
from common.schemas import validate_event
from replay.broker import INPUT, SERVER, ensure, consumer, ends


def send(events, run_id, meta, speed, unpaced, root):
    with stage_attempt(root, run_id, "replay") as attempt:
        # A prior partial send may already be visible in Kafka.
        if any(
            p != attempt and (p / "sending").exists()
            for p in attempt.parent.iterdir()
            if p.is_dir()
        ):
            raise ValueError("replay already attempted; allocate a fresh run ID")
        ensure(meta.get("partitions", 1))
        c = consumer()
        start = ends(c, INPUT)
        if len(start) != meta.get("partitions", 1):
            raise ValueError("configured partition count differs from bike_events")
        producer = KafkaProducer(
            bootstrap_servers=SERVER, acks="all", enable_idempotence=True
        )
        # kafka-python 2.2 exposes a retry rate. Add a lifetime total to the same sensor.
        registry = producer._metrics
        retry_metric = registry.metric_name("record-retry-total", "producer-metrics")
        registry.sensor("record-retries").add(retry_metric, Total())
        count = spill = 0
        first = last = None
        previous = None
        clock = time.monotonic()
        from zoneinfo import ZoneInfo

        boundary = datetime.combine(
            date.fromisoformat(meta["week_start"]) + timedelta(days=7),
            datetime.min.time(),
            ZoneInfo("America/New_York"),
        ).timestamp()
        (attempt / "sending").touch()
        try:
            for e in events:
                key = e["station_id"].encode()
                validate_event(e, key)
                stamp = datetime.fromisoformat(
                    e["event_time"].replace("Z", "+00:00")
                ).timestamp()
                order = (stamp, e["event_type"] == "TRIP_END", e["ride_id"])
                if previous and previous > order:
                    raise ValueError("unordered replay input")
                previous = order
                if first is None:
                    first = stamp
                if not unpaced:
                    time.sleep(
                        max(0, (stamp - first) / speed - (time.monotonic() - clock))
                    )
                producer.send(INPUT, key=key, value=json.dumps(e).encode()).get(
                    timeout=60
                )
                count += 1
                last = stamp
                spill += stamp >= boundary
            producer.flush()
            if count != 2 * meta["selected_trips"]:
                raise ValueError("acknowledged count does not match cohort")
            stop = ends(c, INPUT)
            retries = (
                producer.metrics().get("producer-metrics", {}).get("record-retry-total")
            )
            return publish(
                root,
                run_id,
                "replay",
                dict(
                    meta,
                    completed_at=datetime.now(timezone.utc).isoformat(),
                    revision=os.environ["BATCH_REVISION"],
                    settings=dict(speedup=speed, unpaced=unpaced),
                    checksums=meta.get("checksums", {}),
                    acknowledged=count,
                    start=start,
                    stop=stop,
                    spillover_events=spill,
                    timezone="America/New_York",
                    week_end_exclusive=(
                        date.fromisoformat(meta["week_start"]) + timedelta(days=7)
                    ).isoformat(),
                    first_event_epoch=first,
                    last_event_epoch=last,
                    retries=retries,
                ),
            )
        finally:
            producer.close()
            c.close()


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--run-id", required=True)
    p.add_argument("--batch-run-id", required=True)
    p.add_argument("--week-start")
    p.add_argument("--partitions", type=int)
    p.add_argument("--speedup", type=float)
    p.add_argument("--unpaced", action="store_true")
    a = p.parse_args()
    overrides = {"replay.speedup": a.speedup} if a.speedup is not None else {}
    if a.partitions is not None:
        overrides["replay.partitions"] = a.partitions
    config = settings(overrides)
    cache = Path("/cache/replay") / a.run_id
    meta = json.loads((cache / "export.json").read_text())
    if meta["batch_run_id"] != a.batch_run_id or meta["week_start"] != (
        a.week_start or config["replay"]["week_start"]
    ):
        raise ValueError("export identity mismatch")
    meta["partitions"] = config["replay"]["partitions"]
    with gzip.open(cache / "events.gz", "rt") as f:
        print(
            send(
                map(json.loads, f),
                a.run_id,
                meta,
                config["replay"]["speedup"],
                a.unpaced,
                Path("/evidence"),
            )
        )


if __name__ == "__main__":
    main()
