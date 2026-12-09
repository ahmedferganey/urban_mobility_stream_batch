"""Publish a bounded fixture in two groups, separated by a real Flink watermark."""

import json
import os
import sys
from pathlib import Path

from kafka import KafkaProducer
from common.runs import publish
from replay.broker import INPUT, SERVER, consumer, ends, read

root = Path("/evidence")
source, run, action = sys.argv[1:]
original = json.loads((root / source / "replay.json").read_text())
assert original["dataset"] == "fixture"
topic = INPUT + "-" + run
c = consumer()
records = read(c, INPUT, original["start"], original["stop"])
events = [row["value"] for row in records if row["value"]["run_id"] == source]
events.sort(key=lambda e: e["ride_id"] == "F0")
assert len(events) == original["acknowledged"] == 42
assert [e["event_id"] for e in events[-2:]] == ["F0:TRIP_START", "F0:TRIP_END"]
assert ends(c, topic) == {"0": 0 if action == "before" else 40}
producer = KafkaProducer(bootstrap_servers=SERVER, acks="all")
for event in events[:-2] if action == "before" else events[-2:]:
    event["run_id"] = run
    ack = producer.send(
        topic, key=event["station_id"].encode(), value=json.dumps(event).encode()
    ).get(timeout=30)
    if action == "after" and event["event_type"] == "TRIP_START":
        assert ack.offset == 40
        (root / run / "delayed-record.json").write_text(
            json.dumps(
                dict(partition=ack.partition, offset=ack.offset, value=event), indent=2
            )
        )
producer.close()
if action == "after":
    stop = ends(c, topic)
    assert stop == {"0": 42} and ack.offset == 41
    publish(
        root,
        run,
        "replay",
        dict(
            batch_run_id=original["batch_run_id"],
            checksums=original["checksums"],
            dataset="fault-injection",
            revision=os.environ["BATCH_REVISION"],
            settings={"fault": "hold F0 until after watermark"},
            week_start=original["week_start"],
            week_end_exclusive=original["week_end_exclusive"],
            timezone=original["timezone"],
            source_replay=source,
            input_topic=topic,
            partitions=1,
            selected_trips=len(events) // 2,
            acknowledged=len(events),
            start={"0": 0},
            stop=stop,
        ),
    )
c.close()
