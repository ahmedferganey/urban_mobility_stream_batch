"""Kafka side of the Phase 4 integration fixture. Executed in the jobs image."""

import json
import sys
from pathlib import Path
from kafka import KafkaProducer
from replay.readback import results
from replay.broker import SERVER, INPUT, OUTPUTS, consumer, ends, read
from common.runs import publish

sys.path.insert(0, "/workspace/tests/fixtures/stream")
from events import groups, event


def main(action, run, *args):
    root = Path("/evidence") / run
    root.mkdir(exist_ok=True)
    c = consumer()
    if action in ("before", "after", "late"):
        live = json.loads(next(root.glob("live-*.json")).read_text())
        topic = live.get("input_topic", INPUT)
        before, after = groups(run)
        records = {
            "before": before,
            "after": after,
            "late": [event(run, "late", "Q", 0, "TRIP_START")],
        }[action]
        start = ends(c, topic)
        p = KafkaProducer(bootstrap_servers=SERVER, acks="all")
        if action == "after":
            p.send(
                topic,
                partition=0,
                key=b"wrong",
                value=json.dumps(event(run, "bad", "Q", 150, "TRIP_END")).encode(),
            ).get(timeout=30)
        for e in records:
            p.send(
                topic,
                partition=0,
                key=e["station_id"].encode(),
                value=json.dumps(e).encode(),
            ).get(timeout=30)
        p.close()
        stop = ends(c, topic)
        path = root / (action + "-offsets.json")
        path.write_text(
            json.dumps(
                dict(start=start, stop=stop, records=len(records) + (action == "after"))
            )
        )
        if action == "after":
            batch = json.loads((root.parent / "fixture-batch/batch.json").read_text())
            publish(
                root.parent,
                run,
                "replay",
                dict(
                    batch_run_id="fixture-batch",
                    dataset="fault-injection",
                    input_topic=topic,
                    revision=batch["revision"],
                    settings={},
                    checksums={},
                    start=json.loads((root / "before-offsets.json").read_text())[
                        "start"
                    ],
                    stop=stop,
                ),
            )
    elif action == "capture":
        manifest = json.loads(next(root.glob("live-*.json")).read_text())
        target = root / manifest["pass_id"]
        target.mkdir(exist_ok=True)
        for topic in OUTPUTS:
            stop = ends(c, topic)
            data = results(c, topic, manifest, stop)
            (target / (topic + ".jsonl")).write_text(
                "".join(json.dumps(value) + "\n" for value in data)
            )
    elif action == "paired":
        manifest = json.loads((root / "replay.json").read_text())
        records = list(read(c, INPUT, manifest["start"], manifest["stop"]))
        from test_replay import check

        check(records, manifest)
        (root / "acknowledged.json").write_text(json.dumps(records, indent=2))
    c.close()


if __name__ == "__main__":
    main(*sys.argv[1:])
