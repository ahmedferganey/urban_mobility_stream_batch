"""Kafka offset manifests and verified export of one stream pass."""

import argparse
import base64
import json
import os
import time
from datetime import datetime, timezone
from urllib.request import urlopen
from pathlib import Path
from uuid import uuid4
from replay.readback import results
from common.config import settings
from common.runs import publish, stage_attempt
from replay.broker import ensure, consumer, ends, read, validate_bounds, INPUT, OUTPUTS

ROOT = Path("/evidence")


def prepare(a):
    batch = json.loads((ROOT / a.batch_run_id / "batch.json").read_text())
    config = settings(
        {
            f"stream.{k}": v
            for k, v in vars(a).items()
            if k in settings()["stream"] and v is not None
        }
    )
    with stage_attempt(ROOT, a.run_id, a.mode + "-prepare") as attempt:
        topic = INPUT
        if a.fixture_partitions:
            if a.dataset != "fault-injection" or a.fixture_partitions < 1:
                raise ValueError(
                    "isolated fixture partitions require a fault-injection run"
                )
            topic = INPUT + "-" + a.run_id
        ensure(a.fixture_partitions or settings()["replay"]["partitions"], topic)
        c = consumer()
        try:
            if a.mode == "bounded":
                replay = json.loads((ROOT / a.run_id / "replay.json").read_text())
                if replay["batch_run_id"] != a.batch_run_id:
                    raise ValueError("source batch mismatch")
                start, stop = replay["start"], replay["stop"]
                topic = replay.get("input_topic", INPUT)
                validate_bounds(c, topic, start, stop)
            else:
                start, stop = ends(c, topic), {}
            plan = dict(
                run_id=a.run_id,
                batch_run_id=a.batch_run_id,
                dataset=replay["dataset"]
                if a.mode == "bounded"
                else (a.dataset or batch["dataset"]),
                revision=os.environ["BATCH_REVISION"],
                checksums=batch["checksums"],
                mode=a.mode,
                input_topic=topic,
                pass_id=a.mode + "-" + uuid4().hex,
                start=start,
                stop=stop,
                settings=config["stream"],
                output_start={t: ends(c, t) for t in OUTPUTS},
            )
            (attempt / "plan.json").write_text(json.dumps(plan))
            print(base64.b64encode(json.dumps(plan).encode()).decode())
        finally:
            c.close()


def finish(a):
    plan = json.loads(base64.b64decode(a.plan))
    with stage_attempt(ROOT, plan["run_id"], plan["mode"] + "-finish") as attempt:
        if plan["mode"] == "live":
            deadline = time.monotonic() + 180
            while time.monotonic() < deadline:
                with urlopen(
                    "http://flink-jobmanager:8081/jobs/" + a.job_id, timeout=10
                ) as response:
                    state = json.load(response)
                if all(v["status"] == "RUNNING" for v in state["vertices"]):
                    break
                if state["state"] in ("FAILED", "CANCELED", "FINISHED"):
                    raise RuntimeError(
                        "live job terminated before readiness: " + state["state"]
                    )
                time.sleep(1)
            else:
                raise TimeoutError("live job readiness")
        if plan["mode"] == "bounded":
            c = consumer()
            try:
                plan["output_stop"] = {t: ends(c, t) for t in OUTPUTS}
                own = foreign = malformed = 0
                for record in read(
                    c,
                    plan.get("input_topic", INPUT),
                    plan["start"],
                    plan["stop"],
                    raw=True,
                ):
                    try:
                        event = json.loads(record.value)
                        if not isinstance(event, dict):
                            raise ValueError("object required")
                        if event.get("run_id") == plan["run_id"]:
                            own += 1
                        else:
                            foreign += 1
                    except (ValueError, TypeError):
                        malformed += 1
                plan["input_readback"] = dict(
                    selected=own, foreign=foreign, malformed=malformed
                )
                counts = {}
                export = ROOT / plan["run_id"] / plan["pass_id"]
                export.mkdir()
                for topic in OUTPUTS:
                    counts[topic] = 0
                    with (export / (topic + ".jsonl")).open("w") as f:
                        for value in results(c, topic, plan, plan["output_stop"][topic]):
                            f.write(json.dumps(value, sort_keys=True) + "\n")
                            counts[topic] += 1
                plan.update(
                    completed_at=datetime.now(timezone.utc).isoformat(),
                    counts=counts,
                    exports=str(export.relative_to(ROOT / plan["run_id"])),
                )
            finally:
                c.close()
        plan.update(
            job_id=a.job_id,
            status="FINISHED" if plan["mode"] == "bounded" else "RUNNING",
        )
        path = publish(ROOT, plan["run_id"], plan["pass_id"], plan)
        print(path)


def main():
    p = argparse.ArgumentParser()
    sub = p.add_subparsers(dest="command", required=True)
    prep = sub.add_parser("prepare")
    for key in ("run-id", "batch-run-id", "mode"):
        prep.add_argument(
            "--" + key,
            required=True,
            choices=("live", "bounded") if key == "mode" else None,
        )
    prep.add_argument("--fixture-partitions", type=int)
    prep.add_argument("--dataset", choices=("fault-injection", "fixture"))
    for key in settings()["stream"]:
        prep.add_argument("--" + key.replace("_", "-"), type=int)
    end = sub.add_parser("finish")
    end.add_argument("plan")
    end.add_argument("job_id")
    a = p.parse_args()
    (prepare if a.command == "prepare" else finish)(a)


if __name__ == "__main__":
    main()
