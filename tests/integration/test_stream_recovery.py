"""Restart the Compose TaskManager with ten open departures and compare to a bounded control."""

import json
import subprocess
import sys
import time
import urllib.request
from pathlib import Path
from test_stream import check_outputs

API = "http://localhost:8081/jobs/"


def rest(path):
    with urllib.request.urlopen(API + path, timeout=8) as response:
        return json.load(response)


def until(check, seconds=220):
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        result = check()
        if result:
            return result
        time.sleep(2)
    raise TimeoutError(check.__name__)


def run_test(run):
    folder = Path("reports") / run

    def stream(mode):
        subprocess.run(
            [
                "scripts/stream.sh",
                "--mode",
                mode,
                "--run-id",
                run,
                "--batch-run-id",
                "fixture-batch",
                "--dataset",
                "fault-injection",
                "--fixture-partitions",
                "2",
            ],
            check=True,
        )
        return json.loads(
            max(
                folder.glob(mode + "-*.json"), key=lambda p: p.stat().st_mtime
            ).read_text()
        )

    def probe(action):
        subprocess.run(
            [
                "scripts/stream-client.sh",
                "/workspace/tests/integration/stream_probe.py",
                action,
                run,
            ],
            check=True,
        )

    live = stream("live")
    job = live["job_id"]

    def watermark_after(minute):
        from datetime import datetime, timezone

        threshold = (
            int(datetime(2025, 7, 13, 23, tzinfo=timezone.utc).timestamp() * 1000)
            + minute * 60000
        )

        def observed():
            state = rest(job)
            if state["state"] == "FAILED":
                raise RuntimeError(rest(job + "/exceptions")["root-exception"])
            for vertex in state["vertices"]:
                if "SlidingEventTimeWindows" in vertex["name"]:
                    metrics = rest(
                        job
                        + "/vertices/"
                        + vertex["id"]
                        + "/subtasks/0/metrics?get=currentInputWatermark"
                    )
                    if metrics and int(metrics[0]["value"]) > threshold:
                        return metrics

        return until(observed)

    def checkpoint():
        return rest(job + "/checkpoints")["latest"].get("completed")

    try:
        probe("before")
        first = watermark_after(6)
        seen = checkpoint()
        baseline = seen["id"] if seen else -1

        def newer():
            current = checkpoint()
            return current if current and current["id"] > baseline else None

        saved = until(newer)
        subprocess.run(
            ["docker", "compose", "restart", "flink-taskmanager"], check=True
        )

        def restored():
            if rest(job)["state"] == "FAILED":
                raise RuntimeError(rest(job + "/exceptions")["root-exception"])
            cp = rest(job + "/checkpoints")["latest"].get("restored")
            return (
                cp
                if cp and cp["id"] >= saved["id"] and rest(job)["state"] == "RUNNING"
                else None
            )

        recovered = until(restored)
        (folder / "restoration.json").write_text(
            json.dumps(
                dict(
                    before_watermark=first,
                    completed=saved,
                    restored=recovered,
                    live_job=job,
                ),
                indent=2,
            )
        )
        probe("after")
        last = watermark_after(121)
        probe("late")

        def captured():
            probe("capture")
            errors = folder / live["pass_id"] / "bike_errors.jsonl"
            return any(
                json.loads(s)["reason"] == "late"
                for s in errors.read_text().splitlines()
            )

        until(captured)
    finally:
        subprocess.run(
            [
                "docker",
                "compose",
                "exec",
                "-T",
                "flink-jobmanager",
                "flink",
                "cancel",
                job,
            ],
            check=rest(job)["state"] not in ("FAILED", "CANCELED"),
        )
    bounded = stream("bounded")
    state = rest(bounded["job_id"])
    checkpoints = rest(bounded["job_id"] + "/checkpoints")["counts"]
    assert state["state"] == "FINISHED" and checkpoints["restored"] == 0
    (folder / "control-status.json").write_text(
        json.dumps(dict(job_id=state["jid"], state=state["state"], checkpoints=checkpoints), indent=2) + "\n"
    )
    counts = check_outputs(folder, live, bounded)
    result = dict(
        before_watermark=first,
        after_watermark=last,
        completed=saved,
        restored=recovered,
        bounded_job=bounded["job_id"],
        live_job=job,
        logical_counts=counts,
    )
    (folder / "checkpoint-recovery.json").write_text(
        json.dumps(result, indent=2) + "\n"
    )


if __name__ == "__main__":
    run_test(
        sys.argv[1] if len(sys.argv) > 1 else "fixture-stream-" + str(int(time.time()))
    )
