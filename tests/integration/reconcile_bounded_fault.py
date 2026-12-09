"""Exercise the production bounded graph, withholding its final input until event time advances."""

import base64
import json
import subprocess
import sys
import time
from pathlib import Path
from urllib.request import urlopen


def state(path):
    with urlopen("http://localhost:8081/" + path, timeout=10) as response:
        return json.load(response)


def main(source, run, batch):
    client = ["scripts/stream-client.sh"]
    probe = client + ["/workspace/tests/integration/reconcile_late.py", source, run]
    # Snapshot an empty isolated topic with the production planner. Only this fixture
    # reserves a known future stop offset; completion still requires all 42 records.
    encoded = subprocess.check_output(
        client
        + [
            "-m",
            "stream.control",
            "prepare",
            "--mode",
            "live",
            "--run-id",
            run,
            "--batch-run-id",
            batch,
            "--dataset",
            "fault-injection",
            "--fixture-partitions",
            "1",
        ]
    )
    plan = json.loads(base64.b64decode(encoded))
    assert plan["start"] == {"0": 0}
    plan.update(
        mode="bounded",
        pass_id=plan["pass_id"].replace("live-", "bounded-", 1),
        stop={"0": 42},
    )
    encoded = base64.b64encode(json.dumps(plan).encode()).decode()
    subprocess.run(probe + ["before"], check=True)
    flink = ["docker", "compose", "exec", "-T", "flink-jobmanager", "flink"]
    process = subprocess.Popen(
        flink
        + [
            "run",
            "-m",
            "flink-jobmanager:8081",
            "-pyfs",
            "/workspace/src",
            "-py",
            "/workspace/src/stream/job.py",
            encoded,
        ]
    )
    job = None
    try:
        deadline = time.monotonic() + 360
        while time.monotonic() < deadline:
            if process.poll() is not None:
                raise RuntimeError("bounded job exited before the held record")
            if not job:
                job = next(
                    (
                        j["jid"]
                        for j in state("jobs/overview")["jobs"]
                        if j["name"] == plan["pass_id"]
                    ),
                    None,
                )
            if job:
                vertices = state("jobs/" + job)["vertices"]
                vertex = next(
                    v for v in vertices if "SlidingEventTimeWindows" in v["name"]
                )
                metrics = state(
                    "jobs/"
                    + job
                    + "/vertices/"
                    + vertex["id"]
                    + "/subtasks/0/metrics?get=currentInputWatermark"
                )
                if metrics and int(metrics[0]["value"]) > 1751976900000:
                    break
            time.sleep(2)
        else:
            raise TimeoutError("watermark did not close the 12:15 UTC window")
        (Path("reports") / run / "watermark-before-release.json").write_text(
            json.dumps(dict(job_id=job, metrics=metrics), indent=2)
        )
        subprocess.run(probe + ["after"], check=True)
        if process.wait(timeout=240):
            raise RuntimeError("bounded job failed")
        subprocess.run(
            client + ["-m", "stream.control", "finish", encoded, job], check=True
        )
    finally:
        if process.poll() is None:
            if job:
                subprocess.run(flink + ["cancel", job], check=False)
            process.terminate()
            process.wait()


if __name__ == "__main__":
    main(*sys.argv[1:])
