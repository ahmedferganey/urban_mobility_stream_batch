"""Host-side Compose persistence check. Use a unique HDFS fixture per run."""

from subprocess import run
from uuid import uuid4


def hdfs(*args, **kwargs):
    return run(
        [
            "docker",
            "compose",
            "exec",
            "-T",
            "namenode",
            "hdfs",
            "dfs",
            "-fs",
            "hdfs://namenode:9000",
            *args,
        ],
        check=True,
        **kwargs,
    )


if __name__ == "__main__":
    token = uuid4().hex.encode()
    path = "/restart-" + token.decode()
    hdfs("-put", "-", path, input=token)
    checkpoint_probe = "/opt/flink/checkpoints/" + token.decode()
    run(
        [
            "docker",
            "compose",
            "exec",
            "-T",
            "flink-taskmanager",
            "tee",
            checkpoint_probe,
        ],
        input=token,
        check=True,
    )
    run(
        ["docker", "compose", "restart", "namenode", "datanode", "flink-taskmanager"],
        check=True,
    )
    run(["scripts/start.sh"], check=True)
    assert hdfs("-cat", path, capture_output=True).stdout == token
    checkpoint = run(
        [
            "docker",
            "compose",
            "exec",
            "-T",
            "flink-taskmanager",
            "cat",
            checkpoint_probe,
        ],
        capture_output=True,
        check=True,
    )
    assert checkpoint.stdout == token
