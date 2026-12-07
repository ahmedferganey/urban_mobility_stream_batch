import base64
import json
import sys
from pyflink.common import Types, Configuration
from pyflink.datastream import StreamExecutionEnvironment
from pyflink.common.restart_strategy import RestartStrategies
from pyflink.table import StreamTableEnvironment
from stream.source import validated
from stream.demand import windows
from stream.drain import Drain
from stream.overdue import Overdue
from stream.sinks import attach


def main(plan):
    cfg = plan["settings"]
    options = Configuration()
    options.set_string("python.execution-mode", "process")
    options.set_string("execution.runtime-mode", "STREAMING")
    env = StreamExecutionEnvironment.get_execution_environment(options)
    env.set_parallelism(1)
    env.enable_checkpointing(cfg["checkpoint_interval_ms"])
    env.set_restart_strategy(RestartStrategies.fixed_delay_restart(10, 10000))
    table = StreamTableEnvironment.create(env)
    incoming = validated(table, plan)
    errors = incoming.filter(lambda r: r.get("topic") == "bike_errors")
    events = incoming.filter(lambda r: "us" in r)
    drains = (
        events.key_by(lambda r: r["station_id"], key_type=Types.STRING())
        .process(Drain(cfg))
        .uid("station-drain")
    )
    overdue = (
        events.key_by(lambda r: r["ride_id"], key_type=Types.STRING())
        .process(Overdue(cfg["overdue_minutes"]))
        .uid("ride-deadlines")
    )
    attach(table, windows(events, cfg).union(drains, overdue, errors), plan)
    client = env.execute_async(plan["pass_id"])
    print("Job has been submitted with JobID", client.get_job_id(), flush=True)
    if plan["mode"] == "bounded":
        client.get_job_execution_result().result()


if __name__ == "__main__":
    main(json.loads(base64.b64decode(sys.argv[1])))
