"""Verify keyed records inside one pass's Kafka output offsets."""
from common.schemas import output_key, unique
from replay.broker import read


def results(c, topic, plan, stop):
    def keyed():
        for message in read(c, topic, plan["output_start"][topic], stop):
            value = message["value"]
            if (value.get("run_id"), value.get("pass_id")) != (plan["run_id"], plan["pass_id"]):
                continue
            if output_key(topic, value) != message["key"]:
                raise ValueError("Kafka output key disagrees with logical identity")
            yield message["key"], value
    yield from unique(keyed())
