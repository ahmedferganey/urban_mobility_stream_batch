import json
import time
from kafka import KafkaConsumer, KafkaAdminClient, TopicPartition
from kafka.admin import NewTopic
from kafka.errors import TopicAlreadyExistsError

SERVER = "kafka:9092"
INPUT = "bike_events"
OUTPUTS = ("station_demand", "station_demand_top5", "bike_alerts", "bike_errors")


def ensure(partitions=1, input_topic=INPUT):
    admin = KafkaAdminClient(bootstrap_servers=SERVER)
    try:
        for topic in (input_topic, *OUTPUTS):
            try:
                admin.create_topics(
                    [NewTopic(topic, partitions if topic == input_topic else 1, 1)]
                )
            except TopicAlreadyExistsError:
                pass
    finally:
        admin.close()


def consumer():
    return KafkaConsumer(
        bootstrap_servers=SERVER,
        enable_auto_commit=False,
        group_id=None,
        request_timeout_ms=30000,
        auto_offset_reset="none",
    )


def ends(c, topic):
    numbers = c.partitions_for_topic(topic)
    if not numbers:
        raise ValueError(f"topic unavailable: {topic}")
    return {
        str(tp.partition): n
        for tp, n in c.end_offsets([TopicPartition(topic, p) for p in numbers]).items()
    }


def validate_bounds(c, topic, start, stop):
    partitions = [TopicPartition(topic, int(p)) for p in start]
    earliest = c.beginning_offsets(partitions)
    latest = c.end_offsets(partitions)
    if set(start) != set(stop) or any(
        not earliest[p]
        <= start[str(p.partition)]
        <= stop[str(p.partition)]
        <= latest[p]
        for p in partitions
    ):
        raise ValueError(f"requested offsets unavailable for {topic}")


def read(c, topic, start, stop, raw=False):
    validate_bounds(c, topic, start, stop)
    observed = dict(start)
    tps = [TopicPartition(topic, int(p)) for p in start]
    c.assign(tps)
    for tp in tps:
        c.seek(tp, start[str(tp.partition)])
    last = time.monotonic()
    while any(c.position(tp) < stop[str(tp.partition)] for tp in tps):
        batch = c.poll(timeout_ms=1000)
        if not batch and time.monotonic() - last > 60:
            raise TimeoutError(f"incomplete readback of {topic}")
        for tp, records in batch.items():
            last = time.monotonic()
            for record in records:
                if record.offset < stop[str(tp.partition)]:
                    index = str(tp.partition)
                    if observed[index] != record.offset:
                        raise ValueError(f"offset gap in {topic}/{index}")
                    observed[index] += 1
                    if raw:
                        yield record
                        continue
                    yield dict(
                        partition=tp.partition,
                        offset=record.offset,
                        key=record.key.decode() if record.key else None,
                        value=json.loads(record.value),
                    )
    if observed != stop:
        raise ValueError(f"incomplete offset range for {topic}")
