import json
from datetime import datetime, timezone
from pyflink.common import Types
from pyflink.datastream import KeyedProcessFunction
from pyflink.datastream.state import MapStateDescriptor
from common.schemas import validate_event


def micros(value):
    t = datetime.fromisoformat(value.replace("Z", "+00:00")) - datetime(
        1970, 1, 1, tzinfo=timezone.utc
    )
    return (t.days * 86400 + t.seconds) * 1000000 + t.microseconds


def utc(us):
    from datetime import timedelta

    return (
        (datetime(1970, 1, 1, tzinfo=timezone.utc) + timedelta(microseconds=us))
        .isoformat(timespec="microseconds")
        .replace("+00:00", "Z")
    )


def offsets(bounds):
    return ";".join(f"partition:{int(p)},offset:{int(n)}" for p, n in bounds.items())


def source(table, plan):
    bounded = ""
    if plan["mode"] == "bounded":
        bounded = f", 'scan.bounded.mode'='specific-offsets','scan.bounded.specific-offsets'='{offsets(plan['stop'])}'"
    # Kafka computes watermarks per partition and drops idle partitions from the minimum.
    payload = "DECODE(v, 'UTF-8')"
    instant = f"JSON_VALUE({payload}, '$.event_time' NULL ON ERROR)"
    timestamp = f"TRY_CAST(REPLACE(REPLACE(REPLACE({instant}, 'T', ' '), 'Z', ''), '+00:00', '') AS TIMESTAMP(3))"
    table.execute_sql(f"""CREATE TEMPORARY TABLE input_records (
       k BYTES, v BYTES, p INT METADATA FROM 'partition' VIRTUAL,
       o BIGINT METADATA FROM 'offset' VIRTUAL,
       event_clock AS COALESCE(CASE WHEN JSON_VALUE({payload}, '$.run_id')='{plan["run_id"]}'
          AND JSON_VALUE({payload}, '$.station_id')=DECODE(k,'UTF-8')
          THEN {timestamp} END, TIMESTAMP '1970-01-01 00:00:00'),
       WATERMARK FOR event_clock AS event_clock - INTERVAL '{int(plan["settings"]["watermark_seconds"])}' SECOND
    ) WITH ('connector'='kafka','topic'='{plan.get("input_topic", "bike_events")}','properties.bootstrap.servers'='kafka:9092',
      'scan.watermark.idle-timeout'='10 s','properties.group.id'='{plan["pass_id"]}','key.format'='raw','key.fields'='k',
      'value.format'='raw','value.fields-include'='EXCEPT_KEY',
      'scan.startup.mode'='specific-offsets','scan.startup.specific-offsets'='{offsets(plan["start"])}'{bounded})""")
    return table.to_data_stream(table.from_path("input_records"))


def decode(row, run_id):
    error = None
    e = {}
    try:
        value = json.loads(bytes(row[1]))
        if not isinstance(value, dict):
            raise ValueError("expected JSON object")
        if value.get("run_id") not in (None, run_id):
            return
        e = value
        validate_event(e, bytes(row[0] or b""))
        stamp = micros(e["event_time"])
    except (TypeError, ValueError, OverflowError) as exc:
        error = str(exc)
        stamp = 0
    yield dict(
        event=e,
        us=stamp,
        partition=row[2],
        offset=row[3],
        source_key=bytes(row[0] or b"").hex(),
        error=error,
    )


class Validate(KeyedProcessFunction):
    def open(self, ctx):
        self.events = ctx.get_map_state(
            MapStateDescriptor("seen", Types.STRING(), Types.STRING())
        )

    def process_element(self, row, ctx):
        e = row["event"]
        wm = ctx.timer_service().current_watermark()
        error = row["error"]
        if not error and row["us"] // 1000 <= wm:
            error = "late"
        if not error:
            encoded = json.dumps(e, sort_keys=True)
            prev = self.events.get(e["event_type"])
            if prev == encoded:
                return
            if prev is not None:
                error = "conflicting duplicate"
            else:
                self.events.put(e["event_type"], encoded)
                ctx.timer_service().register_event_time_timer(
                    row["us"] // 1000 + 86400001
                )
        if error:
            yield dict(
                topic="bike_errors",
                stage="ingress",
                source_key_hex=row["source_key"],
                partition=row["partition"],
                offset=row["offset"],
                reason=error,
                watermark=wm,
                event_id=e.get("event_id"),
            )
        else:
            yield dict(e, us=row["us"])

    def on_timer(self, ts, ctx):
        self.events.clear()
        return []


def validated(table, plan):
    rows = (
        source(table, plan).flat_map(lambda r: decode(r, plan["run_id"])).uid("decode")
    )
    return (
        rows.key_by(
            lambda r: str(r["event"].get("ride_id", "")), key_type=Types.STRING()
        )
        .process(Validate())
        .uid("validate-and-deduplicate")
    )
