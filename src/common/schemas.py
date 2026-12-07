import json


def identity(record, kind):
    fields = {
        "event": ("ride_id", "event_type"),
        "window": ("pass_id", "station_id", "window_start", "window_end"),
        "alert": ("pass_id", "alert_id"),
    }
    if record.get("schema_version") != 1 or kind not in fields:
        raise ValueError("unsupported schema")
    keys = ("run_id",) + fields[kind]
    if any(not isinstance(record.get(k), str) or not record[k].strip() for k in keys):
        raise ValueError("missing identity field")
    if kind == "event" and record["event_type"] not in {"TRIP_START", "TRIP_END"}:
        raise ValueError("unknown event type")
    return (kind,) + tuple(record[k] for k in keys)


def unique(items):
    seen = {}
    for key, payload in items:
        if key in seen:
            if seen[key] != payload:
                raise ValueError("conflicting duplicate")
        else:
            seen[key] = payload
            yield payload


def validate_event(record, station_key):
    """Check a v1 replay message against its Kafka key and return its logical identity."""
    from datetime import datetime, timedelta

    key = identity(record, "event")
    for field in ("station_id", "rideable_type", "member_casual", "event_time"):
        if not isinstance(record.get(field), str) or not record[field].strip():
            raise ValueError(f"missing {field}")
    if station_key != record["station_id"].encode("utf-8"):
        raise ValueError("Kafka key disagrees with event station")
    if record.get("event_id") != f"{record['ride_id']}:{record['event_type']}":
        raise ValueError("event ID disagrees with ride and type")
    stamp = datetime.fromisoformat(record["event_time"].replace("Z", "+00:00"))
    if stamp.utcoffset() != timedelta(0):
        raise ValueError("event_time must specify UTC")
    return key


def output_key(topic, value):
    if topic == "bike_errors":
        parts = ("error", value["run_id"], value["pass_id"], value["partition"], value["offset"])
    else:
        parts = identity(value, "alert" if topic == "bike_alerts" else "window")
    return json.dumps(parts, separators=(",", ":"))
