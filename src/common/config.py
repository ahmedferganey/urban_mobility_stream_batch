import math
import yaml
import os
from datetime import date, timedelta
from pathlib import Path
from .time import day_bounds

PROJECT_FILE = Path(__file__).resolve().parents[2] / "config/project.yaml"

DEFAULTS = {
    "replay": {"week_start": "2025-07-07", "speedup": 60.0, "partitions": 1},
    "time": {"source_timezone": "America/New_York"},
    "reconciliation": {"local_date": "2025-07-08"},
    "stream": {
        "watermark_seconds": 30,
        "demand_window_minutes": 15,
        "demand_slide_minutes": 5,
        "netflow_window_minutes": 30,
        "drain_threshold": -10,
        "recovery_threshold": 0,
        "overdue_minutes": 120,
        "checkpoint_interval_ms": 10000,
    },
    "dataset": {"max_raw_bytes": 5000000000},
}


def settings(overrides=None, env=None, path=None):
    """Resolve dotted CLI keys over environment, file and project defaults."""
    defaults = {name: dict(section) for name, section in DEFAULTS.items()}
    source = Path(path) if path is not None else PROJECT_FILE
    custom = (
        yaml.safe_load(source.read_text())
        if path is not None or source.exists()
        else {}
    )
    if not isinstance(custom, dict) or any(
        name not in defaults or not isinstance(section, dict)
        for name, section in custom.items()
    ):
        raise ValueError("expected configuration sections")
    env = os.environ if env is None else env
    overrides = overrides or {}
    known = {f"{s}.{k}" for s, section in defaults.items() for k in section}
    if (
        set(overrides) | {f"{s}.{k}" for s, section in custom.items() for k in section}
    ) - known:
        raise ValueError("unknown configuration key")
    for s, section in defaults.items():
        for k, default in section.items():
            raw = overrides.get(
                f"{s}.{k}",
                env.get(f"BIKE_{s}_{k}".upper(), custom.get(s, {}).get(k, default)),
            )
            if isinstance(raw, bool) or (
                type(default) is int and isinstance(raw, float)
            ):
                raise ValueError(f"invalid numeric value for {s}.{k}")
            section[k] = type(default)(raw)
    week = date.fromisoformat(defaults["replay"]["week_start"])
    day = date.fromisoformat(defaults["reconciliation"]["local_date"])
    end = week + timedelta(days=7)
    if (
        week.weekday()
        or week < date(2025, 1, 1)
        or end > date(2025, 8, 1)
        or not week <= day < end
    ):
        raise ValueError("invalid replay week or reconciliation day")
    stream = defaults["stream"]
    for key in (
        "demand_window_minutes",
        "demand_slide_minutes",
        "netflow_window_minutes",
        "overdue_minutes",
        "checkpoint_interval_ms",
    ):
        if stream[key] <= 0:
            raise ValueError(key)
    a, b = day_bounds(day)
    window, slide = stream["demand_window_minutes"], stream["demand_slide_minutes"]
    if (
        window % slide
        or (b - a).total_seconds() % (60 * window)
        or a.timestamp() % (60 * slide)
    ):
        raise ValueError("windows cannot tile local day")
    if (
        stream["watermark_seconds"] < 0
        or stream["drain_threshold"] >= stream["recovery_threshold"]
    ):
        raise ValueError("invalid watermark or thresholds")
    speed = defaults["replay"]["speedup"]
    if not math.isfinite(speed) or speed <= 0 or defaults["replay"]["partitions"] < 1:
        raise ValueError("invalid replay parameters")
    if (
        defaults["time"]["source_timezone"] != "America/New_York"
        or not 0 < defaults["dataset"]["max_raw_bytes"] <= 5000000000
    ):
        raise ValueError("invalid dataset constraints")
    return defaults
