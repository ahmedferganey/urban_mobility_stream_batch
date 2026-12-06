from datetime import datetime, time, timedelta, timezone
from zoneinfo import ZoneInfo

NY = ZoneInfo("America/New_York")


def instant(value):
    wall = datetime.fromisoformat(value)
    if wall.tzinfo:
        return wall.astimezone(timezone.utc)
    candidates = set()
    for fold in (0, 1):
        utc = wall.replace(tzinfo=NY, fold=fold).astimezone(timezone.utc)
        if utc.astimezone(NY).replace(tzinfo=None) == wall:
            candidates.add(utc)
    if len(candidates) != 1:
        raise ValueError(
            "ambiguous local timestamp" if candidates else "nonexistent local timestamp"
        )
    return candidates.pop()


def day_bounds(day):
    return tuple(
        datetime.combine(d, time.min, NY).astimezone(timezone.utc)
        for d in (day, day + timedelta(days=1))
    )
