from pyflink.common import Time, Types
from pyflink.datastream import (
    AggregateFunction,
    ProcessWindowFunction,
    KeyedProcessFunction,
)
from pyflink.datastream.window import SlidingEventTimeWindows
from pyflink.datastream.state import ValueStateDescriptor
from stream.source import utc


class Count(AggregateFunction):
    def create_accumulator(self):
        return 0

    def add(self, value, acc):
        return acc + 1

    def get_result(self, acc):
        return acc

    def merge(self, a, b):
        return a + b


class StationWindow(ProcessWindowFunction):
    def process(self, key, ctx, values):
        w = ctx.window()
        yield dict(
            topic="station_demand",
            station_id=key,
            departures=next(iter(values)),
            end_ms=w.end,
            window_start=utc(w.start * 1000),
            window_end=utc(w.end * 1000),
        )


class Rank(KeyedProcessFunction):
    def open(self, ctx):
        self.top = ctx.get_state(
            ValueStateDescriptor("top-five", Types.PICKLED_BYTE_ARRAY())
        )

    def process_element(self, row, ctx):
        rows = (self.top.value() or []) + [row]
        self.top.update(
            sorted(rows, key=lambda x: (-x["departures"], x["station_id"]))[:5]
        )
        ctx.timer_service().register_event_time_timer(row["end_ms"])
        return []

    def on_timer(self, ts, ctx):
        for rank, row in enumerate(self.top.value() or [], 1):
            yield dict(row, topic="station_demand_top5", rank=rank)
        self.top.clear()


def windows(events, cfg):
    counts = (
        events.filter(lambda e: e["event_type"] == "TRIP_START")
        .key_by(lambda e: e["station_id"], key_type=Types.STRING())
        .window(
            SlidingEventTimeWindows.of(
                Time.minutes(cfg["demand_window_minutes"]),
                Time.minutes(cfg["demand_slide_minutes"]),
            )
        )
        .aggregate(Count(), window_function=StationWindow())
        .uid("departure-windows")
    )
    top = (
        counts.key_by(lambda r: r["end_ms"], key_type=Types.LONG())
        .process(Rank())
        .uid("rank-final-windows")
    )
    return counts.union(top)
