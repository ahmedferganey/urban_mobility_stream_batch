from pyflink.common import Types
from pyflink.datastream import KeyedProcessFunction
from pyflink.datastream.state import MapStateDescriptor, ValueStateDescriptor
from stream.source import utc


class Drain(KeyedProcessFunction):
    def __init__(self, cfg):
        self.span = cfg["netflow_window_minutes"] * 60000000
        self.threshold = cfg["drain_threshold"]
        self.recover = cfg["recovery_threshold"]

    def open(self, ctx):
        self.buckets = ctx.get_map_state(
            MapStateDescriptor(
                "pending-deltas", Types.LONG(), Types.PICKLED_BYTE_ARRAY()
            )
        )
        self.flow = ctx.get_state(ValueStateDescriptor("flow", Types.LONG()))
        self.suppressed = ctx.get_state(
            ValueStateDescriptor("suppressed", Types.BOOLEAN())
        )

    def process_element(self, e, ctx):
        delta = 1 if e["event_type"] == "TRIP_END" else -1
        for instant, change in ((e["us"], delta), (e["us"] + self.span, -delta)):
            tick = instant // 1000
            bucket = self.buckets.get(tick) or {}
            bucket[instant] = bucket.get(instant, 0) + change
            self.buckets.put(tick, bucket)
            ctx.timer_service().register_event_time_timer(tick)
        return []

    def on_timer(self, ts, ctx):
        flow = self.flow.value() or 0
        blocked = bool(self.suppressed.value())
        for instant, delta in sorted((self.buckets.get(ts) or {}).items()):
            flow += delta
            if not blocked and flow < self.threshold:
                station = ctx.get_current_key()
                yield dict(
                    topic="bike_alerts",
                    alert_type="DRAIN_ALERT",
                    alert_id=f"drain:{station}:{instant}",
                    station_id=station,
                    event_time=utc(instant),
                    interval_start=utc(instant - self.span),
                    interval_end=utc(instant),
                    net_flow=flow,
                    threshold=self.threshold,
                )
                blocked = True
            elif flow >= self.recover:
                blocked = False
        self.buckets.remove(ts)
        self.flow.update(flow)
        self.suppressed.update(blocked)
