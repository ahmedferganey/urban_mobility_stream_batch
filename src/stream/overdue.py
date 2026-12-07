from pyflink.common import Types
from pyflink.datastream import KeyedProcessFunction
from pyflink.datastream.state import ValueStateDescriptor
from stream.source import utc


class Overdue(KeyedProcessFunction):
    def __init__(self, minutes):
        self.span = minutes * 60000000

    def open(self, ctx):
        self.ride = ctx.get_state(
            ValueStateDescriptor("ride", Types.PICKLED_BYTE_ARRAY())
        )

    def process_element(self, e, ctx):
        state = self.ride.value() or {}
        if e["event_type"] == "TRIP_START":
            state.update(
                start=e["us"], station=e["station_id"], deadline=e["us"] + self.span
            )
            ctx.timer_service().register_event_time_timer(state["deadline"] // 1000)
        else:
            state["end"] = e["us"]
        if (
            "deadline" in state
            and "end" in state
            and (state["end"] <= state["deadline"] or state.get("alerted"))
        ):
            ctx.timer_service().delete_event_time_timer(state["deadline"] // 1000)
            self.ride.clear()
        else:
            self.ride.update(state)
            ctx.timer_service().register_event_time_timer(
                e["us"] // 1000 + max(86400001, self.span // 1000 + 1)
            )
        return []

    def on_timer(self, ts, ctx):
        state = self.ride.value()
        if not state:
            return
        deadline = state.get("deadline")
        if deadline is not None and ts == deadline // 1000:
            ride = ctx.get_current_key()
            yield dict(
                topic="bike_alerts",
                alert_type="OVERDUE_TRIP",
                alert_id=f"overdue:{ride}:{state['start']}",
                ride_id=ride,
                started_at=utc(state["start"]),
                deadline=utc(deadline),
                start_station_id=state["station"],
            )
            if "end" in state:
                self.ride.clear()
            else:
                state["alerted"] = True
                self.ride.update(state)
        elif deadline is None or ts > deadline // 1000:
            self.ride.clear()
