"""Force a producer failure after one acknowledged event and verify isolation in Kafka."""

import json
import sys
from pathlib import Path
from replay.broker import INPUT, consumer, ends, read
from replay.producer import send

run = sys.argv[1]
root = Path("/evidence")
cohort = json.loads((root / (sys.argv[2] + "-paced") / "acknowledged.json").read_text())
meta = dict(
    dataset="fault-injection",
    selected_trips=1,
    week_start="2025-07-07",
    batch_run_id=sys.argv[2],
)
event = dict(cohort[0]["value"], run_id=run)
c = consumer()
start = ends(c, INPUT)
for records, error in [
    ([event, dict(event, event_id="invalid")], "event ID"),
    ([event], "already attempted"),
]:
    try:
        send(records, run, meta, 60, True, root)
    except ValueError as exc:
        assert error in str(exc), str(exc)
    else:
        raise AssertionError("interrupted run was published")
stop = ends(c, INPUT)
visible = [r for r in read(c, INPUT, start, stop) if r["value"]["run_id"] == run]
assert len(visible) == 1 and not (root / run / "replay.json").exists()
(root / run / "interruption.json").write_text(
    json.dumps(
        dict(start=start, stop=stop, visible=visible, retry_rejected=True), indent=2
    )
)
c.close()
