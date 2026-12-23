"""The Pandas recomputation and the pipeline logic are separate code and must agree."""

import pytest

from pipeline.config import window_config_for
from pipeline.faults import inject_faults
from pipeline.replay import write_replay_file
from pipeline.simulator import simulate
from pipeline.validation import InvalidEvent, parse_event
from pipeline.verify import expected_from_file
from pipeline.windowing import TumblingWindows


@pytest.mark.parametrize("student_id", ["0", "1", "2"])
def test_pandas_and_pipeline_agree(tmp_path, student_id):
    config = window_config_for(student_id)
    records = inject_faults(simulate(3, 10, 900, 2), config, 2, 3, 0.1, 0.03, 0.03, 50)
    path = tmp_path / "replay.jsonl"
    write_replay_file(records, path)

    aggregator, late, dead = TumblingWindows(config), set(), 0
    for record in records:
        try:
            event = parse_event(record.payload.encode(), 1_800_000_000_000)
        except InvalidEvent:
            dead += 1
            continue
        if aggregator.add(event):
            late.add(event.event_id)

    windows, expected_late, invalid = expected_from_file(path, config.size_ms, config.lateness_ms)
    assert windows["event_count"].to_dict() == {k: v.count for k, v in aggregator.windows.items()}
    for key, state in aggregator.windows.items():
        assert windows.loc[key, "value_avg"] == pytest.approx(float(state.total / state.count))
    assert expected_late == late
    assert len(invalid) == dead
