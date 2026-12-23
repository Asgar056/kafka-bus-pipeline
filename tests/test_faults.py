import json

import pytest

from pipeline.config import window_config_for
from pipeline.faults import inject_faults
from pipeline.replay import read_replay_file, write_replay_file
from pipeline.simulator import simulate
from pipeline.validation import InvalidEvent, parse_event
from pipeline.windowing import TumblingWindows

NOW_MS = 1_800_000_000_000


def build(student_id="1", seed=42):
    events = simulate(seed, buses=20, duration_s=1200, interval_s=2)
    return inject_faults(events, window_config_for(student_id), 2, seed, 0.08, 0.02, 0.02, 100)


def test_same_seed_gives_same_stream_and_other_seed_does_not():
    assert build(seed=7) == build(seed=7)
    assert build(seed=7) != build(seed=8)


def test_replay_file_round_trip(tmp_path):
    records = build()
    write_replay_file(records, tmp_path / "a.jsonl")
    write_replay_file(build(), tmp_path / "b.jsonl")
    assert (tmp_path / "a.jsonl").read_bytes() == (tmp_path / "b.jsonl").read_bytes()
    assert list(read_replay_file(tmp_path / "a.jsonl")) == records


@pytest.mark.parametrize("student_id", ["0", "1", "2"])
def test_default_fault_shares_are_real(student_id):
    """Measure the stream itself instead of trusting the fault labels."""
    config = window_config_for(student_id)
    records = build(student_id)
    windows = TumblingWindows(config)
    behind = expired = malformed = 0
    for record in records:
        try:
            event = parse_event(record.payload.encode(), NOW_MS)
        except InvalidEvent:
            malformed += 1
            assert record.fault == "malformed"
            continue
        assert record.fault != "malformed"
        newest = windows.max_event_ms.get(event.entity_id, 0)
        behind += event.event_ms < newest
        is_expired = windows.add(event) is not None
        expired += is_expired
        assert is_expired == (record.fault == "expired")
    assert behind / len(records) >= 0.05
    assert malformed / len(records) >= 0.01
    assert expired > 0


def test_faults_do_not_lose_or_duplicate_events():
    records = build()
    assert len(records) == 20 * 600
    ids = [json.loads(r.payload)["event_id"] for r in records if r.fault != "malformed"]
    assert len(ids) == len(set(ids))


def test_impossible_shares_are_rejected():
    events = simulate(1, 2, 600, 2)
    with pytest.raises(ValueError):
        inject_faults(events, window_config_for("1"), 2, 1, 0.01, 0.02, 0.01, 0)
