import random
from decimal import Decimal

import pytest

from pipeline.config import window_config_for
from pipeline.windowing import TumblingWindows, window_start


@pytest.mark.parametrize(
    ("event_ms", "start"), [(0, 0), (59_999, 0), (60_000, 60_000), (119_999, 60_000)]
)
def test_window_boundaries(event_ms, start):
    assert window_start(event_ms, 60_000) == start


@pytest.mark.parametrize(
    ("student_id", "size", "lateness"),
    [("9", 30, 10), ("10", 60, 30), ("11", 120, 60), ("M2026200688", 60, 30)],
)
def test_parameters_follow_student_id(student_id, size, lateness):
    config = window_config_for(student_id)
    assert (config.size_ms, config.lateness_ms) == (size * 1000, lateness * 1000)


@pytest.mark.parametrize("bad", ["", "abc", "M-"])
def test_student_id_is_required(bad):
    with pytest.raises(SystemExit):
        window_config_for(bad)


def test_count_and_total_per_entity_and_window(config, make_event):
    windows = TumblingWindows(config)
    windows.add_all(
        [make_event(1, "10"), make_event(2, "20"), make_event(61, "5"), make_event(3, "7", "bus-2")]
    )
    assert windows.windows[("bus-001", 0)].count == 2
    assert windows.windows[("bus-001", 0)].total == Decimal("30")
    assert windows.windows[("bus-001", 60_000)].count == 1
    assert windows.windows[("bus-2", 0)].total == Decimal("7")


def test_late_event_within_allowance_updates_its_own_window(config, make_event):
    windows = TumblingWindows(config)
    windows.add_all([make_event(10), make_event(89.999)])
    assert windows.add(make_event(20)) is None
    assert windows.windows[("bus-001", 0)].count == 2


def test_window_closes_exactly_when_watermark_reaches_its_end(config, make_event):
    windows = TumblingWindows(config)
    windows.add_all([make_event(10), make_event(90)])  # watermark = 60 s = window end
    late = windows.add(make_event(20))
    assert late is not None
    assert (late.window_start_ms, late.watermark_ms) == (0, 60_000)
    assert windows.windows[("bus-001", 0)].count == 1


def test_late_event_does_not_move_the_watermark_back(config, make_event):
    windows = TumblingWindows(config)
    windows.add(make_event(200))
    windows.add(make_event(150))
    assert windows.watermark("bus-001") == 170_000


def test_one_entity_does_not_close_windows_of_another(config, make_event):
    windows = TumblingWindows(config)
    windows.add(make_event(10_000, bus="fast"))
    assert windows.add(make_event(10, bus="slow")) is None


def test_result_does_not_depend_on_batch_size_or_interleaving(config, make_event):
    rng = random.Random(1)
    per_bus = {
        bus: [
            make_event(max(0, i * 5 - rng.choice([0, 0, 0, 20, 200])), bus=bus) for i in range(300)
        ]
        for bus in ("a", "b", "c")
    }
    one = TumblingWindows(config)
    late_one = [x.event.event_id for bus in per_bus.values() for x in one.add_all(bus)]

    other = TumblingWindows(config)
    queues = {bus: list(events) for bus, events in per_bus.items()}
    late_other = []
    while queues:
        bus = rng.choice(sorted(queues))
        batch = [queues[bus].pop(0) for _ in range(min(rng.randint(1, 7), len(queues[bus])))]
        late_other += [x.event.event_id for x in other.add_all(batch)]
        if not queues[bus]:
            del queues[bus]
    assert one.windows == other.windows
    assert late_one and sorted(late_one) == sorted(late_other)
