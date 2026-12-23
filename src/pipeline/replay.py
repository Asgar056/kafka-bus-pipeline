"""The replay file: one JSON object per line, in arrival order."""

import json
import os
from collections import Counter
from collections.abc import Iterator
from dataclasses import asdict
from pathlib import Path

from pipeline.config import Settings
from pipeline.faults import ReplayRecord, inject_faults
from pipeline.simulator import simulate


def build_records(s: Settings) -> list[ReplayRecord]:
    events = simulate(s.seed, s.bus_count, s.duration_s, s.interval_s)
    return inject_faults(
        events,
        s.window,
        s.interval_s,
        s.seed,
        s.late_share,
        s.expired_share,
        s.malformed_share,
        s.malformed_burst,
    )


def write_replay_file(records: list[ReplayRecord], path: Path) -> Counter:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(".tmp")
    with temporary.open("w", encoding="utf-8", newline="\n") as handle:
        for record in records:
            handle.write(json.dumps(asdict(record)) + "\n")
    os.replace(temporary, path)  # readers never see a half-written file
    return Counter(record.fault or "clean" for record in records)


def read_replay_file(path: Path) -> Iterator[ReplayRecord]:
    with path.open(encoding="utf-8") as handle:
        for line in handle:
            yield ReplayRecord(**json.loads(line))
