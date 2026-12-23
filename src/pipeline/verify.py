"""Recompute every result from the replay file with Pandas and compare it with PostgreSQL.

This script deliberately does not use the pipeline's validation or windowing code.
Exit code 0 means every table matches.
"""

import argparse
import hashlib
import json
import sys
import time

import pandas as pd
import psycopg

from pipeline.config import db_conninfo, load_settings

COLUMNS = ["event_id", "event_time", "bus_id", "speed_kmh"]
IDENTIFIER = r"[A-Za-z0-9_-]{1,64}"


def decode(payload: str) -> dict:
    try:
        data = json.loads(payload)
    except ValueError:
        return {}
    return data if isinstance(data, dict) else {}


def expected_from_file(path, size_ms: int, lateness_ms: int):
    """Return (windows, late event ids, hashes of invalid payloads)."""
    replay = pd.read_json(path, lines=True, dtype=False, convert_dates=False)
    fields = pd.DataFrame([decode(p) for p in replay["payload"]], columns=COLUMNS)

    is_number = fields["speed_kmh"].map(lambda v: type(v) in (int, float))
    speed = pd.to_numeric(fields["speed_kmh"].where(is_number), errors="coerce")
    moment = pd.to_datetime(fields["event_time"], format="ISO8601", utc=True, errors="coerce")
    valid = (
        fields["event_id"].astype("string").str.fullmatch(IDENTIFIER).fillna(False)
        & fields["bus_id"].astype("string").str.fullmatch(IDENTIFIER).fillna(False)
        & speed.between(0, 150)
        & (moment <= pd.Timestamp.now(tz="UTC") + pd.Timedelta(minutes=5))
    ).astype(bool)
    invalid = {hashlib.sha256(p.encode()).hexdigest() for p in replay.loc[~valid, "payload"]}

    epoch = pd.Timestamp(0, tz="UTC")
    events = pd.DataFrame(
        {
            "event_id": fields["event_id"],
            "entity_id": fields["bus_id"],
            "ms": (moment - epoch) // pd.Timedelta(milliseconds=1),
            "value": speed,
        }
    )[valid].drop_duplicates("event_id")
    events["ms"] = events["ms"].astype("int64")
    events["window_start"] = events["ms"] // size_ms * size_ms

    # The file is in arrival order, so cummax is the newest event time seen so far for each bus.
    watermark = events.groupby("entity_id")["ms"].cummax() - lateness_ms
    is_late = events["window_start"] + size_ms <= watermark
    windows = (
        events[~is_late]
        .groupby(["entity_id", "window_start"])["value"]
        .agg(event_count="count", value_avg="mean")
    )
    return windows, set(events.loc[is_late, "event_id"]), invalid


def actual_from_database(conn):
    rows = conn.execute(
        "SELECT entity_id, (extract(epoch FROM window_start) * 1000)::bigint,"
        " event_count, value_avg::float8 FROM window_results"
    ).fetchall()
    windows = pd.DataFrame(
        rows, columns=["entity_id", "window_start", "event_count", "value_avg"]
    ).set_index(["entity_id", "window_start"])
    late = {row[0] for row in conn.execute("SELECT event_id FROM late_events")}
    dead = {
        row[0]
        for row in conn.execute("SELECT DISTINCT encode(sha256(payload), 'hex') FROM dead_letters")
    }
    return windows, late, dead


def compare(expected, actual) -> list[tuple[str, int, int, int]]:
    """Return (name, expected rows, actual rows, number of differences)."""
    exp_windows, exp_late, exp_dead = expected
    act_windows, act_late, act_dead = actual
    both = exp_windows.join(act_windows, how="outer", lsuffix="_file", rsuffix="_db")
    wrong_count = both["event_count_file"].ne(both["event_count_db"])  # NaN also counts as wrong
    wrong_avg = ~(both["value_avg_file"] - both["value_avg_db"]).abs().lt(1e-6)
    return [
        ("window counts", len(exp_windows), len(act_windows), int(wrong_count.sum())),
        ("window averages", len(exp_windows), len(act_windows), int(wrong_avg.sum())),
        ("late events", len(exp_late), len(act_late), len(exp_late ^ act_late)),
        ("dead letters (distinct)", len(exp_dead), len(act_dead), len(exp_dead ^ act_dead)),
    ]


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--wait", type=int, default=0, help="seconds to wait for a full match")
    wait = parser.parse_args().wait
    s = load_settings()
    expected = expected_from_file(s.replay_file, s.window.size_ms, s.window.lateness_ms)
    deadline = time.monotonic() + wait
    while True:
        with psycopg.connect(db_conninfo()) as conn:
            report = compare(expected, actual_from_database(conn))
        ok = all(row[3] == 0 for row in report)
        if ok or time.monotonic() >= deadline:
            break
        time.sleep(3)
    print(f"{'check':<26}{'replay file':>12}{'database':>12}{'differences':>13}")
    for name, exp, act, diff in report:
        print(f"{name:<26}{exp:>12}{act:>12}{diff:>13}")
    print("RESULT:", "MATCH" if ok else "MISMATCH (is the consumer still running?)")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
