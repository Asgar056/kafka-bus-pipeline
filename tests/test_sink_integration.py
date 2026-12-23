"""Sink tests against a real PostgreSQL. Skipped unless TEST_DB_ADMIN is set."""

import os
from pathlib import Path

import psycopg
import pytest
from psycopg.conninfo import make_conninfo

from pipeline.config import WindowConfig
from pipeline.migrate import migrate
from pipeline.sink import DeadLetter, check_settings, write_batch

ADMIN = os.environ.get("TEST_DB_ADMIN")
pytestmark = pytest.mark.skipif(not ADMIN, reason="TEST_DB_ADMIN is not set")
TABLES = ("window_results", "late_events", "dead_letters", "entity_progress", "processed_events")


@pytest.fixture
def conn(config):
    with psycopg.connect(ADMIN, autocommit=True) as admin:
        admin.execute("DROP DATABASE IF EXISTS sink_test")
        admin.execute("CREATE DATABASE sink_test")
        conninfo = make_conninfo(ADMIN, dbname="sink_test")
        migrations = Path(__file__).parent.parent / "migrations"
        assert migrate(conninfo, migrations)
        assert migrate(conninfo, migrations) == []
        with psycopg.connect(conninfo, autocommit=True) as connection:
            check_settings(connection, config)
            yield connection
        admin.execute("DROP DATABASE sink_test")


def snapshot(conn):
    return {t: sorted(conn.execute(f"SELECT t::text FROM {t} t").fetchall()) for t in TABLES}


def test_same_batch_twice_changes_nothing(conn, config, make_event):
    events = [make_event(10, "10.5"), make_event(200, "4"), make_event(20)]  # the last one is late
    dead = [DeadLetter("t", 0, 7, 1000, b"k", b"\x00\xff", "invalid_json", "x")]
    first = write_batch(conn, config, events, dead)
    assert (first.applied, first.late, first.duplicates) == (2, 1, 0)
    before = snapshot(conn)
    second = write_batch(conn, config, events, dead)
    assert (second.applied, second.late, second.duplicates) == (0, 0, 3)
    assert snapshot(conn) == before


def test_state_survives_between_batches(conn, config, make_event):
    write_batch(conn, config, [make_event(10, "10"), make_event(80, "1")], [])
    write_batch(conn, config, [make_event(20, "20")], [])
    row = conn.execute(
        "SELECT event_count, value_avg, is_closed FROM window_status ORDER BY window_start"
    ).fetchone()
    assert row == (2, 15, False)
    result = write_batch(conn, config, [make_event(90), make_event(30)], [])
    assert result.late == 1
    assert conn.execute("SELECT is_closed FROM window_status ORDER BY 1 DESC").fetchone()[0]


def test_failed_batch_leaves_no_trace(conn, config, make_event):
    before = snapshot(conn)
    broken = DeadLetter("t", 0, 1, 1000, None, None, None, "reason must not be null")
    with pytest.raises(psycopg.IntegrityError):
        write_batch(conn, config, [make_event(1)], [broken])
    assert snapshot(conn) == before


def test_window_settings_cannot_change_silently(conn):
    with pytest.raises(SystemExit):
        check_settings(conn, WindowConfig(30_000, 10_000))
