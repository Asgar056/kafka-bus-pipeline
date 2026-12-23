"""Apply the SQL files in migrations/ once each, in name order."""

import sys
from pathlib import Path

import psycopg

from pipeline.config import db_conninfo


def migrate(conninfo: str, directory: Path) -> list[str]:
    applied = []
    with psycopg.connect(conninfo) as conn:
        conn.execute("SELECT pg_advisory_xact_lock(311)")
        conn.execute("CREATE TABLE IF NOT EXISTS schema_migrations (name TEXT PRIMARY KEY)")
        done = {row[0] for row in conn.execute("SELECT name FROM schema_migrations")}
        for path in sorted(directory.glob("*.sql")):
            if path.name in done:
                continue
            conn.execute(path.read_text(encoding="utf-8"))
            conn.execute("INSERT INTO schema_migrations VALUES (%s)", (path.name,))
            applied.append(path.name)
    return applied


if __name__ == "__main__":
    folder = Path(sys.argv[1] if len(sys.argv) > 1 else "migrations")
    print("applied migrations:", migrate(db_conninfo(), folder) or "none, already up to date")
