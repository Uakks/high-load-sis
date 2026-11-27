"""Demonstrate what PgBouncer does: many clients, fewer DB backends.
Run after: docker compose up -d --build
"""
import os
from contextlib import ExitStack

import psycopg

PRIMARY = os.getenv("PRIMARY_DSN", "postgresql://leaderboard:leaderboard_dev@127.0.0.1:5433/leaderboard")
POOL = os.getenv("POOL_DSN", "postgresql://leaderboard:leaderboard_dev@127.0.0.1:6432/leaderboard")


def count_backends(conn):
    return conn.execute("""
        SELECT count(*) FROM pg_stat_activity
        WHERE datname='leaderboard' AND backend_type='client backend'
    """).fetchone()[0]


def run():
    with psycopg.connect(PRIMARY, autocommit=True) as observer:
        for name, dsn in (("Direct primary", PRIMARY), ("PgBouncer", POOL)):
            before = count_backends(observer)
            with ExitStack() as stack:
                clients = [stack.enter_context(psycopg.connect(dsn, autocommit=True, prepare_threshold=None))
                           for _ in range(30)]
                for client in clients:
                    client.execute("SELECT 1").fetchone()
                after = count_backends(observer)
                print(f"{name}: 30 open clients; PostgreSQL server connections {before} -> {after} (delta {after-before:+d})")
        print("PgBouncer may retain idle server connections after client disconnects; compare counts, not exact ratios.")


if __name__ == "__main__":
    run()
