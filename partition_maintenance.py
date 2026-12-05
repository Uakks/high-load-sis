"""Create daily PostgreSQL score-history partitions ahead of time.

Run as a CronJob in Kubernetes or long-running Docker helper.
"""
import argparse
from datetime import date, timedelta
import logging
import os
import time

import psycopg
from psycopg import sql

logging.basicConfig(level=logging.INFO)
log = logging.getLogger("partition-maintenance")
PRIMARY = os.getenv("PRIMARY_DSN", "postgresql://leaderboard:leaderboard_dev@127.0.0.1:5433/leaderboard")


def ensure_partitions(days_behind=13, days_ahead=14):
    today = date.today()
    with psycopg.connect(PRIMARY, autocommit=True) as con:
        for offset in range(-days_behind, days_ahead + 1):
            day = today + timedelta(days=offset)
            statement = sql.SQL("CREATE TABLE IF NOT EXISTS {} PARTITION OF score_submissions FOR VALUES FROM ({}) TO ({})").format(
                sql.Identifier("score_submissions_" + day.strftime("%Y%m%d")),
                sql.Literal(day), sql.Literal(day + timedelta(days=1)))
            con.execute(statement)
    log.info("Partitions ready from %s through %s", today - timedelta(days=days_behind),
             today + timedelta(days=days_ahead))


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--loop", action="store_true", help="repeat every 12 hours")
    args = parser.parse_args()
    while True:
        try:
            ensure_partitions()
        except psycopg.Error:
            log.exception("Partition creation failed; will retry")
            if not args.loop:
                raise
        if not args.loop:
            return
        time.sleep(12 * 3600)


if __name__ == "__main__":
    main()
