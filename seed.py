"""Load identical deterministic datasets into BEFORE/AFTER PostgreSQL schemas."""
import argparse
import os

import psycopg

PRIMARY = os.getenv("PRIMARY_DSN", "postgresql://leaderboard:leaderboard_dev@127.0.0.1:5433/leaderboard")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--players", type=int, default=100_000)
    parser.add_argument("--events", type=int, default=280_000)
    args = parser.parse_args()
    if not 1 <= args.players <= 10_000_000 or not 1 <= args.events <= 20_000_000:
        parser.error("players/events must be positive and below safety caps")

    with psycopg.connect(PRIMARY) as con:
        print("Clearing both datasets...")
        con.execute("TRUNCATE baseline_scores, baseline_submissions, player_scores, score_submissions, submission_keys, outbox_events")
        print("Generating identical player scores...")
        con.execute("""
            INSERT INTO baseline_scores (player_id, best_score)
            SELECT 'player' || g::text, (g::bigint * 7919) %% 1000000
            FROM generate_series(1, %s) g
        """, (args.players,))
        con.execute("INSERT INTO player_scores SELECT * FROM baseline_scores")
        print("Generating identical submission history (14 days)...")
        con.execute("""
            INSERT INTO baseline_submissions (submission_id, player_id, score, submitted_at)
            SELECT 'seed-' || g::text,
                   'player' || (((g::bigint * 37) %% %s) + 1)::text,
                   (g::bigint * 179) %% 1000000,
                   CURRENT_DATE - (((g - 1) %% 14) * INTERVAL '1 day')
                       + (((g - 1) %% 86400) * INTERVAL '1 second')
            FROM generate_series(1, %s) AS g
        """, (args.players, args.events))
        con.execute("INSERT INTO score_submissions (submission_id, player_id, score, submitted_at) SELECT submission_id, player_id, score, submitted_at FROM baseline_submissions")
        print("Updating planner statistics...")
    with psycopg.connect(PRIMARY, autocommit=True) as con:
        for table in ("baseline_scores", "player_scores", "baseline_submissions", "score_submissions"):
            con.execute(f"ANALYZE {table}")
            n = con.execute(f"SELECT count(*) FROM {table}").fetchone()[0]
            print(f"{table}: {n:,} rows")
    print("Seed complete. Re-run 'python bench.py' to record measurements.")


if __name__ == "__main__":
    main()
