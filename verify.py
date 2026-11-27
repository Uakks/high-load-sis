"""Quick transactional correctness test; rolls all test writes back."""
import os
import uuid

import psycopg

PRIMARY = os.getenv("PRIMARY_DSN", "postgresql://leaderboard:leaderboard_dev@127.0.0.1:5433/leaderboard")


def main():
    suffix = uuid.uuid4().hex[:10]
    player = f"verify-{suffix}"
    first, second = f"verify-{suffix}-1", f"verify-{suffix}-2"
    with psycopg.connect(PRIMARY) as con:
        try:
            assert con.execute("SELECT * FROM accept_score(%s,%s,%s)", (first, player, 1500)).fetchone() == (1500, False)
            assert con.execute("SELECT * FROM accept_score(%s,%s,%s)", (first, player, 1500)).fetchone() == (1500, True)
            assert con.execute("SELECT * FROM accept_score(%s,%s,%s)", (second, player, 1200)).fetchone() == (1500, False)
            assert con.execute("SELECT best_score FROM player_scores WHERE player_id = %s", (player,)).fetchone()[0] == 1500
            assert con.execute("SELECT count(*) FROM score_submissions WHERE player_id = %s", (player,)).fetchone()[0] == 2
            assert con.execute("SELECT count(*) FROM outbox_events WHERE player_id = %s", (player,)).fetchone()[0] == 2
            print("PASS: best score, duplicate handling, audit records, outbox events")
        finally:
            con.rollback()  # test data should not pollute before/after benchmarks


if __name__ == "__main__":
    main()
