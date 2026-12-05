"""Quick transactional correctness test; rolls all test writes back."""
import os
import uuid

import psycopg

PRIMARY = os.getenv("PRIMARY_DSN", "postgresql://leaderboard:leaderboard_dev@127.0.0.1:5433/leaderboard")


def main():
    suffix = uuid.uuid4().hex[:10]
    player = f"verify-{suffix}"
    first, lower, equal, higher = (f"verify-{suffix}-{i}" for i in range(1, 5))
    accept = "SELECT * FROM accept_score(%s,%s,%s)"
    ranking = "SELECT best_score, ctid, updated_at FROM player_scores WHERE player_id = %s"
    with psycopg.connect(PRIMARY) as con:
        try:
            assert con.execute(accept, (first, player, 1500)).fetchone() == (1500, False)
            original_ranking = con.execute(ranking, (player,)).fetchone()
            assert con.execute(accept, (lower, player, 1200)).fetchone() == (1500, False)
            assert con.execute(accept, (equal, player, 1500)).fetchone() == (1500, False)
            assert con.execute(ranking, (player,)).fetchone() == original_ranking
            assert con.execute(accept, (higher, player, 2000)).fetchone() == (2000, False)
            assert con.execute(ranking, (player,)).fetchone()[0] == 2000
            assert con.execute(accept, (first, player, 1500)).fetchone() == (1500, True)
            history = con.execute(
                "SELECT score FROM score_submissions WHERE player_id = %s ORDER BY submission_id",
                (player,),
            ).fetchall()
            assert history == [(1500,), (1200,), (1500,), (2000,)]
            events = con.execute(
                "SELECT best_score FROM outbox_events WHERE player_id = %s ORDER BY event_id",
                (player,),
            ).fetchall()
            assert events == [(1500,), (1500,), (1500,), (2000,)]
            print("PASS: best score, duplicate handling, audit records, outbox events")
        finally:
            con.rollback()  # test data should not pollute before/after benchmarks


if __name__ == "__main__":
    main()
