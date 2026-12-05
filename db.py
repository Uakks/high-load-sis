"""PostgreSQL storage shared by gRPC and REST. No in-memory score dictionary."""
import os

import psycopg
from psycopg_pool import ConnectionPool

from cache import cache as redis_cache

# PgBouncer pools PostgreSQL connections across clients (local development).
WRITE_DSN = os.getenv(
    "POOL_DSN", "postgresql://leaderboard:leaderboard_dev@127.0.0.1:6432/leaderboard"
)
# SQL reads use the primary by default. Set READ_DSN to the replica on port 5436 to test it.
READ_DSN = os.getenv("READ_DSN", WRITE_DSN)

POOL_MAX = int(os.getenv("DB_POOL_MAX", "8"))
POOL_TIMEOUT = float(os.getenv("DB_POOL_TIMEOUT", "2"))

write_pool = ConnectionPool(
    conninfo=WRITE_DSN, min_size=1, max_size=POOL_MAX, timeout=POOL_TIMEOUT,
    kwargs={"autocommit": True, "prepare_threshold": None}, open=False,
)
read_pool = write_pool if READ_DSN == WRITE_DSN else ConnectionPool(
    conninfo=READ_DSN, min_size=1, max_size=POOL_MAX, timeout=POOL_TIMEOUT,
    kwargs={"autocommit": True, "prepare_threshold": None}, open=False,
)


def open_pools():
    write_pool.open(wait=True)
    if read_pool is not write_pool:
        read_pool.open(wait=True)


def close_pools():
    if read_pool is not write_pool:
        read_pool.close()
    write_pool.close()


def submit(submission_id, player_id, score):
    """Durable, atomic best-score update + idempotency + history + outbox."""
    if not isinstance(submission_id, str) or not 0 < len(submission_id) <= 100:
        raise ValueError("submission_id must be 1..100 characters")
    if not isinstance(player_id, str) or not 0 < len(player_id) <= 100:
        raise ValueError("player_id must be 1..100 characters")
    if type(score) is not int or not 0 <= score <= 2**63 - 1:
        raise ValueError("score must be a nonnegative 64-bit integer")
    with write_pool.connection() as conn:
        try:
            row = conn.execute(
                "SELECT best_score, duplicate FROM accept_score(%s,%s,%s)",
                (submission_id, player_id, score),
            ).fetchone()
        except psycopg.errors.RaiseException as exc:
            if "submission_id reused with different payload" in str(exc):
                raise ValueError("submission_id already used for different data") from exc
            raise
    return {"best_score": row[0], "duplicate": row[1]}


def top(n):
    if type(n) is not int or not 1 <= n <= 100:
        raise ValueError("n must be between 1 and 100")
    if os.getenv("REDIS_READS", "1") == "1":
        cached = redis_cache.top(n)
        if cached is not None:
            return cached
    with read_pool.connection() as conn:
        rows = conn.execute(
            "SELECT player_id, best_score FROM player_scores "
            "ORDER BY best_score DESC, player_id DESC LIMIT %s", (n,)
        ).fetchall()
    return [{"player_id": p, "score": s, "rank": i}
            for i, (p, s) in enumerate(rows, 1)]


def rank(player_id):
    if not isinstance(player_id, str) or not player_id:
        raise ValueError("player_id is required")
    if os.getenv("REDIS_READS", "1") == "1":
        cached = redis_cache.rank(player_id)
        if cached is not None:
            return cached
    with read_pool.connection() as conn:
        row = conn.execute(
            "WITH target AS (SELECT best_score FROM player_scores WHERE player_id = %s) "
            "SELECT target.best_score, "
            "1 + (SELECT count(*) FROM player_scores p "
            "WHERE (p.best_score, p.player_id) > (target.best_score, %s)) "
            "FROM target", (player_id, player_id)
        ).fetchone()
    if row is None:
        raise LookupError("player not found")
    return {"rank": row[1], "score": row[0]}
