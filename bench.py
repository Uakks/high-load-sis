"""Measure real before/after database latency; export CSV + EXPLAIN ANALYZE plans.

No fabricated measurements. Run only AFTER Docker + schema + seed are ready.
"""
import argparse
import csv
import math
import os
import pathlib
import random
import statistics
import time
from concurrent.futures import ThreadPoolExecutor

import psycopg

PRIMARY = os.getenv("PRIMARY_DSN", "postgresql://leaderboard:leaderboard_dev@127.0.0.1:5433/leaderboard")
REPLICA = os.getenv("REPLICA_DSN", "postgresql://leaderboard:leaderboard_dev@127.0.0.1:5436/leaderboard")
POOL = os.getenv("POOL_DSN", "postgresql://leaderboard:leaderboard_dev@127.0.0.1:6432/leaderboard")
OUT = pathlib.Path("artifacts")
OUT.mkdir(exist_ok=True)


def workload(version, operation, player_number, index, player_count):
    scores = "baseline_scores" if version == "before" else "player_scores"
    history = "baseline_submissions" if version == "before" else "score_submissions"
    player = f"player{player_number}"
    if operation == "top10":
        return f"SELECT player_id, best_score FROM {scores} ORDER BY best_score DESC, player_id DESC LIMIT 10", ()
    if operation == "player_lookup":
        return f"SELECT best_score FROM {scores} WHERE player_id = %s", (player,)
    if operation == "history_day":
        return f"SELECT count(*) FROM {history} WHERE submitted_at >= CURRENT_DATE AND submitted_at < CURRENT_DATE + INTERVAL '1 day'", ()
    if operation == "history_player":
        return f"SELECT submission_id, score FROM {history} WHERE player_id = %s AND submitted_at >= CURRENT_DATE - INTERVAL '14 days' ORDER BY submitted_at DESC LIMIT 10", (player,)
    if operation == "rank":
        return f"""WITH target AS (SELECT best_score FROM {scores} WHERE player_id = %s)
               SELECT count(*) + 1 FROM {scores} s CROSS JOIN target t
               WHERE s.best_score > t.best_score OR
                     (s.best_score = t.best_score AND s.player_id > %s)""", (player, player)
    if operation == "upsert":
        # Only hot score update: the full accept_score() transaction is more expensive.
        # Use a disjoint ID range so baseline and tuned receive identical writes.
        new_id = f"benchmark{player_count + index + 1}"
        return f"""INSERT INTO {scores} AS s (player_id, best_score) VALUES (%s, %s)
                ON CONFLICT (player_id) DO UPDATE SET best_score = GREATEST(s.best_score, EXCLUDED.best_score)""", (new_id, (index * 37) % 1000000)
    raise ValueError(operation)


def pct(values, q):
    a = sorted(values)
    return round(a[max(0, math.ceil(len(a) * q / 100) - 1)], 3)


def execute_batch(version, op, dsn, n, worker_id, worker_count, player_count):
    durations = []
    rng = random.Random(42 + worker_id)
    # Reuse one connection for an entire worker: realistic persistent client.
    with psycopg.connect(dsn, autocommit=True, connect_timeout=10, prepare_threshold=None) as con:
        for index in range(worker_id, n, worker_count):
            player = rng.randint(1, player_count)
            sql, values = workload(version, op, player, index, player_count)
            start = time.perf_counter_ns()
            with con.cursor() as cur:
                cur.execute(sql, values)
                if cur.description:
                    cur.fetchall()
            durations.append((time.perf_counter_ns() - start) / 1e6)
    return durations


def measure(version, op, dsn, n, workers, player_count, location):
    started = time.perf_counter()
    with ThreadPoolExecutor(max_workers=workers) as executor:
        samples = [executor.submit(execute_batch, version, op, dsn, n, i, workers, player_count) for i in range(workers)]
        times = [ms for sample in samples for ms in sample.result()]
    duration_s = time.perf_counter() - started
    return dict(location=location, version=version, operation=op, calls=len(times), workers=workers,
                mean_ms=round(statistics.mean(times), 3), p50_ms=pct(times, 50),
                p95_ms=pct(times, 95), p99_ms=pct(times, 99),
                achieved_rps=round(len(times) / duration_s, 1))


def plans(player_count):
    # EXPLAIN ANALYZE really executes the SELECT. Save complete plan for grading.
    with psycopg.connect(PRIMARY, autocommit=True) as con, (OUT / "explain_before_after.txt").open("w") as f:
        for operation in ("top10", "player_lookup", "history_day", "history_player", "rank"):
            for version in ("before", "after"):
                sql, values = workload(version, operation, 42, 0, player_count)
                f.write(f"\n### {version.upper()} | {operation}\n")
                f.write(sql.replace("%s", "<value>") + "\n")
                with con.cursor() as cur:
                    cur.execute("EXPLAIN (ANALYZE, BUFFERS, VERBOSE, SETTINGS) " + sql, values)
                    f.write("\n".join(row[0] for row in cur.fetchall()) + "\n")
    print("Saved actual EXPLAIN ANALYZE plans to artifacts/explain_before_after.txt")


def verify_replica():
    with psycopg.connect(PRIMARY, autocommit=True, connect_timeout=5) as primary:
        expected = primary.execute("SELECT count(*) FROM player_scores").fetchone()[0]
    with psycopg.connect(REPLICA, autocommit=True, connect_timeout=5) as con:
        recovered = con.execute("SELECT pg_is_in_recovery()").fetchone()[0]
        if not recovered:
            raise RuntimeError("Replica host is not in recovery mode!")
        for _ in range(30):
            count = con.execute("SELECT count(*) FROM player_scores").fetchone()[0]
            if count >= expected:
                print(f"Read replica verified (pg_is_in_recovery=true, visible players={count:,}).")
                return count
            time.sleep(1)
    raise RuntimeError(f"Replica has not caught up: {count:,} visible; {expected:,} on primary")


def verify_pool():
    with psycopg.connect(POOL, autocommit=True, connect_timeout=5, prepare_threshold=None) as con:
        print("PgBouncer connection verified; SELECT 1 ->", con.execute("SELECT 1").fetchone()[0])


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--calls", type=int, default=250, help="number of samples per operation")
    ap.add_argument("--workers", type=int, default=8, help="concurrent clients")
    ap.add_argument("--skip-extras", action="store_true", help="skip replica/pool measurements")
    args = ap.parse_args()
    if args.calls < 100 or not 1 <= args.workers <= 64:
        ap.error("Use >=100 samples and 1..64 workers")

    with psycopg.connect(PRIMARY, autocommit=True) as con:
        player_count = con.execute("SELECT count(*) FROM baseline_scores").fetchone()[0]
        after_count = con.execute("SELECT count(*) FROM player_scores").fetchone()[0]
        if player_count < 100 or player_count != after_count:
            raise SystemExit("First run: python seed.py --players 100000 --events 280000")
        print(f"Benchmarking {player_count:,} seeded players; {args.calls} calls x {args.workers} workers/operation")

    plans(player_count)
    rows = []
    ops = ("top10", "player_lookup", "history_day", "history_player", "rank", "upsert")
    for op in ops:
        for version in ("before", "after"):
            row = measure(version, op, PRIMARY, args.calls, args.workers, player_count, "primary")
            rows.append(row)
            print(f"{op:15s} {version:7s} p95={row['p95_ms']:>8}ms p99={row['p99_ms']:>8}ms {row['achieved_rps']:>8} rps")

    if not args.skip_extras:
        verify_replica()
        verify_pool()
        for op in ("top10", "player_lookup"):
            for name, dsn in (("replica", REPLICA), ("pgbouncer", POOL)):
                row = measure("after", op, dsn, args.calls, args.workers, player_count, name)
                rows.append(row)
                print(f"{op:15s} {name:9s} p95={row['p95_ms']:>8}ms p99={row['p99_ms']:>8}ms")

    csv_path = OUT / "benchmarks.csv"
    with csv_path.open("w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)
    print(f"Saved {csv_path}")
    write_report(rows, player_count, args)


def write_report(rows, player_count, args):
    by_key = {(r['operation'], r['version'], r['location']): r for r in rows}
    lines = ["# SIS #3 — Actual PostgreSQL benchmark results", "",
             f"Dataset: {player_count:,} players; {args.calls} calls per case; {args.workers} concurrent clients.",
             "Measurements are local and workload-dependent, NOT proof of 7,000 RPS / 10M-player production capacity.", "",
             "| Operation | Before p95 / p99 (ms) | After p95 / p99 (ms) | p99 improvement |", "|---|---:|---:|---:|"]
    for op in ("top10", "player_lookup", "history_day", "history_player", "rank", "upsert"):
        a = by_key[(op, "before", "primary")]
        b = by_key[(op, "after", "primary")]
        improvement = 100 * (a['p99_ms'] - b['p99_ms']) / a['p99_ms'] if a['p99_ms'] else 0
        lines.append(f"| {op} | {a['p95_ms']} / {a['p99_ms']} | {b['p95_ms']} / {b['p99_ms']} | {improvement:+.1f}% |")
    lines += ["", "## How to explain results", "",
              "- **top10**: tuned score index allows ordered index scan instead of scanning and sorting all players.",
              "- **player_lookup**: both schemas already have a primary-key index, so little difference is expected.",
              "- **history_day**: range partition pruning avoids scanning unrelated days; see EXPLAIN.",
              "- **history_player**: per-partition (player_id, time DESC) indexes reduce filtering work.",
              "- **rank**: counting every higher-scoring player remains expensive; production uses Redis ZREVRANK.",
              "- **upsert**: the ranking index adds write amplification; a regression is possible and honest.",
              "- **replica**: offloads reads rather than guaranteeing an individual query gets faster; replication is asynchronous.",
              "- **PgBouncer**: protects database connection count, not necessarily single-query latency; transaction pooling used.",
              "", "See explain_before_after.txt for actual plans (including execution time and buffers).", ""]
    (OUT / "MEASURED_REPORT.md").write_text("\n".join(lines))
    print("Saved artifacts/MEASURED_REPORT.md")


if __name__ == "__main__":
    main()
