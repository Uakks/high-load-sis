# Live Game Leaderboard — SIS #2 + SIS #3 (Python + PostgreSQL)

One **working application** for both assignments: gRPC and REST call the same database-backed leaderboard. No dictionary storing player scores.

- **SIS #2:** service interface, idempotency, timeouts/retries, gRPC vs REST/JSON latency and payload-size benchmark.
- **SIS #3:** PostgreSQL schemas/indexes, day-partitioned submission history, `EXPLAIN ANALYZE`, streaming read replica, PgBouncer pooling, before/after p95/p99 benchmark.

> **Language warning:** The SIS #2 screenshot explicitly requires **Java**. This is a Python implementation as requested, so obtain instructor permission before submission.

## Architecture

```text
                        Game client / benchmark
                          /                 \
                     gRPC :50051        REST :8000
                          \                 /
                             server.py
                                 |
                          db.py (SQL logic)
                                 |
                    psycopg connection pool
                                 |
                      PgBouncer :6432
                                 |
                     PostgreSQL primary :5432  ---- WAL ----> Replica :5433
                   /         |         \                      (optional reads)
             player_scores  submission_keys  score_submissions (daily partitions)
                           + outbox_events (Kafka integration point; Kafka NOT running here)
```

Write path: score → `accept_score()` → one database transaction updating the best score, idempotency record, partitioned audit history, and outbox event.

Read path: top-N uses PostgreSQL's `(best_score DESC, player_id DESC)` index; individual rank counts higher score / player-ID pairs. **The full 10M / p99 < 50ms scaling design still requires a dedicated ranking system such as Redis.**

## Requirements

- Docker Desktop (for PostgreSQL primary + read replica + PgBouncer)
- Python 3.10+; free ports **5432, 5433, 6432, 50051, 8000**

## Quick start (run commands in the project root)

**1. Start database services:**

```bash
docker compose up -d --build
docker compose ps
```

**2. Create tables, indexes, partitions, and `accept_score()` function:**

```bash
docker compose exec -T primary psql -U leaderboard -d leaderboard < sql/01_schema.sql
```

**3. Create your Python environment and install packages:**

```bash
python3 -m venv .venv
source .venv/bin/activate    # on macOS/Linux
pip install -r requirements.txt
```

**4. Optional: regenerate gRPC Python modules if you change `leaderboard.proto`:**

```bash
python -m grpc_tools.protoc -I. --python_out=. --grpc_python_out=. leaderboard.proto
```

Both `leaderboard_pb2.py` and `leaderboard_pb2_grpc.py` are already included, so you can skip this step unless you change `leaderboard.proto`. Never edit generated files by hand.

**5. Populate the before/after database tables with identical mock data:**

```bash
python seed.py --players 10000 --events 28000
python verify.py
```

Use `--players 100000 --events 280000` for the larger SIS #3 experiment. **Warning:** `seed.py` truncates both datasets, idempotency keys, and outbox events. Do not run it after you create scores you want to keep.

**6. Start both APIs (Terminal 1):**

```bash
python server.py
```

Both gRPC and REST now **write/read PostgreSQL**, not dictionaries. They share one database.

**7. Test in a second terminal (activate `.venv` there too):**

```bash
python smoke.py

curl -X POST http://127.0.0.1:8000/score \
  -H 'Content-Type: application/json' \
  -d '{"submission_id":"manual1","player_id":"Alice","score":1500}'

curl 'http://127.0.0.1:8000/top?n=10'
curl 'http://127.0.0.1:8000/rank?player_id=Alice'
```

**8. SIS #2 benchmark:**

```bash
python benchmark.py --calls 100
```

Creates `results.csv`: gRPC vs REST for all three operations, measuring mean, p50, p95, p99, and serialized message-body sizes. The 1 s timeout is **per attempt**; retries are limited to transient errors. Results are *measured locally*, not proof of 7k RPS.

**9. SIS #3 before/after database benchmark:**

Stop `server.py` first if you want an uncontended benchmark. **Re-run `seed.py` first** to restore identical baseline/tuned datasets (this erases previous API-written data).

```bash
python seed.py --players 100000 --events 280000
python bench.py --calls 250 --workers 8
python pool_demo.py
```

`bench.py` writes actual results to:

- `artifacts/explain_before_after.txt` — actual `EXPLAIN (ANALYZE, BUFFERS, ...)` query plans.
- `artifacts/benchmarks.csv` — measured p50/p95/p99 and RPS before and after tuning.
- `artifacts/MEASURED_REPORT.md` — automatically created comparison and gains or regressions.

For a faster functional check use `--players 10000 --events 28000` and `--calls 100`.

**10. Read replica:** `bench.py` verifies `pg_is_in_recovery()` and runs read queries on port **5433**. To point API reads at the replica (optional), start `server.py` like this:

```bash
READ_DSN=postgresql://leaderboard:leaderboard_dev@127.0.0.1:5433/leaderboard python server.py
```

In this mode, new writes may **not** immediately be visible in top-N/rank requests due to replication lag. Default server mode reads from the primary through PgBouncer, preserving read-your-writes for successfully committed scores.

## File guide

| File | Responsibility |
|---|---|
| `leaderboard.proto` | gRPC contract |
| `server.py` | gRPC + REST network handlers |
| `db.py` | PostgreSQL operations shared by both handlers |
| `sql/01_schema.sql` | Baseline/tuned schema, indexes, partitioning, transaction function |
| `seed.py`, `verify.py` | Mock data and transactional correctness tests |
| `smoke.py` | Cross-protocol end-to-end test |
| `benchmark.py` | SIS #2 latency and payload comparison |
| `bench.py` | SIS #3 before/after SQL latency and EXPLAIN ANALYZE |
| `docker-compose.yml` | Primary, streaming replica, PgBouncer |
| `pool_demo.py` | Demonstration of database connection pooling |
| `docs/SIS2_NOTES.md`, `docs/SIS3_REPORT.md`, `docs/DEFENSE_NOTES.md` | Explanation and defense notes |

## Technical notes

- The schema creates **15 day partitions** centered on the startup day (14 days including today, plus tomorrow). For longer running deployments, automate rolling partition creation and retention.
- Duplicate submission IDs remain globally unique in `submission_keys`, even though score history is partitioned by date.
- Kafka/Redis were part of the original design, but are **not running** in this combined SIS #2/#3 exercise. `outbox_events` is the future Kafka relay integration point.
- No benchmarks are fabricated. Run the commands above on your machine and include generated CSV and query-plan results in your submission.
- Docker Compose uses local-development passwords and binds its ports only to localhost.

Stop services with `docker compose down`. This keeps the PostgreSQL volume; `docker compose down -v` would delete the database volumes.
