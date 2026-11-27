# SIS #3 — Database Tuning Report

**Project:** Live Game Leaderboard  
**Target workload:** 5,000 score writes/sec, 2,000 leaderboard reads/sec, 10 million players  
**Target:** p99 API response time below 50 ms (a requirement to test at production scale, not a measurement achieved by this assignment).  
**Database:** PostgreSQL 17, Python 3, PgBouncer; local read replica in Docker.

## 1. Functional requirements and query patterns

The database must durably record scores, provide top-N and player lookups, prevent duplicate submissions, and store submission history. A player's best score never decreases. Ranking ties use descending `player_id`, consistent with the earlier Python leaderboard. Important queries: top 10/100 players, lookup by player ID, audit a player's recent submissions, aggregate a day's submissions, and upsert a score. Accurate rank among 10 million players is still handled by Redis in the original production design; a SQL count-ranking query is benchmarked here only to show its cost.

## 2. Baseline versus tuned design

| Concern | Before | After | Reason |
|---|---|---|---|
| Best score | `baseline_scores` with primary key on player_id | `player_scores` with primary key and `idx_player_scores_rank(best_score DESC, player_id DESC)` | Fast ordered top-N and deterministic ties |
| Score history | One `baseline_submissions` table | `score_submissions` partitioned by `submitted_at` (daily) | Prune irrelevant days and simplify retention |
| History access | No player/date index | `(player_id, submitted_at DESC)` on partitioned parent (creates local partition indexes) | Fetch recent submissions efficiently |
| Idempotency | Submission ID uniqueness in baseline log | Global `submission_keys(submission_id PRIMARY KEY)` | Partitioned history cannot enforce globally unique submission IDs without including the partition key |
| Score acceptance | Simple best-score UPSERT | `accept_score()` with atomic score + idempotency key + audit + outbox in one transaction | Durable, retry-safe application writes |
| Async ranking | Not integrated | `outbox_events` provides reliable events to a future Kafka relay | Match SIS #1, avoid lost DB-to-Kafka event |

The tuned design has **more indexes**, which improve reads but consume space and add write overhead; the before/after upsert benchmark captures that trade-off.

## 3. Schema choice

- `player_scores(player_id TEXT PRIMARY KEY, best_score BIGINT, updated_at)` holds one current best score per player, avoiding sorting a growing history table.
- `score_submissions` holds immutable audit history and is partitioned daily on a `TIMESTAMPTZ` field. Time filters are required for partition pruning.
- `submission_keys` guarantees global idempotency even though PostgreSQL requires partition keys to participate in unique constraints on the partitioned table. Removing old keys reduces storage but also reduces the period during which duplicate detection is guaranteed.
- `outbox_events` is committed with scores in the `accept_score()` function. A separate asynchronous relay and Kafka are **not implemented in this SIS #3 demo**.
- `CHECK (score >= 0)` enforces basic score validity. Authentication and anti-cheat remain application responsibilities.

## 4. Index tuning and EXPLAIN ANALYZE

The benchmark executes `EXPLAIN (ANALYZE, BUFFERS, VERBOSE, SETTINGS)` on five queries in each schema, recording the **real query plans** to `artifacts/explain_before_after.txt`. The key differences to look for:

**Top-N:** Without score-order index, PostgreSQL will generally scan many rows and perform a top-N sort. With `idx_player_scores_rank`, PostgreSQL can read the correct ordering directly using an index scan (the actual chosen plan depends on statistics and table size). The leaderboard query is `ORDER BY best_score DESC, player_id DESC LIMIT 10`.

**Player lookup:** Both before and after use a primary key, so both can use a fast index lookup. This is a control: tuning should not necessarily improve every query.

**Daily history:** The baseline typically scans the full monolithic history table; the partitioned version can prune 13 unrelated day partitions and scan just today's partition. This is visible in EXPLAIN (few relevant partition scan nodes).

**Recent player history:** The tuned partitioned table uses local `(player_id, submitted_at DESC)` indexes, helping index-based lookups inside each surviving partition. A missing time bound may require searching all partitions.

**Rank:** A COUNT of players whose scores are higher may still examine many index entries. This design explicitly leaves global real-time rank to Redis Sorted Sets.

**How to report gains:** `artifacts/MEASURED_REPORT.md` is generated automatically with real before/after p95 and p99 and calculated percentage change. Cite EXPLAIN scan nodes, execution times, and `Buffers: shared hit/read` for the relevant improvement. Never claim an index is used without checking the plan.

## 5. Partitioning

The code creates **14 daily partitions** for current/past days plus a partition for tomorrow. New daily partitions must be created automatically in production. At 5,000 sustained submissions/s, the upper-bound arrival rate is **432 million submissions/day**, so retention, storage capacity and future partitions need serious planning. The demo uses 280,000 mock history rows and measures pruning, not full-scale storage costs. Detaching or dropping old partitions can be far cheaper than deleting enormous numbers of history rows individually.

Partitioning is most helpful when the query has a time-range predicate. It is not automatically faster for unbounded queries or random lookups.

## 6. Read replicas

The Docker Compose topology includes a **primary on localhost:5432** and a **read-only streaming replica on localhost:5433** initialized with `pg_basebackup -R` and started in standby mode. PostgreSQL copies WAL changes from primary to replica. `bench.py` verifies `pg_is_in_recovery()` on the replica and runs top-N/lookup read samples there. Read replicas can offload traffic and improve total read capacity, but do not inherently decrease a single query's latency. Streaming replication is asynchronous by default, so lag and read-after-write consistency must be considered. Primary handles all authoritative writes.

Verification commands:

```sql
-- On primary
SELECT application_name, state, sync_state FROM pg_stat_replication;
-- On replica
SELECT pg_is_in_recovery(); -- must be true
```

## 7. Connection pooling

PgBouncer listens on **localhost:6432**, forwarding to the primary. It uses `pool_mode=transaction`, `default_pool_size=20`, and `max_client_conn=300`. Many short client transactions can reuse a smaller number of PostgreSQL server connections. `pool_demo.py` opens 30 client connections directly and through PgBouncer, then prints observed PostgreSQL backend counts. `bench.py` also measures read queries through the pool.

Benefits include reduced backend connection churn, predictable DB connection pressure and simpler horizontal scale of stateless services. Drawbacks: session state, session-level prepared statements and long transactions can be incompatible with transaction pooling. The benchmark disables driver-side preparation for pooled connections. Pooling isn't guaranteed to improve individual-query latency.

## 8. Reproducible before/after performance results

Run:

```bash
docker compose up -d --build
docker compose exec -T primary psql -U leaderboard -d leaderboard < sql/01_schema.sql
python3 seed.py --players 100000 --events 280000
python3 bench.py --calls 250 --workers 8
python3 pool_demo.py
```

The benchmark measures these query types (250 samples each by default, 8 clients): `top10`, `player_lookup`, `history_day`, `history_player`, `rank`, `upsert`. It exports:

1. `artifacts/benchmarks.csv` — per-case mean, p50, p95, p99 and observed RPS.
2. `artifacts/explain_before_after.txt` — true PostgreSQL execution plans.
3. `artifacts/MEASURED_REPORT.md` — automatically filled before/after p95/p99 table and explanation of likely gains/regressions.

**Measured values:** Not prefilled. This environment does not provide a running PostgreSQL/Docker server, so p95/p99 must be collected by running the included commands. Reporting imaginary numbers would invalidate the benchmark. Use the measured output when submitting.

### Interpreting the results

- If `top10` improves, point to `Index Scan` versus `Seq Scan` / `Sort` in EXPLAIN.
- If `history_day` improves, point to partition pruning (only today's child scanned).
- If `history_player` improves, point to the partition-local composite index and fewer scanned rows.
- `player_lookup` may have similar latency because both schemas use a primary key.
- `upsert` might regress because maintaining the additional ranking index costs work.
- Replica and PgBouncer performance should be described as **isolation and capacity improvements**, not guaranteed single-query latency gains.

## 9. Limitations and production next steps

A 100,000-player local database benchmark is not a verification of the 10-million-player, 5,000 write RPS, 2,000 read RPS or 50 ms p99 production requirements. A full performance claim would require 10 million players, suitable history volume, 7,000 RPS mixed load, sustained runs, failure tests, and end-to-end API timings, separately tracking primary write latency, replica lag, Redis ranking freshness and error rate. Redis remains the right tool for live global rank; PostgreSQL is the durable source of truth.

**Security:** Docker passwords here are development-only, ports bind to localhost, and neither TLS nor secrets management is configured. This is a laboratory deployment, not a deployable public production system.

## 10. References

- [PostgreSQL 17: EXPLAIN](https://www.postgresql.org/docs/17/sql-explain.html)
- [PostgreSQL 17: Table partitioning](https://www.postgresql.org/docs/17/ddl-partitioning.html)
- [PostgreSQL 17: pg_basebackup](https://www.postgresql.org/docs/17/app-pgbasebackup.html)
- [PostgreSQL 17: Streaming replication](https://www.postgresql.org/docs/17/warm-standby.html)
- [PgBouncer documentation](https://www.pgbouncer.org/config)
