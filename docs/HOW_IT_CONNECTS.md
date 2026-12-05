# How SIS #2 and SIS #3 are integrated

This describes the SIS #3 implementation. The [SIS #4 report](SIS4_REPORT.md) covers the Redis and Kafka integration.

**Only one leaderboard exists.** `server.py` no longer contains an in-memory `scores` or `submissions` dictionary. All three API operations use `db.py`, and `db.py` queries the same `player_scores` table used in SIS #3.

| What player does | gRPC method | REST endpoint | Shared PostgreSQL SQL |
|---|---|---|---|
| Submit score | `SubmitScore` | `POST /score` | `accept_score(id, player, score)` |
| See top players | `GetTop` | `GET /top?n=N` | `ORDER BY best_score DESC, player_id DESC LIMIT N` |
| See rank | `GetRank` | `GET /rank?player_id=P` | Count score/ID pairs above target |

**Durable write:** `accept_score` saves the best score, globally unique submission key, immutable event-history row, and outbox row in one transaction. `submission_keys` allows safe retries across both protocols, even after a Python server restart.

**Tuned read:** `player_scores` has a descending composite B-tree index to optimize top-N. The exact same table is inspected by the SIS #3 `EXPLAIN ANALYZE` benchmark. The slower baseline schema exists **only for tuning comparisons**, never for normal API reads/writes.

**Read replica:** An optional streaming replica is supplied for SIS #3. The API defaults to primary reads through PgBouncer so its gRPC/REST benchmark can observe committed scores immediately. With replica reads enabled, results can be stale until WAL catches up.

**Transport benchmark:** `benchmark.py` measures end-to-end request latency through network, Python handlers, pooled PostgreSQL, and back. Both protocols share the same database functions. Payload bytes are serialized messages, not full on-wire HTTP frame sizes.

**SQL tuning benchmark:** `bench.py` bypasses the API and directly compares `baseline_scores` / `baseline_submissions` against `player_scores` / partitioned `score_submissions`, including `EXPLAIN ANALYZE`, p95/p99, and replica/pooling measurements.

**Not included:** Kafka event relay and Redis rank materialization. `outbox_events` records events for future Kafka integration; the live ranking here is PostgreSQL SQL and may not achieve the original 10M-player p99 target.
