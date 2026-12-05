# SIS #3 — Defense notes (questions and short answers)

**Q: Why PostgreSQL?**  
We need transactional, durable score acceptance and idempotency. PostgreSQL supports atomic UPSERT, indexes, partitions and replicas.

**Q: Why a separate `player_scores` table?**  
A best-score table has one row per player. Top-N doesn't need to aggregate a potentially huge score submission history.

**Q: What did you index and why?**  
`(best_score DESC, player_id DESC)` matches `ORDER BY` for top-N, so an ordered index scan can avoid sorting all users. `player_id` already has a primary-key index. The partitioned history has local `(player_id, submitted_at DESC)` indexes to locate a player's recent events.

**Q: Why might score writes become slower after indexing?**  
More indexes must be updated on every best-score change. That's the read/write trade-off.

**Q: What is EXPLAIN ANALYZE?**  
It actually executes the SQL and displays the real query plan, row counts, execution time, and buffer activity. We compare before vs after to see whether PostgreSQL uses an index or prunes partitions. EXPLAIN is not a guarantee of API p99; that comes from end-to-end timings.

**Q: Why partition by day?**  
At a sustained 5,000 writes/sec, one day may produce up to 432 million submission events. Daily partitioning enables time-based pruning and cheap retention actions. Partitions must be created ahead of time.

**Q: What is partition pruning?**  
If a query asks only for today's history, PostgreSQL can skip all the other day partitions instead of scanning them.

**Q: Can the partitioned history primary key ensure global submission-ID uniqueness?**  
No: the history PK includes `(submitted_at, submission_id)` because PostgreSQL unique/primary-key constraints on partitioned tables must contain the partition key. A separate `submission_keys` table with `submission_id PRIMARY KEY` enforces global idempotency.

**Q: What is the transactional outbox?**  
It records the score and the future Kafka event in the same SQL transaction. If the application crashes before publishing, an outbox relay can publish it later.

**Q: Why a read replica?**  
It can offload heavy SELECT traffic from the primary. It receives WAL updates asynchronously; it can lag and is not used for writes.

**Q: How did you verify it is a replica?**  
`SELECT pg_is_in_recovery()` returns `true` on the replica; the primary's `pg_stat_replication` lists standby connections.

**Q: What does PgBouncer do?**  
It lets many short-lived client transactions reuse a controlled number of PostgreSQL backend connections. It helps connection pressure, not necessarily individual-query speed.

**Q: What is p95/p99?**  
The 95th and 99th percentile measured latency. At least 95%/99% of measured responses were no slower than that value, using the nearest-rank method.

**Q: Did you achieve 5k writes + 2k reads and p99 < 50 ms for 10M users?**  
No such production claim is made. The included scripts benchmark a configurable local dataset and record actual results. Full-scale workload generation and end-to-end application testing are separate validations.

**Q: Why Redis in SIS #1 but PostgreSQL in SIS #3?**  
PostgreSQL is authoritative for durability and history. Redis Sorted Sets provide efficient real-time global rank. The SQL rank COUNT is included to demonstrate why a large exact rank query can remain expensive.

**Q: Does SIS #3 replace SIS #2?**  
No. SIS #2 compared network protocols in Python. SIS #3 focuses on the database tier. The standalone example is not wired to SIS #2's in-memory service.
