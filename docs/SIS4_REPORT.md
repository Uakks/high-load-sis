# SIS #4 — Scale-out and resilience: Live Game Leaderboard

## Assignment mapping

> Extend the service with caching, asynchronous processing (Kafka) and resilience patterns, deploy it to Kubernetes with horizontal pod autoscaling, run a load test and submit a bottleneck analysis.

The leaderboard keeps durable scores in PostgreSQL, publishes committed submissions to Kafka, and serves top players and individual ranks from Redis. A development deployment runs in Docker Compose or Kubernetes. The workload targets come from the [SIS #3 report](SIS3_REPORT.md).

| Requirement | Implemented in | Verification |
|---|---|---|
| Caching / ranking | `ranking.py`, `cache.py`, `db.py`, `rank_worker.py` | Unit tests, Redis `ZCARD`, REST `/top` & `/rank` |
| Kafka async processing | `outbox_relay.py`, `rank_worker.py`, `score-updates` topic | Outbox pending count, broker consumer group lag |
| Reliability | PostgreSQL atomic outbox, claim leases, retries, Redis circuit breaker/fallback, Kafka manual ACKs, DLQ | `verify.py`, `smoke.py`, failure experiments |
| Kubernetes | `k8s/` StatefulSets, Deployments, Services, Jobs and CronJob | `scripts/deploy_k8s.sh`, `kubectl get pods` |
| HPA | `k8s/hpa.yaml` (`autoscaling/v2`, 2–6 API pods, CPU 65%) | `kubectl get hpa -w` with Metrics Server |
| Load test | `load_test.py`, `analyze_load.py` | Real JSON/CSV report and generated bottleneck report |

## Architecture

The [architecture comparison](ARCHITECTURE_COMPARISON.md) maps the original design to the deployed SIS #4 components.

```mermaid
flowchart TD
    C[Game clients / load test] --> API[REST + gRPC API - HPA 2..6 replicas]
    API --> PGP[PostgreSQL primary - durable score + outbox]
    API --> CACHE[Redis ranking sorted set]
    CACHE -. unavailable / not built .-> PGP
    PGP --> OUT[Outbox relay - leased unpublished rows]
    OUT --> K[Kafka score-updates: 6 partitions]
    K --> W[Ranking worker: manual offset commits]
    W --> CACHE
    W --> D[Kafka dead-letter topic for malformed records]
    PGP --> REP[Streaming read replica - Compose only]
```

**Write path.** `SubmitScore` and `POST /score` call `accept_score()`. One PostgreSQL transaction maintains `player_scores`, unique `submission_keys`, partitioned `score_submissions` and `outbox_events`. The API returns the committed PostgreSQL best score. The relay claims pending rows, publishes them to Kafka and records delivery after broker acknowledgement. A crash between acknowledgement and the database update can cause redelivery. The ranking worker applies the event to Redis before committing its Kafka offset.

**Read path.** `GET /top`, `GET /rank` and equivalent gRPC handlers first ask Redis. A Lua script checks readiness and reads the ranking in the same Redis operation. On Redis timeout, open circuit breaker, missing index, or an unknown player, the API falls back to PostgreSQL. The ranking index is eventually consistent, so a cached player may temporarily show an older score while Kafka catches up.

**Exact ordering.** Redis sorted-set scores use `0` for all members. The member `0000000000000001500:Alice` contains 19 decimal digits, a colon and the player ID. Reverse lexicographic order matches SQL `(best_score DESC, player_id DESC)` and preserves int64 score precision above 2^53. A Lua script atomically compares the old encoded best score and swaps the set member only if the new score is higher. The per-player Redis hash allows O(1) lookup of the member before `ZREVRANK`.

## Resilience patterns

1. **Idempotency:** unique `submission_id`, conflicting reuse rejected; Kafka redeliveries cannot reduce scores because Lua only accepts larger ones.
2. **Transactional outbox:** PostgreSQL guarantees a score update and its event either both commit or both roll back.
3. **At-least-once relay:** short-lived claim leases in SQL and Kafka broker delivery callbacks; uncertain sends are retried, which can cause duplicates.
4. **Kafka worker manual offset commits:** read up to 250 records, pipeline Lua calls, then commit Kafka positions. If Redis fails, the process exits and the orchestrator restarts it; uncommitted events are reprocessed.
5. **Dead-letter topic:** poison JSON/payload records go to `score-deadletter` only after Kafka confirms delivery.
6. **Redis circuit breaker:** after 3 consecutive client errors, pause Redis reads for 5 seconds, then probe Redis with one request while other requests still use SQL. The Redis connection and socket timeouts are 150 ms each.
7. **Kubernetes probes / autoscaling:** `/healthz` checks process liveness; `/readyz` checks PostgreSQL reachability (Redis/Kafka are degradable). HPA scales API 2–6 pods based on CPU with resource requests.
8. **Bounded load generation:** benchmark deliberately drops (and counts) requests beyond its in-flight cap rather than hiding overload in an unbounded queue.
9. **Recovery/rebuild:** the singleton Kafka worker rebuilds the Redis ranking index from PostgreSQL on startup and after Redis restarts. The index serves reads once published as ready. Periodic partition maintenance pre-creates score-history partitions.

## Deployment and validation

- **Docker Compose** runs PostgreSQL primary on host port 5433, the read replica on 5436, PgBouncer on 6432, Redis on 6380 and Kafka on 29092, plus the API, relay, worker and partition maintenance. Run `docker compose up -d --build`. The `db-migrate` service applies the schema and outbox migration before the application starts on fresh and existing databases. `REDIS_HOST_PORT` overrides the default host mapping.
- **Kubernetes:** `k8s/` creates a **single** PostgreSQL primary, a **single** Kafka KRaft broker, a **single** Redis instance, the API, relay, worker, topic-init Job, partition CronJob, and HPA. The Docker Compose replica and PgBouncer are intentionally **not** deployed to the minimal K8s environment; Python uses a bounded connection pool to PostgreSQL. Follow root README for image loading, a local demo Secret and deployment steps.
- **Correctness:** `python -m unittest discover -s tests -v`, `python verify.py`, `python smoke.py`.
- **Status:** `/healthz`, `/readyz`; `kubectl -n leaderboard get pods,hpa`; `kubectl -n leaderboard top pods` if metrics-server is installed.

## Integration results

| Environment and check | Observed result |
|---|---|
| Compose REST, gRPC and SQL | Smoke test with Redis verification and the SQL transaction checks passed. The streaming replica reported standby mode. |
| Compose Redis outage | A higher score committed while Redis was stopped. Rank and top reads returned the PostgreSQL result. After Redis restarted, the cache returned the updated score with exact int64 precision. |
| Compose Kafka outage | A score submission committed while Kafka was stopped and the Redis ranking retained its previous value. After Kafka restarted and the outbox drained, Redis showed the new best score of 9,223,372,036,854,775,807. |
| Kubernetes REST, gRPC and SQL | Smoke test and SQL transaction checks passed on the deployed kind cluster. |
| Kubernetes malformed Kafka event | The worker delivered the original key and payload to `score-deadletter`. A subsequent smoke test passed. |

## Load-test setup

The performance goals are 5,000 score submissions per second, 2,000 ranking reads per second, p99 below 50 ms, and capacity for 10 million players. Reads are evenly split between top 10 and individual rank. The original design also specifies that 99% of ranking updates become visible within one second.

The December 5, 2026 trials used a single-node arm64 kind cluster running Kubernetes v1.34.0 on Docker Desktop 29.2.1, with 8 virtual CPUs and about 7.65 GiB of memory. Metrics Server v0.8.1 supplied resource metrics to HPA. The load generator made HTTP requests from a pod to `http://leaderboard-api:8000`, allowing the Service to route connections to ready API replicas.

Each Python load process seeded 100 test players, waited two seconds, then mixed writes, top reads and rank reads in 10 ms issue windows. Successful-request latency includes client scheduling after issue and HTTP response time. Throughput uses the whole run through the last response or client error. The initial trials used one process with caps of 100, 300 and 500 in-flight requests. The later trials enabled `TCP_NODELAY`. The tuned target used four processes in one generator pod, each scheduled at 1,250 writes and 500 reads per second with 56 requests in flight. Their measured start times were within 6 ms. The aggregate percentiles use the combined successful request samples from all four CSVs.

## Measured results

| Trial | Offer (writes + reads/s) | Time | Successful writes/s | Successful reads/s | p99 write / top / rank (ms) | Failed attempts | Missed windows | In-flight drops |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| [Initial baseline](../artifacts/load_k8s_baseline.json) | 100 + 100 | 15 s | 97.44 | 97.44 | 96.6 / 94.6 / 77.9 | 0 | 70 | 0 |
| [Initial medium](../artifacts/load_k8s_medium.json) | 1,000 + 400 | 30 s | 156.78 | 65.00 | 5,886 / 5,425 / 5,748 | 0 | 22,973 | 12,162 |
| [Initial target](../artifacts/load_k8s_target.json) | 5,000 + 2,000 | 60 s | 167.92 | 66.39 | 9,015 / 9,722 / 9,489 | 73 | 233,584 | 171,940 |
| [Tuned baseline](../artifacts/load_k8s_tuned_baseline.json) | 100 + 100 | 15 s | 99.05 | 99.12 | 17.6 / 12.2 / 13.1 | 0 | 27 | 0 |
| [Tuned target](../artifacts/load_k8s_tuned_target.json) | 5,000 + 2,000 | 60 s | 936.29 | 381.67 | 802.2 / 766.2 / 790.9 | 0 | 104,963 | 235,721 |

The miss and drop columns count individual scheduled requests. Failed attempts are issued requests that returned an error or timed out. The initial target run issued 14,476 of 420,000 offered requests and sustained 234.31 successful requests per second. All 73 failures were client connection timeouts. The tuned target completed all 79,316 issued requests successfully and sustained **1,317.96 successful requests per second**, 18.8% of the scheduled rate. Its combined p99 was 794.8 ms. The 7,000 req/s and 50 ms p99 goals were out of reach in this trial. [Tuned target analysis](../artifacts/bottlenecks_k8s_tuned_target.md)

## Bottleneck analysis

- **Single-process generator capacity.** The initial target run dropped 405,524 requests before sending them. Kubernetes sampled the generator at about one full CPU core while the API HPA reported 23–37% utilization against a 65% target and kept two replicas. The single-process run established an issue-rate limit in the generator, with possible contributions from slow socket completions that kept its in-flight limit full. [Initial target telemetry](../artifacts/k8s_single_telemetry.txt)
- **HTTP keep-alive latency.** Initial baseline median latencies clustered between 42.6 and 43.4 ms across writes and both kinds of reads. Enabling `TCP_NODELAY` reduced those medians to 2.0–2.7 ms on the same offered workload. This is consistent with a delayed ACK interaction when the HTTP server sent response headers and body as separate writes. The tuned baseline achieved 198.17 successful requests per second and met the 50 ms p99 goal on all three operations.
- **API autoscaling under load.** The four load processes used up to 3.53 CPU cores in sampled metrics. The HPA reported 155% utilization and requested five replicas, then reported 245% and requested the maximum of six. All six became ready during the run. The generator still missed 104,963 scheduled requests and dropped 235,721 requests at its in-flight limits. This identifies limits in the combined test setup and shows that the API controller scaled in response to sustained CPU demand. Separate generator hardware and per-request API and database-pool timing would help quantify each component's contribution to the remaining latency. [Tuned target telemetry](../artifacts/k8s_parallel_telemetry.txt)
- **PostgreSQL and pipeline pressure.** Sampled CPU peaked at 561m for PostgreSQL, 441m for Kafka and 62m for Redis. PostgreSQL snapshots included `WalSync`, `WALWrite` and `BufferContent` waits. These are candidates for closer measurement as write load increases. The tuned outbox peaked at 99 pending events in the samples and Kafka recorded 146 consumer records of lag in the mid-run snapshot. Both counts reached zero after load ended. [Tuned target telemetry](../artifacts/k8s_parallel_telemetry.txt)
- **Rank freshness.** After the tuned target, 40 unique writes at 10/s were timed from HTTP acknowledgement to direct Redis visibility, polled every 10 ms. Of these, 34/40 (85%) became visible within one second. The median was 606 ms and the maximum was 1.132 s. The sample missed the design's 99% freshness goal. The consumer's one-second batch wait and the relay's idle polling are plausible contributors. A sustained peak-load test needs commit-to-projection instrumentation. [Freshness measurements](../artifacts/k8s_freshness.json)

## p99 optimization follow-up

The follow-up held six API replicas ready on the same kind cluster and used one Go HTTP load generator for all variants. Each 25-second trial seeded 400 players and capped in-flight requests at 224. End-to-end p99 measures successful requests through complete response reads. The `Server-Timing` header measures time inside REST handlers through response preparation. These comparisons use the Go control trials as their baseline.

| Variant | Offered writes + reads/s | Successful req/s | End-to-end p99 all / write / top / rank (ms) | Handler p99 (ms) | Generator drops |
|---|---:|---:|---:|---:|---:|
| [Control, medium](../artifacts/p99_control_medium.json) | 1,000 + 400 | 1,379.79 | 208.4 / 234.3 / 46.1 / 45.6 | 193.0 | 504 |
| [Conditional upsert, medium](../artifacts/p99_sql_medium.json) | 1,000 + 400 | 1,393.75 | 34.3 / 48.7 / 7.8 / 7.9 | 26.0 | 154 |
| [Conditional upsert and 2 vCPU, medium](../artifacts/p99_cpu_medium.json) | 1,000 + 400 | 1,394.98 | 39.1 / 52.7 / 10.9 / 11.2 | 27.5 | 125 |
| [Control, target](../artifacts/p99_control_target.json) | 5,000 + 2,000 | 4,102.04 | 142.9 / 155.5 / 25.4 / 25.5 | 139.6 | 72,338 |
| [Conditional upsert, target](../artifacts/p99_sql_target.json) | 5,000 + 2,000 | 3,932.73 | 141.7 / 148.0 / 27.4 / 26.3 | 135.7 | 76,621 |
| [Conditional upsert and 2 vCPU, target](../artifacts/p99_cpu_target.json) | 5,000 + 2,000 | 6,508.08 | 79.8 / 86.5 / 43.1 / 40.0 | 63.7 | 12,090 |

All issued requests succeeded. Generator drops combine missed scheduling windows and requests beyond the in-flight cap. The SQL change rewrites the ranking row only when a player's best score increases. It preserves submission history, outbox events, and idempotent retry responses. At 1,400 offered requests/s, it lowered overall p99 from **208.4 to 34.3 ms** at similar throughput. PostgreSQL recorded 24,110 ranking-row updates in the control snapshots and 1,906 with the conditional upsert. [SQL function](../sql/01_schema.sql) · [Follow-up telemetry](../artifacts/k8s_p99_telemetry.txt)

At 7,000 offered requests/s, both one-vCPU trials recorded 248 PostgreSQL throttling periods despite fewer ranking-row updates with the conditional upsert. Raising PostgreSQL's CPU quota in place to two vCPUs brought throttling down to 12 periods. The combined changes achieved **6,508.08 successful requests/s at 79.8 ms overall p99**, with both rank and top-N reads under 50 ms p99. The workload still missed the throughput and write-latency goals. The two-vCPU configuration recorded 39.1 ms overall and 52.7 ms write p99 in the medium trial. These are single trials with 400 active players, and repeated trials would be needed to estimate variability. [Follow-up telemetry](../artifacts/k8s_p99_telemetry.txt)

## Limitations and production hardening

- Development-only plaintext passwords and Kafka/Redis connections. Use Secret management, network policy, TLS/SASL, authentication and least privilege before exposing publicly.
- Kubernetes runs one PostgreSQL primary, one Redis instance and one Kafka broker. StatefulSets and PVCs preserve their data across pod restarts. The Compose replica illustrates streaming replication and would require manual promotion for failover.
- Pod autoscaling applies to the **API only**. The worker is intentionally singleton because its Redis reconstruction deletes index keys. Use a separate bootstrap Job/leader election to scale worker replicas safely.
- During a broker outage, Redis ranking can become stale; cache is a performance projection and PostgreSQL remains authoritative.
- The largest trial exercised 400 active test players on a single node shared with the load generator. Capacity at 10 million players needs repeated runs with realistic history and a separate load tier. Measure Redis memory and PostgreSQL fallback performance at that size.
- Outbox table needs cleanup/retention after events are published, and Kafka requires durable multi-broker settings in production.
- Kubernetes demonstration does not include ingress/TLS, a production-grade Kafka operator or automatic database promotion.
