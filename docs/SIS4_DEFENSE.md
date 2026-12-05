# SIS #4 defense — concise talking points

**What did you extend?** SIS #2 already has gRPC/REST, SIS #3 added PostgreSQL, indexes, replica and pooling. SIS #4 adds Redis sorted-set ranking, asynchronous Kafka propagation, a resilient outbox relay, Kubernetes manifests, HPA and a concurrent HTTP load test.

**Why Kafka?** PostgreSQL writes commit independently of Redis. Kafka buffers events so ranking updates can happen asynchronously; keyed messages preserve per-player ordering within each partition. It also supports replay after worker failure.

**Why an outbox instead of calling Kafka from the API?** Updating PostgreSQL and publishing Kafka cannot normally be one atomic transaction. An outbox event commits alongside the score and is published later. A relay crash can cause a duplicate, so processing is idempotent.

**Why use Redis?** Redis sorted sets answer top-N and rank operations without scanning PostgreSQL. Encoded fixed-width scores preserve exact int64 ordering and tie-break by player ID; Lua handles out-of-order or duplicate events atomically.

**Why both PostgreSQL and Redis?** PostgreSQL is durable truth; Redis is a rebuildable, eventually-consistent derived view. The API falls back to SQL when Redis is unavailable or not ready.

**What resilience measures are implemented?** Write idempotency, outbox lease/claim recovery, Kafka broker ACKs, manual consumer offset commits, poison-event dead-letter topic, Redis circuit breaker, liveness/readiness probes, bounded database pools and bounded load-generator concurrency.

**What does HPA do?** `autoscaling/v2` monitors average CPU against requests (65%) and adjusts API replicas between 2 and 6. The Metrics Server must be present; CPU scaling is not a guarantee of a 50ms p99.

**How do you test load?** `load_test.py` sends concurrent real REST score updates and ranking reads. It reports achieved successful requests/sec, error rate, client-side drops, p50/p95/p99, and saves JSON/CSV. `analyze_load.py` generates a report based on observed values, not guesses.

**How does the deployment compare with the Excalidraw design?** It implements the durable write and Redis ranking paths on one global board. The [architecture comparison](ARCHITECTURE_COMPARISON.md) covers the API contract, authentication, board scope and failover gaps. The [measured report](SIS4_REPORT.md) records the achieved rates and API latency.

**What about real high availability?** This is a local Kubernetes scale-out demonstration using single Kafka, Redis and PostgreSQL nodes. Full high availability would need replicated broker/Redis/database setups, failover and security hardening.
