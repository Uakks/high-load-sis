# SIS #2 — Protocol implementation

The integrated program exposes **the same PostgreSQL-backed service** using two transports:

- **gRPC/HTTP2/Protobuf** on localhost:50051, using `leaderboard.proto`, `server.py` and generated Python stubs.
- **REST/JSON** on localhost:8000, using `RestHandler` in `server.py`.

Both handlers call the same functions in `db.py`: `submit()`, `top()`, `rank()`.
The SQL `accept_score()` function uses `submission_keys` for **durable idempotency**. A request with an already-used ID and identical fields returns the first response; a conflicting payload is rejected. It stores a best-score row, partitioned submission history and an outbox event atomically.

`benchmark.py` calls each protocol for `submit`, `top`, `rank`, measuring request/response body bytes and local end-to-end latency. It retries selected transient errors and sets a **1 s per-attempt deadline**. It writes **actual**, not estimated, p50/p95/p99 values to `results.csv`.

To test idempotency and that both protocols share one database, run `python smoke.py` after starting the server. Unlike the prior SIS #2 prototype, accepted scores persist across server restarts.

## Limitations

- The assignment screenshot says **implement in Java**. This implementation is Python and needs instructor approval for the language change.
- gRPC uses an insecure local connection; not suitable for public exposure without TLS, authentication, abuse prevention, etc.
- `benchmark.py` runs sequentially and primarily compares **protocol overhead on top of real database work**. It is not a 7,000 RPS load test or a standalone measurement of transport framing / wire sizes.
- `rank()` uses a PostgreSQL `COUNT` query and may be slow for 10 million players. The production architecture uses Redis Sorted Sets for fast global ranking.
- Reads default to the primary to avoid replica lag. Setting `READ_DSN` to replica makes results eventually consistent.
