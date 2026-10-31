# SIS #2 — Minimal Python Leaderboard

This is a **small protocol demo**, using **gRPC (HTTP/2 + Protocol Buffers)** with a **REST/JSON baseline**. It has just three operations:

- `SubmitScore`: record a player's highest score.
- `GetTop`: get the best N players (1 to 100).
- `GetRank`: find one player's one-based position.

It also has submission-ID **idempotency**, client **250 ms timeouts** and **up to 3 attempts** with brief backoff for retryable failures. Equal scores use player ID descending as the tie-breaker.

## Run

Python 3.10+ recommended. From inside this folder:

```bash
python -m pip install -r requirements.txt
python -m grpc_tools.protoc -I. --python_out=. --grpc_python_out=. leaderboard.proto
python server.py
```

In **another terminal**, while the server is running:

```bash
python benchmark.py
```

The benchmark prints results and saves `results.csv` with **real measured p50, p95, p99 and protobuf/JSON message body sizes** for all three operations. It uses 50 sequential requests per operation per protocol. REST GET request body sizes are 0 because parameters are in the URL. Headers, framing and network overhead are excluded.

You can also test the REST API manually:

```bash
curl -X POST http://127.0.0.1:8000/score -H 'Content-Type: application/json' -d '{"submission_id":"abc1","player_id":"alice","score":100}'
curl 'http://127.0.0.1:8000/top?n=5'
curl 'http://127.0.0.1:8000/rank?player_id=alice'
```

## What to say for the assignment

**Protocol:** gRPC/HTTP2 with Protocol Buffers. **Baseline:** REST/JSON over HTTP/1.1. gRPC defines methods using `leaderboard.proto`, uses a 250 ms per-call deadline, and retries transient failures. Repeated score submissions reuse the same ID to avoid applying an operation twice. Compare latency and serialized message sizes using the generated CSV.

**Scope:** Only the *service interface* is implemented. A Python dictionary replaces PostgreSQL + Kafka + Redis for a simple local comparison. Rankings are sorted in memory; this is **not** a production system for 10 million players, and the benchmark **does not prove** 5,000 writes/s, 2,000 reads/s or p99 under 50 ms at the required load. The included `results.csv` is a local example run; repeat the benchmark on your own machine.

**Note:** The original SIS #2 screenshot says **Java**. Obtain instructor approval to submit this Python implementation. It also assumes gRPC was the protocol selected in SIS #1.
