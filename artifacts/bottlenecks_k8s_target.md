# Load test and bottleneck analysis for k8s_target

Run `a620c2bf86` used `http://leaderboard-api:8000` with 100 seeded players and up to 500 requests in flight.
The offer window lasted 60s. Elapsed time including the completion tail was 61.47s.
The measured interval started at `2026-12-05T02:36:55.249+00:00`.

## Throughput

- Configured offer of **7000 req/s** (5000 writes + 2000 reads).
- The generator scheduled 420,000 requests and issued 14,476. Of 14,476 requests that completed, 73 failed.
- Achieved successful rate of **234.31 req/s** across all operations.
- The generator dropped 171,940 requests at its in-flight cap and missed the scheduled window for 233,584 requests.

## Response latency and errors

Latency percentiles use successful requests. Error rates use completed requests.

| Operation | Completed | Success RPS | Errors | Error rate | p50 ms | p95 ms | p99 ms |
|---|---:|---:|---:|---:|---:|---:|---:|
| write | 10,374 | 167.92 | 52 | 0.50% | 1416.225 | 6067.332 | 9015.077 |
| top | 2,044 | 33.09 | 10 | 0.49% | 1406.705 | 6142.41 | 9722.454 |
| rank | 2,058 | 33.3 | 11 | 0.53% | 1389.206 | 6032.111 | 9489.273 |

## Bottleneck observations

- Successful throughput reached 3.3% of the configured rate.
- Requests filled the in-flight limit. Slow completions can cause this even with spare generator CPU. Compare client and API utilization under the same workload to isolate the cause.
- The generator event loop missed scheduled request windows. The application received a lower load than the configured target.
- The write p99 of 9015.077 ms missed the under-50 ms target.
- write request outcomes were 200 × 10322, ConnectTimeout × 52.
- The top p99 of 9722.454 ms missed the under-50 ms target.
- top request outcomes were 200 × 2034, ConnectTimeout × 10.
- The rank p99 of 9489.273 ms missed the under-50 ms target.
- rank request outcomes were 200 × 2047, ConnectTimeout × 11.

## Measurements to correlate with the run

- Collect API CPU, memory and replica counts with `kubectl -n leaderboard top pods` and `kubectl -n leaderboard get hpa -w`.
- Track PostgreSQL wait events and outbox backlog using `SELECT count(*) FROM outbox_events WHERE published_at IS NULL`.
- Check Kafka consumer group `leaderboard-redis-v1` lag and Redis memory and ranking cardinality.
- Repeat on the same hardware with the same number of players and generator settings to compare percentiles and throughput.
