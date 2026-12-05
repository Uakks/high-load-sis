# Load test and bottleneck analysis for k8s_medium

Run `48a36c2af0` used `http://leaderboard-api:8000` with 100 seeded players and up to 300 requests in flight.
The offer window lasted 30s. Elapsed time including the completion tail was 30.954s.
The measured interval started at `2026-12-05T02:36:15.989+00:00`.

## Throughput

- Configured offer of **1400 req/s** (1000 writes + 400 reads).
- The generator scheduled 42,000 requests and issued 6,865. Of 6,865 requests that completed, 0 failed.
- Achieved successful rate of **221.78 req/s** across all operations.
- The generator dropped 12,162 requests at its in-flight cap and missed the scheduled window for 22,973 requests.

## Response latency and errors

Latency percentiles use successful requests. Error rates use completed requests.

| Operation | Completed | Success RPS | Errors | Error rate | p50 ms | p95 ms | p99 ms |
|---|---:|---:|---:|---:|---:|---:|---:|
| write | 4,853 | 156.78 | 0 | 0.00% | 940.022 | 3690.618 | 5886.15 |
| top | 978 | 31.6 | 0 | 0.00% | 966.736 | 3598.343 | 5424.537 |
| rank | 1,034 | 33.4 | 0 | 0.00% | 954.525 | 3790.082 | 5748.354 |

## Bottleneck observations

- Successful throughput reached 15.8% of the configured rate.
- Requests filled the in-flight limit. Slow completions can cause this even with spare generator CPU. Compare client and API utilization under the same workload to isolate the cause.
- The generator event loop missed scheduled request windows. The application received a lower load than the configured target.
- The write p99 of 5886.15 ms missed the under-50 ms target.
- The top p99 of 5424.537 ms missed the under-50 ms target.
- The rank p99 of 5748.354 ms missed the under-50 ms target.

## Measurements to correlate with the run

- Collect API CPU, memory and replica counts with `kubectl -n leaderboard top pods` and `kubectl -n leaderboard get hpa -w`.
- Track PostgreSQL wait events and outbox backlog using `SELECT count(*) FROM outbox_events WHERE published_at IS NULL`.
- Check Kafka consumer group `leaderboard-redis-v1` lag and Redis memory and ranking cardinality.
- Repeat on the same hardware with the same number of players and generator settings to compare percentiles and throughput.
