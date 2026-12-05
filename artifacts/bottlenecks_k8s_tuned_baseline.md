# Load test and bottleneck analysis for k8s_tuned_baseline

Run `fdeaf7f7d2` used `http://leaderboard-api:8000` with 100 seeded players and up to 100 requests in flight.
The offer window lasted 15s. Elapsed time including the completion tail was 15.002s.
The measured interval started at `2026-12-05T02:38:47.799+00:00`.

## Throughput

- Configured offer of **200 req/s** (100 writes + 100 reads).
- The generator scheduled 3,000 requests and issued 2,973. Of 2,973 requests that completed, 0 failed.
- Achieved successful rate of **198.17 req/s** across all operations.
- The generator dropped 0 requests at its in-flight cap and missed the scheduled window for 27 requests.

## Response latency and errors

Latency percentiles use successful requests. Error rates use completed requests.

| Operation | Completed | Success RPS | Errors | Error rate | p50 ms | p95 ms | p99 ms |
|---|---:|---:|---:|---:|---:|---:|---:|
| write | 1,486 | 99.05 | 0 | 0.00% | 2.658 | 5.658 | 17.564 |
| top | 743 | 49.53 | 0 | 0.00% | 2.022 | 4.058 | 12.228 |
| rank | 744 | 49.59 | 0 | 0.00% | 1.969 | 3.906 | 13.139 |

## Bottleneck observations

- Successful throughput reached 99.1% of the configured rate.
- The generator event loop missed scheduled request windows. The application received a lower load than the configured target.

## Measurements to correlate with the run

- Collect API CPU, memory and replica counts with `kubectl -n leaderboard top pods` and `kubectl -n leaderboard get hpa -w`.
- Track PostgreSQL wait events and outbox backlog using `SELECT count(*) FROM outbox_events WHERE published_at IS NULL`.
- Check Kafka consumer group `leaderboard-redis-v1` lag and Redis memory and ranking cardinality.
- Repeat on the same hardware with the same number of players and generator settings to compare percentiles and throughput.
