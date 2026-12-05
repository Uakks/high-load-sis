# Load test and bottleneck analysis for k8s_tuned_target

Run `824be0a6b7` used `http://leaderboard-api:8000` with 400 seeded players and up to 224 requests in flight.
The offer window lasted 60.006s. Elapsed time including the completion tail was 60.181s.
The measured interval started at `2026-12-05T02:39:06.210+00:00`.
4 workers ran concurrently, with 0.006s between their start times and 59.994s of common offer time.

## Throughput

- Configured offer of **7000 req/s** (5000 writes + 2000 reads).
- The generator scheduled 420,000 requests and issued 79,316. Of 79,316 requests that completed, 0 failed.
- Achieved successful rate of **1317.96 req/s** across all operations.
- The generator dropped 235,721 requests at its in-flight cap and missed the scheduled window for 104,963 requests.

## Response latency and errors

Latency percentiles use successful requests. Error rates use completed requests.

| Operation | Completed | Success RPS | Errors | Error rate | p50 ms | p95 ms | p99 ms |
|---|---:|---:|---:|---:|---:|---:|---:|
| write | 56,347 | 936.29 | 0 | 0.00% | 110.702 | 461.366 | 802.183 |
| top | 11,321 | 188.12 | 0 | 0.00% | 108.09 | 467.496 | 766.22 |
| rank | 11,648 | 193.55 | 0 | 0.00% | 106.304 | 452.157 | 790.895 |

## Bottleneck observations

- Successful throughput reached 18.8% of the configured rate.
- Requests filled the in-flight limit. Slow completions can cause this even with spare generator CPU. Compare client and API utilization under the same workload to isolate the cause.
- The generator event loop missed scheduled request windows. The application received a lower load than the configured target.
- The write p99 of 802.183 ms missed the under-50 ms target.
- The top p99 of 766.22 ms missed the under-50 ms target.
- The rank p99 of 790.895 ms missed the under-50 ms target.

## Measurements to correlate with the run

- Collect API CPU, memory and replica counts with `kubectl -n leaderboard top pods` and `kubectl -n leaderboard get hpa -w`.
- Track PostgreSQL wait events and outbox backlog using `SELECT count(*) FROM outbox_events WHERE published_at IS NULL`.
- Check Kafka consumer group `leaderboard-redis-v1` lag and Redis memory and ranking cardinality.
- Repeat on the same hardware with the same number of players and generator settings to compare percentiles and throughput.
