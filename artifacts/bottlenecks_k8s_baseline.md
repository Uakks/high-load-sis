# Load test and bottleneck analysis for k8s_baseline

Run `fe1c4e40fc` used `http://leaderboard-api:8000` with 100 seeded players and up to 100 requests in flight.
The offer window lasted 15s. Elapsed time including the completion tail was 15.035s.
The measured interval started at `2026-12-05T02:35:53.800+00:00`.

## Throughput

- Configured offer of **200 req/s** (100 writes + 100 reads).
- The generator scheduled 3,000 requests and issued 2,930. Of 2,930 requests that completed, 0 failed.
- Achieved successful rate of **194.88 req/s** across all operations.
- The generator dropped 0 requests at its in-flight cap and missed the scheduled window for 70 requests.

## Response latency and errors

Latency percentiles use successful requests. Error rates use completed requests.

| Operation | Completed | Success RPS | Errors | Error rate | p50 ms | p95 ms | p99 ms |
|---|---:|---:|---:|---:|---:|---:|---:|
| write | 1,465 | 97.44 | 0 | 0.00% | 43.351 | 52.281 | 96.613 |
| top | 733 | 48.75 | 0 | 0.00% | 42.615 | 51.479 | 94.631 |
| rank | 732 | 48.69 | 0 | 0.00% | 42.588 | 48.37 | 77.851 |

## Bottleneck observations

- Successful throughput reached 97.4% of the configured rate.
- The generator event loop missed scheduled request windows. The application received a lower load than the configured target.
- The write p99 of 96.613 ms missed the under-50 ms target.
- The top p99 of 94.631 ms missed the under-50 ms target.
- The rank p99 of 77.851 ms missed the under-50 ms target.

## Measurements to correlate with the run

- Collect API CPU, memory and replica counts with `kubectl -n leaderboard top pods` and `kubectl -n leaderboard get hpa -w`.
- Track PostgreSQL wait events and outbox backlog using `SELECT count(*) FROM outbox_events WHERE published_at IS NULL`.
- Check Kafka consumer group `leaderboard-redis-v1` lag and Redis memory and ranking cardinality.
- Repeat on the same hardware with the same number of players and generator settings to compare percentiles and throughput.
