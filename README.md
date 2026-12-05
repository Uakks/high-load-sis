# Live Game Leaderboard — SIS #2 + SIS #3 + SIS #4

**Python 3.12**, gRPC + REST, PostgreSQL 17 primary/replica, PgBouncer, Redis exact-order ranking, Kafka KRaft, transactional outbox, Kubernetes/HPA and real concurrent load-test tooling. This is a continuation of the same project, not a disconnected example.

The reference design separates durable score submission from asynchronous ranking updates. PostgreSQL commits the score and outbox event, Kafka carries the event, and Redis serves the ranked view. The [architecture comparison](docs/ARCHITECTURE_COMPARISON.md) maps the Excalidraw design to this implementation.

> **Submission language note:** SIS #2 originally specified Java; you requested Python. Obtain instructor approval if Java is still compulsory.
>
> **Environment note:** The development stack uses **sample-only passwords**, plaintext Kafka and local ports; it is not production-secure. See `docs/SIS4_REPORT.md` for limitations.

## Assignment coverage

| Assignment | Implemented | Files |
|---|---|---|
| SIS #2 communication | REST/JSON and gRPC/protobuf, retries, timeout and serialized size benchmark | `server.py`, `leaderboard.proto`, `benchmark.py`, `smoke.py` |
| SIS #3 data | Durable score SQL function, idempotency, partitioned history, indexes, streaming replica, PgBouncer, SQL plans | `sql/`, `db.py`, `bench.py`, `verify.py`, `seed.py`, `replica/`, `pgbouncer/` |
| SIS #4 caching | Redis sorted-set top-N and rank, atomic monotonic Lua, SQL fallback and circuit breaker | `ranking.py`, `cache.py`, `rank_worker.py` |
| SIS #4 async | PostgreSQL transactional outbox, leased relay, Kafka topics, worker manual offsets and dead-letter topic | `outbox_relay.py`, `rank_worker.py`, `sql/04_sis4_outbox.sql` |
| SIS #4 resilience | retries/replay, bounded pools, `/healthz` + `/readyz`, partition upkeep | `server.py`, `partition_maintenance.py`, `k8s/` |
| SIS #4 scale-out | Docker Compose stack and Kubernetes API autoscaling with Metrics Server | `docker-compose.yml`, `Dockerfile`, `k8s/hpa.yaml` |
| SIS #4 measurements | Concurrent offered-load benchmark + calculated bottleneck report | `load_test.py`, `analyze_load.py`, `artifacts/` |

### Request flow

```text
REST :8000 / gRPC :50051
       |
       v
  server.py -> db.py ---------> PostgreSQL primary (committed score + outbox)
                  |                       |
             cache.py                    v
                  |                outbox_relay.py
                  v                       |
                Redis <--- rank_worker.py <--- Kafka score-updates
                  ^       (manual ACK after Redis)
                  |
           SQL fallback on unavailable / not-ready Redis
```

The API **synchronously confirms a durable PostgreSQL write**, but cached rankings are **eventually consistent** through Kafka. Duplicate submission IDs never apply a second update. Redis supports exact signed-int64 nonnegative values using padded lexicographic ZSET members instead of floating-point scores.

## Option A — full Docker stack (recommended first)

Use Docker Compose v2 with Docker running and Python 3.12 for the host tools. The local ports are `5433` for the primary, `5436` for the replica, `6432` for PgBouncer, `6380` for Redis, `29092` for Kafka, `8000` for REST and `50051` for gRPC. Override the host Redis port with `REDIS_HOST_PORT` if needed. Containers connect to Redis on `redis:6379`.

**1. Start services:**

```bash
docker compose up -d --build
docker compose ps
docker compose logs -f rank-worker outbox-relay
```

The Compose stack includes the API, so **do not also start `python server.py` on the same host ports**. The `api` service is already serving REST on `http://127.0.0.1:8000` and gRPC on `127.0.0.1:50051`.

The `db-migrate` service applies the schema and outbox migration automatically for both new and existing PostgreSQL volumes before starting application services. Check `docker compose logs db-migrate` if a migration fails. If your existing database uses custom credentials, set the matching credentials in Compose before upgrading.

**2. Install the host tools and run the checks**

```bash
python3.12 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
python -m unittest discover -s tests -v
python verify.py
python smoke.py --verify-redis
```

`verify.py` rolls back its PostgreSQL writes. `smoke.py` writes a unique player through both APIs and checks both scores directly in Redis before comparing API responses. Set `REDIS_URL` if you override the host port.

**3. Check the Redis and Kafka pipeline**

```bash
curl http://127.0.0.1:8000/healthz
curl http://127.0.0.1:8000/readyz
curl http://127.0.0.1:8000/top?n=5
docker compose exec redis redis-cli ZCARD leaderboard:v1:rankings
docker compose exec primary psql -U leaderboard -d leaderboard -c "SELECT count(*) FROM outbox_events WHERE published_at IS NULL;"
docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 --describe --group leaderboard-redis-v1
```

A short-lived pending outbox count or Kafka consumer lag is normal; a continuously growing one means the async pipeline cannot keep up. A newly bootstrapped Redis index is marked ready only **after** being rebuilt from PostgreSQL.

**4. Exercise Redis fallback on development data**

```bash
docker compose stop redis
curl 'http://127.0.0.1:8000/top?n=5'   # should fall back to PostgreSQL
docker compose start redis
# the worker may restart/rebuild its Redis projection; check its logs
docker compose logs --tail=60 rank-worker
```

Run on development data only. Kafka outage simulation: `docker compose stop kafka` → submit a score (PostgreSQL must still accept it) → `docker compose start kafka`; the outbox relay eventually drains and the worker catches up. The Kafka single broker is not highly available.

### SIS #3 existing benchmarks

The older scripts still work against the local ports above:

```bash
python benchmark.py --calls 100  # API gRPC vs REST latency
python pool_demo.py              # PgBouncer vs direct PostgreSQL
```

For destructive SIS #3 DB seeding, **stop the SIS #4 pipeline first** and rebuild Redis after it:

```bash
docker compose stop api rank-worker outbox-relay
python seed.py --players 10000 --events 28000   # TRUNCATES test datasets!
python bench.py --calls 100 --workers 4
docker compose start api rank-worker outbox-relay
```

SIS #3's `bench.py` writes query plans and measured before/after data into `artifacts/`; it is **not** the 7,000 RPS SIS #4 load test.

## Option B — Kubernetes / HPA

Prerequisites: `kubectl`, a running local cluster (e.g. **kind** or **minikube**), a **default StorageClass** for PVCs, and **Metrics Server** for CPU HPA. This demonstration deploys one PostgreSQL primary, one Kafka broker, one Redis instance, the API (2–6 replicas), relay, worker and partition CronJob. Docker Compose's replica and PgBouncer are **not** included in the minimal K8s stack; API pods have a bounded Psycopg connection pool (`DB_POOL_MAX=8`).

**1. Build and load the application image:**

```bash
docker build -t leaderboard-sis4:local .
# If using kind, e.g. cluster named 'kind':
kind load docker-image leaderboard-sis4:local --name kind
# OR, if using minikube:
# minikube image load leaderboard-sis4:local
```

**2. Prepare a local development Secret.** Don't commit `k8s/dev-secrets.env`:

```bash
cp k8s/dev-secrets.example.env k8s/dev-secrets.env
# Edit POSTGRES_PASSWORD and the matching password in POOL_DSN / PRIMARY_DSN
```

**3. Deploy and initialize schema:**

```bash
bash scripts/deploy_k8s.sh
kubectl -n leaderboard get pods
kubectl -n leaderboard get hpa
kubectl -n leaderboard top pods       # requires Metrics Server
```

The script creates the namespace and Secret, waits for the data services, initializes the PostgreSQL schema and Kafka topics, and then deploys the application and HPA. If the pods show `ImagePullBackOff`, load the image into the cluster. If HPA shows `<unknown>` for CPU usage, check that Metrics Server can scrape the cluster nodes.

**4. Access API locally and verify:**

```bash
kubectl -n leaderboard port-forward svc/leaderboard-api 8000:8000 50051:50051
# In another terminal:
python smoke.py
```

**5. Observe pod scaling:**

```bash
kubectl -n leaderboard get hpa leaderboard-api-hpa --watch
kubectl -n leaderboard get deployment leaderboard-api --watch
kubectl -n leaderboard top pods
```

When the load raises CPU utilization above the 65% target, the HPA may increase API pods up to 6, provided Metrics Server reports valid data and the cluster has enough resources. CPU-based scaling may NOT react to I/O-bound request saturation.

## Actual load test and analysis (SIS #4 requirement)

The load generator creates test players before the timed interval and records successful throughput, response latency, errors and drops. Run it directly against Docker Compose.

```bash
python load_test.py --writes 100 --reads 100 --duration 30 --label warmup
python load_test.py --writes 1000 --reads 400 --duration 60 --inflight 300 --label medium
python load_test.py --writes 5000 --reads 2000 --duration 60 --inflight 500 --label target
python analyze_load.py artifacts/load_target.json
```

For Kubernetes, run the generator inside the cluster against the Service so requests reach the API replicas through the same endpoint. Use a port-forward for smoke tests against a single pod.

```bash
kubectl -n leaderboard run sis4-load --restart=Never --image=leaderboard-sis4:local \
  --image-pull-policy=IfNotPresent --command -- sleep 1800
kubectl -n leaderboard wait --for=condition=Ready pod/sis4-load --timeout=60s
kubectl -n leaderboard exec sis4-load -- python load_test.py --url http://leaderboard-api:8000 \
  --writes 5000 --reads 2000 --duration 60 --inflight 500 --label target --output /tmp/load
kubectl -n leaderboard cp sis4-load:/tmp/load/. artifacts/
python analyze_load.py artifacts/load_target.json
```

Each trial produces these files.

```text
artifacts/
  load_target.json          # achieved throughput, p50/p95/p99, failures, drops
  load_target.csv           # per-request status and latency
  bottlenecks_target.md     # findings derived from measured results
```

The `--writes` and `--reads` rates specify the offered workload. Use the successful RPS and p99 from the output to evaluate throughput and latency. The tool counts both in-flight-cap drops and missed scheduling windows.

The [SIS #4 report](docs/SIS4_REPORT.md) records the Kubernetes trials and bottleneck analysis against the 50 ms p99 and 7,000 requests/sec targets.

## Project structure

```text
server.py, db.py                    REST/gRPC API and authoritative SQL layer
leaderboard.proto, leaderboard_pb2*  gRPC contract / generated bindings
cache.py, ranking.py               Redis reads, circuit breaker, exact sorting / Lua
outbox_relay.py                     PostgreSQL outbox -> Kafka with delivery ACKs
rank_worker.py, rebuild_redis.py    Kafka -> Redis ranking projection
partition_maintenance.py           Daily PostgreSQL history partitions
sql/                                 schema, migration and inspection queries
replica/, scripts/, pgbouncer/      replication scripts, deploy, pooling
Dockerfile, docker-compose.yml      local complete stack
k8s/                                 Kubernetes StatefulSets, Deployments, HPA
benchmark.py, bench.py              earlier SIS #2/#3 benchmarks
load_test.py, analyze_load.py       SIS #4 rate/latency testing and analysis
verify.py, smoke.py, tests/         correctness and integration tests
docs/                                reports and defense notes
```

## Risks to acknowledge in defense

The Kubernetes demo has **single-node Kafka, Redis and PostgreSQL**, so HPA makes the **API horizontally scalable**, but it doesn't create automatic multi-node failover for the databases or broker. Kafka can lag behind PostgreSQL, making cached reads temporarily stale. `rank_worker` intentionally has one replica because its startup rebuild resets the Redis index; scaling consumers safely needs a dedicated bootstrap coordinator. For a production design use authentication/TLS, multiple broker replicas, managed HA databases, observability and real 10-million-user performance tests.
