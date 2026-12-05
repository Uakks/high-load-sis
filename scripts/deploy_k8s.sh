#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
if [[ ! -f k8s/dev-secrets.env ]]; then
  echo "Create k8s/dev-secrets.env from k8s/dev-secrets.example.env first" >&2
  exit 1
fi
# Prerequisites: kubectl context, locally available leaderboard-sis4:local image,
# and an installed Metrics Server for resource-based HPA.
kubectl apply -f k8s/namespace.yaml
kubectl -n leaderboard create secret generic leaderboard-secrets \
  --from-env-file=k8s/dev-secrets.env --dry-run=client -o yaml | kubectl apply -f -
kubectl -n leaderboard apply -f k8s/postgres.yaml -f k8s/redis.yaml -f k8s/kafka.yaml
kubectl -n leaderboard rollout status statefulset/postgres --timeout=180s
# Initialize the schema before starting the API, relay, or worker.
cat sql/01_schema.sql sql/04_sis4_outbox.sql | kubectl -n leaderboard exec -i postgres-0 -- \
  psql -U leaderboard -d leaderboard -v ON_ERROR_STOP=1 --single-transaction -f -
kubectl -n leaderboard rollout status statefulset/redis --timeout=180s
kubectl -n leaderboard rollout status statefulset/kafka --timeout=240s
# Re-run the idempotent setup if Kafka storage was recreated or the last Job failed.
kubectl -n leaderboard delete job kafka-topics --ignore-not-found
kubectl -n leaderboard apply -f k8s/kafka-topics.yaml
kubectl -n leaderboard wait --for=condition=complete job/kafka-topics --timeout=180s
kubectl -n leaderboard apply -f k8s/application.yaml -f k8s/hpa.yaml -f k8s/partition-cronjob.yaml
kubectl -n leaderboard rollout status deployment/leaderboard-api --timeout=180s
kubectl -n leaderboard rollout status deployment/leaderboard-rank-worker --timeout=180s
kubectl -n leaderboard rollout status deployment/leaderboard-outbox-relay --timeout=180s
kubectl -n leaderboard get pods,hpa
