"""Kafka -> Redis ranking index. Manual offset commits AFTER idempotent Redis writes."""
import json
import logging
import os
import sys

import psycopg
import redis
from confluent_kafka import Consumer, KafkaError, Producer, TopicPartition

from ranking import HASH_KEY, READY_KEY, ZSET_KEY, encode_member, pipeline_upserts

logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO"))
log = logging.getLogger("ranking-worker")
PRIMARY = os.getenv("PRIMARY_DSN", "postgresql://leaderboard:leaderboard_dev@127.0.0.1:5433/leaderboard")
REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6379/0")
BROKER = os.getenv("KAFKA_BOOTSTRAP", "localhost:29092")
TOPIC = os.getenv("KAFKA_TOPIC", "score-updates")
DLQ = os.getenv("KAFKA_DLQ", "score-deadletter")


def bootstrap(r):
    """Rebuild exact index from authoritative PG before consuming Kafka.

    Only ONE worker may bootstrap the shared Redis keys at a time. To scale
    consumers later, run bootstrap in a singleton leader/job with a lock.
    """
    log.info("Rebuilding Redis index from PostgreSQL; reads fall back to SQL")
    run_id = r.info("server")["run_id"]
    r.delete(READY_KEY, ZSET_KEY, HASH_KEY)
    count = 0
    with psycopg.connect(PRIMARY, connect_timeout=5) as conn:
        with conn.cursor(name="ranking_rebuild") as cur:
            cur.execute("SELECT player_id, best_score FROM player_scores ORDER BY player_id")
            while rows := cur.fetchmany(1000):
                pipeline_upserts(r, rows)
                count += len(rows)
                if count % 10000 == 0:
                    log.info("Indexed %d players", count)
    if r.info("server")["run_id"] != run_id:
        raise RuntimeError("Redis restarted during index rebuild")
    r.set(READY_KEY, run_id)
    log.info("Redis index ready with %d player records", count)


def ensure_index(r):
    with r.pipeline(transaction=False) as pipe:
        pipe.info("server")
        pipe.get(READY_KEY)
        server, ready = pipe.execute()
    if server["run_id"] != ready:
        bootstrap(r)


def parse_event(raw):
    event = json.loads(raw)
    if not isinstance(event, dict):
        raise ValueError("event must be a JSON object")
    player_id, score = event.get("player_id"), event.get("best_score")
    encode_member(player_id, score)
    player_id.encode("utf-8")
    return player_id, score


def deliver_poison(dlq, poison):
    delivered = 0

    def delivery(err, message):
        nonlocal delivered
        if err is None:
            delivered += 1
        else:
            log.error("DLQ delivery failed: %s", err)

    for msg in poison:
        dlq.produce(DLQ, key=msg.key(), value=msg.value(), on_delivery=delivery)
        dlq.poll(0)
    if dlq.flush(10) or delivered != len(poison):
        raise RuntimeError("DLQ delivery not acknowledged")


def main():
    r = redis.Redis.from_url(REDIS_URL, decode_responses=True, socket_timeout=2,
                             socket_connect_timeout=2)
    bootstrap(r)
    consumer = Consumer({"bootstrap.servers": BROKER, "group.id": "leaderboard-redis-v1",
                         "enable.auto.commit": False, "enable.auto.offset.store": False,
                         "auto.offset.reset": "earliest", "session.timeout.ms": 10000})
    dlq = Producer({"bootstrap.servers": BROKER, "acks": "all",
                    "message.timeout.ms": 10000})
    consumer.subscribe([TOPIC])
    try:
        while True:
            batch = consumer.consume(num_messages=250, timeout=1.0)
            ensure_index(r)
            if not batch:
                continue
            updates = []
            poison = []
            offsets = {}
            for msg in batch:
                if msg.error():
                    if msg.error().code() == KafkaError._PARTITION_EOF:
                        continue
                    raise RuntimeError(str(msg.error()))
                try:
                    updates.append(parse_event(msg.value()))
                except (ValueError, TypeError) as exc:
                    log.error("Invalid event at offset %s: %s", msg.offset(), exc)
                    poison.append(msg)
                offsets[msg.topic(), msg.partition()] = msg.offset() + 1
            if updates:
                pipeline_upserts(r, updates)
            if poison:
                deliver_poison(dlq, poison)
            if offsets:
                positions = [TopicPartition(topic, partition, offset)
                             for (topic, partition), offset in offsets.items()]
                committed = consumer.commit(offsets=positions, asynchronous=False)
                for partition in committed:
                    if partition.error is not None:
                        raise RuntimeError(f"Kafka offset commit failed: {partition.error}")
    finally:
        consumer.close()


if __name__ == "__main__":
    try:
        main()
    except Exception:
        # Crash rather than ACK on dependency outage; Docker/K8s restart and replay.
        log.exception("Worker stopped; uncommitted Kafka records will replay")
        sys.exit(1)
