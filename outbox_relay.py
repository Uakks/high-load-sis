"""Transactional outbox -> Kafka, with leased claims and at-least-once delivery.

A crash between Kafka ACK and DB published_at update causes a replay. Consumers
must be idempotent. Never mark an event published before broker confirmation.
"""
import json
import logging
import os
import time
import uuid

import psycopg
from confluent_kafka import Producer

logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO"))
log = logging.getLogger("outbox-relay")
PRIMARY = os.getenv("PRIMARY_DSN", os.getenv("POOL_DSN", "postgresql://leaderboard:leaderboard_dev@127.0.0.1:5433/leaderboard"))
BROKER = os.getenv("KAFKA_BOOTSTRAP", "localhost:29092")
TOPIC = os.getenv("KAFKA_TOPIC", "score-updates")
BATCH = max(1, min(int(os.getenv("OUTBOX_BATCH", "200")), 500))


def claim_events(conn, token):
    with conn.transaction():
        rows = conn.execute("""
            SELECT event_id, submission_id, player_id, best_score
            FROM outbox_events
            WHERE published_at IS NULL
              AND (claimed_at IS NULL OR claimed_at < now() - interval '60 seconds')
            ORDER BY event_id
            LIMIT %s
            FOR UPDATE SKIP LOCKED
        """, (BATCH,)).fetchall()
        if rows:
            conn.execute("""
                UPDATE outbox_events
                SET claim_token = %s, claimed_at = now(), attempts = attempts + 1
                WHERE event_id = ANY(%s)
            """, (token, [r[0] for r in rows]))
    return rows


def publish_batch(conn, producer, rows, token):
    delivered = set()

    def callback(event_id):
        def on_delivery(err, msg):
            if err is None:
                delivered.add(event_id)
            else:
                log.error("Kafka delivery failed for event %s: %s", event_id, err)
        return on_delivery

    for event_id, submission_id, player_id, score in rows:
        payload = {"event_id": event_id, "submission_id": submission_id,
                   "player_id": player_id, "best_score": score}
        # Kafka key ensures a particular player's events stay on one partition.
        producer.produce(TOPIC, key=player_id.encode(),
                         value=json.dumps(payload).encode(),
                         on_delivery=callback(event_id))
        producer.poll(0)
    remaining = producer.flush(12)
    if remaining:
        log.warning("%d Kafka deliveries still outstanding", remaining)

    with conn.transaction():
        if delivered:
            conn.execute("""
                UPDATE outbox_events SET published_at=now(), claim_token=NULL, claimed_at=NULL
                WHERE claim_token=%s AND event_id = ANY(%s)
            """, (token, list(delivered)))
        # Failed events are eligible for another attempt immediately.
        conn.execute("""
            UPDATE outbox_events SET claim_token=NULL, claimed_at=NULL
            WHERE claim_token=%s AND published_at IS NULL
        """, (token,))
    return len(delivered)


def main():
    producer = Producer({"bootstrap.servers": BROKER, "enable.idempotence": True,
                         "acks": "all", "message.timeout.ms": 10000,
                         "client.id": "outbox-relay"})
    failures = 0
    while True:
        try:
            with psycopg.connect(PRIMARY, autocommit=True, connect_timeout=3) as conn:
                while True:
                    token = str(uuid.uuid4())
                    rows = claim_events(conn, token)
                    if not rows:
                        time.sleep(0.15)
                        continue
                    count = publish_batch(conn, producer, rows, token)
                    log.info("Kafka confirmed %d/%d outbox events", count, len(rows))
                    if count < len(rows):
                        time.sleep(1)
                    failures = 0
        except (psycopg.Error, OSError, BufferError) as exc:
            failures += 1
            log.error("relay cannot reach dependency: %s", exc)
            time.sleep(min(2 ** min(failures, 4), 10))


if __name__ == "__main__":
    main()
