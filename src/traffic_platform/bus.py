import json
import time

from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient, NewTopic
from confluent_kafka import KafkaException

from .contracts import canonical


def init_topics(settings):
    admin = AdminClient({"bootstrap.servers": settings.kafka_servers})
    topics = [settings.topic(k) for k in ("images", "counts")]
    futures = admin.create_topics([
        NewTopic(t, num_partitions=settings.partitions, replication_factor=1,
                 config={"retention.ms": "604800000"}) for t in topics
    ])
    for future in futures.values():
        try:
            future.result()
        except KafkaException as error:
            if error.args[0].name() != "TOPIC_ALREADY_EXISTS":
                raise


def make_producer(settings):
    return Producer({
        "bootstrap.servers": settings.kafka_servers, "enable.idempotence": True,
        "acks": "all", "delivery.timeout.ms": 60000,
    })


def dispatch_once(store, settings, producer=None):
    producer = producer or make_producer(settings)
    errors = []

    def delivered(error, message):
        if error:
            errors.append(error)

    with store.connect() as conn:
        rows = conn.execute(
            "SELECT event_id,topic,key,payload FROM outbox WHERE lane=%s AND sent_at IS NULL "
            "ORDER BY created_at FOR UPDATE SKIP LOCKED LIMIT 256", (settings.lane,),
        ).fetchall()
        for row in rows:
            producer.produce(row["topic"], key=row["key"], value=canonical(row["payload"]),
                             on_delivery=delivered)
            producer.poll(0)
        pending = producer.flush(65)
        if pending or errors:
            raise RuntimeError("Kafka delivery failed; durable outbox remains pending")
        for row in rows:
            conn.execute("UPDATE outbox SET sent_at=now() WHERE lane=%s AND event_id=%s",
                         (settings.lane, row["event_id"]))
            # Keep the collector receipt even after hot outbox rows are retired.
            conn.execute("UPDATE collector_slots SET kafka_ack_at=now() "
                         "WHERE lane=%s AND outbox_event_id=%s AND kafka_ack_at IS NULL",
                         (settings.lane, row["event_id"]))
    return len(rows)


def dispatch(store, settings, once=False):
    # Reuse the client/producer ID across batches and idle polls. A new producer each
    # loop leaves many short-lived IDs in every broker partition's producer-state map.
    producer = make_producer(settings)
    while True:
        n = dispatch_once(store, settings, producer)
        print(json.dumps({"stage": "outbox", "published": n}), flush=True)
        if once:
            return n
        if not n:
            time.sleep(settings.poll_seconds)
