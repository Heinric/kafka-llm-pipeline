"""Kafka consumer loop: `python -m pipeline.main`.

Manual commits after each processed batch (at-least-once). Enriched results go
to `reviews.enriched`, failures to `reviews.dlq` with the reason in a header.
"""

from __future__ import annotations

import json
import logging
import os
import signal
from datetime import UTC, datetime

from confluent_kafka import Consumer, Producer

from .classify import get_classifier
from .processor import process_batch
from .repository import InMemoryRepository, PostgresRepository

log = logging.getLogger("pipeline")


def dlq_headers(record, error: str) -> dict[str, str]:
    """Where the message came from and why it failed, so it can be inspected and replayed
    to the same topic and key later. `record` is a confluent_kafka Message (or anything with the same methods)."""
    return {
        "error": error,
        "source_topic": record.topic(),
        "source_partition": str(record.partition()),
        "source_offset": str(record.offset()),
        "failed_at": datetime.now(UTC).isoformat(),
    }


class DeliveryFailed(RuntimeError):
    """Results or dead letters were not acknowledged by Kafka; the batch must not be committed."""


def run() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    brokers = os.getenv("KAFKA_BROKERS", "localhost:19092")
    consumer = Consumer(
        {
            "bootstrap.servers": brokers,
            "group.id": os.getenv("KAFKA_GROUP", "review-enricher"),
            "enable.auto.commit": False,
            "auto.offset.reset": "earliest",
        }
    )
    producer = Producer({"bootstrap.servers": brokers, "enable.idempotence": True})
    consumer.subscribe([os.getenv("KAFKA_TOPIC", "reviews.raw")])
    dsn = os.getenv("DATABASE_URL")
    repo = PostgresRepository(dsn) if dsn else InMemoryRepository()
    classifier = get_classifier()

    running = True

    def stop(*_):
        nonlocal running
        running = False

    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)

    while running:
        messages = consumer.consume(num_messages=int(os.getenv("BATCH_SIZE", "100")), timeout=1.0)
        for m in messages:
            if m.error() is not None:  # broker or partition errors were dropped silently before
                if m.error().fatal():
                    raise RuntimeError(f"fatal Kafka error: {m.error()}")
                log.warning(json.dumps({"kafka_error": str(m.error()), "topic": m.topic(), "partition": m.partition()}))
        records = [m for m in messages if m.error() is None]
        if not records:
            continue
        result = process_batch([m.value() for m in records], classifier, repo)
        errors: list[str] = []

        def on_delivery(err, _msg, errors=errors):
            if err is not None:
                errors.append(str(err))

        for c in result.stored:
            producer.produce("reviews.enriched", key=c.event_id, value=c.model_dump_json(), on_delivery=on_delivery)
        for d in result.dead_letters:
            source = records[d["index"]]
            # Same key as the original message, so a replay keeps the per-tenant ordering.
            producer.produce(
                "reviews.dlq",
                key=source.key(),
                value=d["payload"],
                headers=dlq_headers(source, d["error"]),
                on_delivery=on_delivery,
            )
        if producer.flush(30) > 0 or errors:
            # Without the commit, the batch is redelivered after a restart; the idempotent sink absorbs the replay.
            raise DeliveryFailed(f"{len(errors)} delivery errors, first: {errors[:1]}")
        consumer.commit(asynchronous=False)
        log.info(
            json.dumps(
                {
                    "batch": len(records),
                    "stored": len(result.stored),
                    "duplicates": result.duplicates,
                    "dlq": len(result.dead_letters),
                    "llm_calls": getattr(classifier, "calls", None),
                }
            )
        )
    consumer.close()


if __name__ == "__main__":
    run()
