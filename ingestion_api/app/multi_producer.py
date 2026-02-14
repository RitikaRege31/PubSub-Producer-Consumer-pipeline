import json
import logging
import threading
import time
from typing import Iterable, List, Tuple

from .core.config import settings
from .core.pubsub import build_publisher
from .schemas.item import ItemIn, build_item_message
from .services.publisher_service import PubSubPublisherService


logger = logging.getLogger(__name__)


def source_numbers(producer_id: str, start: int, count: int) -> Iterable[ItemIn]:
    """
    Simple numeric source: each producer gets its own numeric range.
    Example: producer-a: 0–999, producer-b: 1000–1999, etc.
    """
    for i in range(start, start + count):
        yield ItemIn(
            item_id=f"{producer_id}-item-{i}",
            data={"value": i, "producer": producer_id},
            producer_id=producer_id,
            ordering_key=None,  # or use a key like f"{producer_id}"
            schema_version="v1",
        )


def run_producer(
    producer_id: str,
    items: Iterable[ItemIn],
    service: PubSubPublisherService,
    control_topic_path: str,
) -> None:
    logger.info("producer_start", extra={"producer_id": producer_id})

    sent = 0
    for item in items:
        msg = build_item_message(item)
        attributes = {
            "producer_id": item.producer_id,
            "schema_version": item.schema_version,
            "content_type": "application/json",
            "trace_id": msg.trace_id,
        }

        message_id = service.publish_with_retry(
            payload=msg.model_dump(),
            attributes=attributes,
            ordering_key=item.ordering_key,
        )
        sent += 1
        logger.info(
            "producer_published_item",
            extra={
                "producer_id": producer_id,
                "item_id": item.item_id,
                "message_id": message_id,
                "sent": sent,
            },
        )

    logger.info("producer_complete", extra={"producer_id": producer_id, "sent": sent})

    # Publish PRODUCER_DONE event to control-topic
    done_payload = {
        "producer_id": producer_id,
        "event": "PRODUCER_DONE",
        "produced_count": sent,
        "timestamp": time.time(),
    }
    future = service.publisher.publish(
        control_topic_path,
        data=json.dumps(done_payload).encode("utf-8"),
    )
    done_message_id = future.result(timeout=30)
    logger.info(
        "producer_done_published",
        extra={
            "producer_id": producer_id,
            "produced_count": sent,
            "message_id": done_message_id,
        },
    )


def main() -> None:
    logging.basicConfig(level=logging.INFO)

    if not settings.gcp_project_id:
        raise RuntimeError("GCP_PROJECT_ID environment variable must be set")

    # Shared Pub/Sub publisher client (thread-safe).
    publisher = build_publisher()
    items_topic_path = publisher.topic_path(settings.gcp_project_id, settings.items_topic)
    control_topic_path = publisher.topic_path(settings.gcp_project_id, settings.control_topic)
    service = PubSubPublisherService(publisher, items_topic_path)

    # Configure multiple producers, each with its own data source.
    # Here we define three numeric ranges as three independent sources.
    producer_sources: List[Tuple[str, Iterable[ItemIn]]] = [
        ("producer-a", source_numbers("producer-a", start=0, count=3_000)),
        ("producer-b", source_numbers("producer-b", start=10_000, count=3_000)),
        ("producer-c", source_numbers("producer-c", start=20_000, count=4_000)),
    ]

    threads: List[threading.Thread] = []

    for producer_id, items in producer_sources:
        t = threading.Thread(
            target=run_producer,
            args=(producer_id, items, service, control_topic_path),
            name=f"{producer_id}-thread",
            daemon=True,
        )
        t.start()
        threads.append(t)

    for t in threads:
        t.join()

    logger.info("all_producers_complete")


if __name__ == "__main__":
    main()

