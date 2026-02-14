import json
import logging
import time
from typing import List

from .core.config import settings
from .core.pubsub import build_publisher
from .schemas.item import ItemIn, build_item_message
from .services.publisher_service import PubSubPublisherService

logger = logging.getLogger(__name__)


def build_source_items(count: int = 10_000) -> List[ItemIn]:
    """
    Build a simple in-memory Python list with `count` items.
    Each item has a unique `item_id` and minimal `data`.
    """
    return [
        ItemIn(
            item_id=f"item-{i}",
            data={"value": i},
            producer_id="python-list-producer",
            ordering_key=None,
            schema_version="v1",
        )
        for i in range(count)
    ]


def main() -> None:
    logging.basicConfig(level=logging.INFO)

    if not settings.gcp_project_id:
        raise RuntimeError("GCP_PROJECT_ID environment variable must be set")

    publisher = build_publisher()
    items_topic_path = publisher.topic_path(settings.gcp_project_id, settings.items_topic)
    control_topic_path = publisher.topic_path(settings.gcp_project_id, settings.control_topic)
    service = PubSubPublisherService(publisher, items_topic_path)

    items = build_source_items()
    logger.info("starting_batch_publish", extra={"count": len(items)})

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
        logger.info(
            "published_item",
            extra={"item_id": item.item_id, "message_id": message_id},
        )

    logger.info("batch_publish_complete", extra={"count": len(items)})

    # Send completion event to control-topic so the manager knows this
    # producer is finished.
    done_payload = {
        "producer_id": "python-list-producer",
        "event": "PRODUCER_DONE",
        "produced_count": len(items),
        "timestamp": time.time(),
    }
    future = publisher.publish(
        control_topic_path,
        data=json.dumps(done_payload).encode("utf-8"),
    )
    done_message_id = future.result(timeout=30)
    logger.info(
        "producer_done_published",
        extra={
            "producer_id": "python-list-producer",
            "produced_count": len(items),
            "message_id": done_message_id,
        },
    )


if __name__ == "__main__":
    main()

