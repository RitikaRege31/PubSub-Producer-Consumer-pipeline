from fastapi import APIRouter, HTTPException
from google.cloud import pubsub_v1
from ...core.config import settings
from ...core.pubsub import build_publisher
from ...schemas.item import ItemIn, build_item_message
from ...services.publisher_service import PubSubPublisherService

router = APIRouter()

publisher = build_publisher()
items_topic_path = publisher.topic_path(settings.gcp_project_id, settings.items_topic)
publisher_service = PubSubPublisherService(publisher, items_topic_path)


@router.post("/ingest")
def ingest(item: ItemIn):
    msg = build_item_message(item)

    attributes = {
        "producer_id": item.producer_id,
        "schema_version": item.schema_version,
        "content_type": "application/json",
        "trace_id": msg.trace_id,
    }

    try:
        message_id = publisher_service.publish_with_retry(
            payload=msg.model_dump(),
            attributes=attributes,
            ordering_key=item.ordering_key,
        )
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))

    return {
        "status": "published",
        "message_id": message_id,
        "trace_id": msg.trace_id,
    }

