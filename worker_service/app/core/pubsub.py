from google.cloud import pubsub_v1
from .config import settings


def build_subscriber() -> pubsub_v1.SubscriberClient:
    return pubsub_v1.SubscriberClient()


def build_publisher() -> pubsub_v1.PublisherClient:
    publisher_options = pubsub_v1.types.PublisherOptions(
        enable_message_ordering=settings.enable_ordering
    )
    return pubsub_v1.PublisherClient(publisher_options=publisher_options)

