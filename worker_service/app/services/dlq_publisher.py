import json
from google.cloud import pubsub_v1


class DLQPublisher:
    def __init__(self, publisher: pubsub_v1.PublisherClient, topic_path: str):
        self.publisher = publisher
        self.topic_path = topic_path

    def publish(self, payload: dict, attributes: dict):
        data = json.dumps(payload).encode("utf-8")
        future = self.publisher.publish(self.topic_path, data=data, **attributes)
        return future.result(timeout=30)

