import json
import logging
import time
from google.api_core.exceptions import GoogleAPICallError, RetryError
from google.cloud import pubsub_v1

logger = logging.getLogger(__name__)


class PubSubPublisherService:
    def __init__(self, publisher: pubsub_v1.PublisherClient, topic_path: str):
        self.publisher = publisher
        self.topic_path = topic_path

    def publish_with_retry(
        self,
        payload: dict,
        attributes: dict,
        ordering_key: str | None,
        max_attempts: int = 5,
    ) -> str:
        data = json.dumps(payload).encode("utf-8")

        backoffs = [0.2, 0.5, 1.0, 2.0, 4.0]
        last_err = None

        for attempt in range(max_attempts):
            try:
                future = self.publisher.publish(
                    self.topic_path,
                    data=data,
                    ordering_key=ordering_key or "",
                    **attributes,
                )
                message_id = future.result(timeout=30)
                return message_id

            except (GoogleAPICallError, RetryError, TimeoutError) as e:
                last_err = e
                sleep_s = backoffs[min(attempt, len(backoffs) - 1)]
                logger.warning(
                    "publish_failed",
                    extra={
                        "attempt": attempt + 1,
                        "sleep_s": sleep_s,
                        "error": str(e),
                    },
                )
                time.sleep(sleep_s)

        raise RuntimeError(f"Publish failed after retries: {last_err}")

