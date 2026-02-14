import json
import logging
import threading
from typing import Set

from google.cloud import pubsub_v1
from google.cloud.pubsub_v1.subscriber.message import Message

logger = logging.getLogger(__name__)


class ControlManager:
    """
    Listens to the control subscription for producer completion messages.

    Expects payloads like:
    {
      "producer_id": "producer-3",
      "event": "PRODUCER_DONE",
      "produced_count": 500,
      "timestamp": "..."
    }
    """

    def __init__(
        self,
        subscriber: pubsub_v1.SubscriberClient,
        subscription_path: str,
        expected_producers: int,
    ):
        self.subscriber = subscriber
        self.subscription_path = subscription_path
        self.expected_producers = expected_producers

        self._producers_done: Set[str] = set()
        self._total_produced: int = 0
        self._lock = threading.Lock()
        self._all_done_event = threading.Event()
        self._streaming_future = None

    def start(self) -> None:
        if self.expected_producers <= 0:
            logger.info("control_manager_disabled_no_expected_producers")
            return

        self._streaming_future = self.subscriber.subscribe(
            self.subscription_path,
            callback=self._on_message,
        )
        logger.info(
            "control_manager_started",
            extra={
                "subscription": self.subscription_path,
                "expected_producers": self.expected_producers,
            },
        )

    def stop(self) -> None:
        if self._streaming_future:
            self._streaming_future.cancel()
            logger.info("control_manager_stopped")

    def _on_message(self, msg: Message) -> None:
        try:
            payload = json.loads(msg.data.decode("utf-8"))
        except Exception as e:
            logger.warning("control_message_invalid_json", extra={"error": str(e)})
            msg.ack()
            return

        event = payload.get("event")
        producer_id = payload.get("producer_id")
        produced_count = int(payload.get("produced_count") or 0)

        if event == "PRODUCER_DONE" and producer_id:
            with self._lock:
                if producer_id not in self._producers_done:
                    self._producers_done.add(producer_id)
                    self._total_produced += produced_count

                    logger.info(
                        "producer_done_received",
                        extra={
                            "producer_id": producer_id,
                            "produced_count": produced_count,
                            "producers_done": len(self._producers_done),
                            "expected_producers": self.expected_producers,
                        },
                    )

                    if len(self._producers_done) >= self.expected_producers > 0:
                        self._all_done_event.set()

        msg.ack()

    def all_producers_done(self) -> bool:
        return self._all_done_event.is_set()

    def wait_for_all_done(self, timeout: float | None = None) -> bool:
        return self._all_done_event.wait(timeout=timeout)

    @property
    def total_produced(self) -> int:
        with self._lock:
            return self._total_produced

