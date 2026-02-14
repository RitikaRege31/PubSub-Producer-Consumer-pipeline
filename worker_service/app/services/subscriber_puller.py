import logging
import queue
import threading
import time
from google.cloud import pubsub_v1
from google.cloud.pubsub_v1.subscriber.message import Message
from ..core.config import settings
from .worker_pool import WorkItem

logger = logging.getLogger(__name__)


class SubscriberPuller:
    """
    Uses streaming pull.
    Pub/Sub client auto-extends lease while callback runs.
    We apply backpressure by blocking when local queue is full.
    """

    def __init__(
        self,
        subscriber: pubsub_v1.SubscriberClient,
        subscription_path: str,
        work_queue: queue.Queue,
        stop_event: threading.Event,
    ):
        self.subscriber = subscriber
        self.subscription_path = subscription_path
        self.work_queue = work_queue
        self.stop_event = stop_event
        self.streaming_future = None
        self._last_message_received_at: float | None = None
        self._lock = threading.Lock()

    def start(self):
        flow_control = pubsub_v1.types.FlowControl(
            max_messages=settings.local_queue_size,
            max_lease_duration=600,  # lease extension up to 10 min
        )

        self.streaming_future = self.subscriber.subscribe(
            self.subscription_path,
            callback=self._on_message,
            flow_control=flow_control,
        )
        logger.info("subscriber_started", extra={"subscription": self.subscription_path})

    def stop(self):
        if self.streaming_future:
            self.streaming_future.cancel()
            logger.info("subscriber_cancelled")

    def is_idle(self, idle_seconds: int) -> bool:
        """
        Heuristic for "Pub/Sub backlog is empty" for this subscription:
        - We have not received any message callback for at least `idle_seconds`.
        In production you'd typically validate this with Pub/Sub backlog metrics.
        """
        with self._lock:
            ts = self._last_message_received_at

        if ts is None:
            # If we've never seen a message, we can't assert backlog is empty.
            return False

        return (time.time() - ts) >= idle_seconds

    def _on_message(self, msg: Message):
        if self.stop_event.is_set():
            msg.nack()
            return

        with self._lock:
            self._last_message_received_at = time.time()

        # Backpressure: block until queue has space
        self.work_queue.put(WorkItem(msg=msg))

