import logging
import queue
import threading
from dataclasses import dataclass
from google.cloud.pubsub_v1.subscriber.message import Message
from sqlalchemy.orm import Session
from ..core.database import SessionLocal
from .processor import MessageProcessor, RetryableProcessingError, PermanentProcessingError
from .dlq_publisher import DLQPublisher

logger = logging.getLogger(__name__)


@dataclass
class WorkItem:
    msg: Message


_SHUTDOWN_TOKEN = object()


class WorkerPool:
    def __init__(
        self,
        work_queue: queue.Queue,
        worker_count: int,
        stop_event: threading.Event,
        dlq_publisher: DLQPublisher,
    ):
        self.work_queue = work_queue
        self.worker_count = worker_count
        self.stop_event = stop_event
        self.threads: list[threading.Thread] = []
        self.processor = MessageProcessor()
        self.dlq_publisher = dlq_publisher
        self._in_flight = 0
        self._in_flight_lock = threading.Lock()
        self._shutdown_requested = False
        self._shutdown_lock = threading.Lock()

    def start(self):
        for i in range(self.worker_count):
            t = threading.Thread(target=self._worker_loop, name=f"worker-{i}", daemon=True)
            t.start()
            self.threads.append(t)

    def request_shutdown(self) -> None:
        """
        Insert one shutdown token per worker so each worker can exit cleanly
        after all queued work is drained.
        """
        with self._shutdown_lock:
            if self._shutdown_requested:
                return
            self._shutdown_requested = True

            for _ in range(self.worker_count):
                self.work_queue.put(_SHUTDOWN_TOKEN)

    def join(self, timeout: float | None = None):
        for t in self.threads:
            t.join(timeout=timeout)

    def get_in_flight(self) -> int:
        with self._in_flight_lock:
            return self._in_flight

    def is_idle(self) -> bool:
        """
        True when no items are waiting in the queue and no workers are
        currently processing a message.
        """
        return self.work_queue.empty() and self.get_in_flight() == 0

    def _worker_loop(self):
        while True:
            try:
                item = self.work_queue.get(timeout=1)
            except queue.Empty:
                if self.stop_event.is_set():
                    # Stop requested and no work available; loop until shutdown token arrives
                    continue
                continue

            if item is _SHUTDOWN_TOKEN:
                self.work_queue.task_done()
                break

            msg = item.msg

            db: Session = SessionLocal()
            with self._in_flight_lock:
                self._in_flight += 1

            try:
                result = self.processor.process(
                    db=db,
                    message_id=msg.message_id,
                    payload_bytes=msg.data,
                    attrs=msg.attributes or {},
                )
                db.commit()

                # Always ACK on success or duplicate
                msg.ack()
                logger.info("message_acked", extra={"result": result, "message_id": msg.message_id})

            except RetryableProcessingError as e:
                db.rollback()
                msg.nack()
                logger.warning("message_nacked_retryable", extra={"error": str(e)})

            except PermanentProcessingError as e:
                db.rollback()

                # Publish to DLQ, then ACK original
                dlq_payload = {
                    "message_id": msg.message_id,
                    "attributes": dict(msg.attributes or {}),
                    "data": msg.data.decode("utf-8", errors="replace"),
                    "error": str(e),
                }
                self.dlq_publisher.publish(
                    payload=dlq_payload,
                    attributes={"error_type": "PERMANENT"},
                )
                msg.ack()
                logger.error("message_sent_to_dlq_and_acked", extra={"error": str(e)})

            except Exception as e:
                db.rollback()
                # Default: nack (safe)
                msg.nack()
                logger.exception("worker_crash_nacked", extra={"error": str(e)})

            finally:
                db.close()
                with self._in_flight_lock:
                    self._in_flight -= 1
                self.work_queue.task_done()

