import queue
import signal
import threading
import time
import logging
from google.cloud import pubsub_v1

from .core.config import settings
from .core.logging import setup_logging
from .core.pubsub import build_subscriber, build_publisher
from .services.subscriber_puller import SubscriberPuller
from .services.worker_pool import WorkerPool
from .services.dlq_publisher import DLQPublisher
from .services.control_manager import ControlManager

setup_logging()
logger = logging.getLogger(__name__)


def main():
    stop_event = threading.Event()

    # Local bounded queue = backpressure
    work_queue: queue.Queue = queue.Queue(maxsize=settings.local_queue_size)

    subscriber = build_subscriber()
    publisher = build_publisher()

    subscription_path = subscriber.subscription_path(settings.gcp_project_id, settings.items_sub)
    control_subscription_path = subscriber.subscription_path(
        settings.gcp_project_id, settings.control_sub
    )
    dlq_topic_path = publisher.topic_path(settings.gcp_project_id, settings.dlq_topic)

    dlq_publisher = DLQPublisher(publisher, dlq_topic_path)

    worker_pool = WorkerPool(
        work_queue=work_queue,
        worker_count=settings.worker_count,
        stop_event=stop_event,
        dlq_publisher=dlq_publisher,
    )

    puller = SubscriberPuller(
        subscriber=subscriber,
        subscription_path=subscription_path,
        work_queue=work_queue,
        stop_event=stop_event,
    )

    control_manager = ControlManager(
        subscriber=subscriber,
        subscription_path=control_subscription_path,
        expected_producers=settings.expected_producers,
    )

    def handle_sig(*_):
        logger.warning("shutdown_signal_received")
        stop_event.set()
        puller.stop()
        worker_pool.request_shutdown()

    signal.signal(signal.SIGINT, handle_sig)
    signal.signal(signal.SIGTERM, handle_sig)

    # Start in safe order
    worker_pool.start()
    puller.start()
    control_manager.start()

    try:
        while not stop_event.is_set():
            # Drain-based graceful shutdown if manager is configured
            if settings.expected_producers > 0 and control_manager.all_producers_done():
                if worker_pool.is_idle() and puller.is_idle(settings.drain_idle_seconds):
                    logger.info(
                        "drain_condition_met_initiating_shutdown",
                        extra={
                            "total_produced": control_manager.total_produced,
                            "expected_producers": settings.expected_producers,
                        },
                    )
                    stop_event.set()
                    puller.stop()  # Stop pulling new messages
                    worker_pool.request_shutdown()  # Let workers exit after draining
                    break

            time.sleep(1)
    finally:
        logger.info("shutting_down")
        stop_event.set()
        puller.stop()
        control_manager.stop()
        worker_pool.request_shutdown()
        worker_pool.join(timeout=30)
        logger.info("shutdown_complete")


if __name__ == "__main__":
    main()

