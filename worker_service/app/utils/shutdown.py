import signal
import threading
from typing import Callable


def install_shutdown_handlers(stop_event: threading.Event, on_signal: Callable[[], None] | None = None):
    """
    Helper to install SIGINT/SIGTERM handlers that set a threading.Event and
    optionally call an extra callback. Not currently used by main, but
    available if you want to centralize shutdown logic.
    """

    def _handler(*_):
        stop_event.set()
        if on_signal:
            on_signal()

    signal.signal(signal.SIGINT, _handler)
    signal.signal(signal.SIGTERM, _handler)

