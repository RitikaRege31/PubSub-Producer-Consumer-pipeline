import time
from typing import Callable, TypeVar

T = TypeVar("T")


def retry(
    fn: Callable[[], T],
    attempts: int = 3,
    backoffs: list[float] | None = None,
) -> T:
    backoffs = backoffs or [0.2, 0.5, 1.0]
    last_exc = None

    for i in range(attempts):
        try:
            return fn()
        except Exception as e:
            last_exc = e
            time.sleep(backoffs[min(i, len(backoffs) - 1)])

    raise last_exc

