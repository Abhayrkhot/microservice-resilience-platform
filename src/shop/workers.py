"""The simulated bottleneck of a service: a fixed number of workers and a bounded queue."""

import asyncio
import contextlib
from collections import deque


class QueueFull(Exception):
    pass


class WorkerPool:
    """A semaphore whose size can change while it is in use, with a bounded queue."""

    def __init__(self, size: int, max_queue: int) -> None:
        self._size = size
        self._max_queue = max_queue
        self._busy = 0
        self._queue: deque[asyncio.Future[None]] = deque()

    def resize(self, size: int) -> None:
        self._size = size
        self._wake()

    async def acquire(self) -> None:
        """Wait for a worker, first come first served. Raises QueueFull if too many wait."""
        if self._busy < self._size and not self._queue:
            self._busy += 1
            return
        if len(self._queue) >= self._max_queue:
            raise QueueFull
        turn = asyncio.get_running_loop().create_future()
        self._queue.append(turn)
        try:
            await turn
        except asyncio.CancelledError:
            if not turn.cancelled():
                self.release()  # The worker was handed over just before the cancellation.
            else:
                with contextlib.suppress(ValueError):  # `_wake` may have dropped it already.
                    self._queue.remove(turn)
            raise

    def release(self) -> None:
        self._busy -= 1
        self._wake()

    def _wake(self) -> None:
        while self._queue and self._busy < self._size:
            turn = self._queue.popleft()
            if not turn.done():
                self._busy += 1
                turn.set_result(None)
