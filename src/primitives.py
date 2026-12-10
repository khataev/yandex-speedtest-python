import time
from threading import Lock
from typing import NamedTuple


class CounterSnapshot(NamedTuple):
    now: float
    first_byte_at: float | None
    bytes_read: int
    progress: int


class FinalFrame(NamedTuple):
    bytes_read: int
    speed: float


class ProgressCounter:
    def __init__(self) -> None:
        self._lock = Lock()
        self._total_bytes_count = 0
        self._first_byte_at: float | None = None
        self._duration = 10

    def increment_bytes(self, bytes_count: int) -> None:
        with self._lock:
            if self._first_byte_at is None:
                self._first_byte_at = time.perf_counter()

            self._total_bytes_count += bytes_count

    def snapshot(self) -> CounterSnapshot:
        with self._lock:
            now = time.perf_counter()
            bytes_read = self._total_bytes_count
            first_byte_at = self._first_byte_at

        progress = (
            0
            if first_byte_at is None
            else min(100, int((now - first_byte_at) / self._duration * 100))
        )
        return CounterSnapshot(
            first_byte_at=first_byte_at,
            now=now,
            bytes_read=bytes_read,
            progress=progress,
        )
