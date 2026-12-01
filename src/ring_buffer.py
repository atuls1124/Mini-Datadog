"""Bounded circular ring buffer providing explicit backpressure protection."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
from typing import Generic, Literal, TypeVar

T = TypeVar("T")
BackpressurePolicy = Literal["drop_oldest", "reject_newest"]


@dataclass(frozen=True)
class BufferStats:
    """Point-in-time metrics describing ring buffer load and backpressure."""

    capacity: int
    current_size: int
    total_pushed: int
    total_popped: int
    total_dropped: int
    high_watermark: int
    utilization_pct: float


class BoundedRingBuffer(Generic[T]):
    """Fixed-capacity circular buffer with O(1) push/pop and backpressure shedding.

    Uses a pre-allocated fixed-size list with head/tail pointers so memory
    stays strictly bounded even during extreme traffic bursts.
    """

    def __init__(
        self,
        capacity: int = 10_000,
        policy: BackpressurePolicy = "drop_oldest",
    ) -> None:
        if capacity <= 0:
            raise ValueError("Ring buffer capacity must be positive")
        if policy not in ("drop_oldest", "reject_newest"):
            raise ValueError(f"Unsupported backpressure policy: {policy}")

        self._capacity = capacity
        self._policy: BackpressurePolicy = policy
        self._buffer: list[T | None] = [None] * capacity
        self._head = 0
        self._tail = 0
        self._size = 0

        self._total_pushed = 0
        self._total_popped = 0
        self._total_dropped = 0
        self._high_watermark = 0
        self._data_available = asyncio.Event()

    def push(self, item: T) -> bool:
        """Push an item into the ring buffer in O(1) time.

        Returns True if accepted (including when evicting oldest under
        `drop_oldest`), or False if rejected under `reject_newest`.
        """
        if self._size == self._capacity:
            self._total_dropped += 1
            if self._policy == "reject_newest":
                return False
            # Evict oldest element by advancing head pointer
            self._buffer[self._head] = None
            self._head = (self._head + 1) % self._capacity
            self._size -= 1

        self._buffer[self._tail] = item
        self._tail = (self._tail + 1) % self._capacity
        self._size += 1
        self._total_pushed += 1

        if self._size > self._high_watermark:
            self._high_watermark = self._size

        self._data_available.set()
        return True

    def pop_batch(self, max_items: int) -> list[T]:
        """Pop up to `max_items` elements in FIFO order in O(k) time."""
        if max_items <= 0 or self._size == 0:
            return []

        count = min(max_items, self._size)
        batch: list[T] = []
        for _ in range(count):
            item = self._buffer[self._head]
            self._buffer[self._head] = None
            self._head = (self._head + 1) % self._capacity
            self._size -= 1
            if item is not None:
                batch.append(item)

        self._total_popped += len(batch)
        if self._size == 0:
            self._data_available.clear()
        return batch

    async def wait_and_pop_batch(
        self,
        max_items: int,
        timeout: float = 0.5,
    ) -> list[T]:
        """Wait up to `timeout` seconds for data, then pop a batch."""
        if self._size == 0:
            try:
                await asyncio.wait_for(self._data_available.wait(), timeout=timeout)
            except asyncio.TimeoutError:
                return []
        return self.pop_batch(max_items)

    def stats(self) -> BufferStats:
        """Return a consistent snapshot of buffer metrics."""
        utilization = (self._size / self._capacity) * 100.0
        return BufferStats(
            capacity=self._capacity,
            current_size=self._size,
            total_pushed=self._total_pushed,
            total_popped=self._total_popped,
            total_dropped=self._total_dropped,
            high_watermark=self._high_watermark,
            utilization_pct=round(utilization, 2),
        )
