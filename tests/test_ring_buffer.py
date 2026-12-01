"""Unit tests for the bounded circular ring buffer and backpressure policies."""

import pytest

from src.ring_buffer import BoundedRingBuffer


def test_drop_oldest_backpressure_keeps_newest_and_bounds_memory():
    buf: BoundedRingBuffer[int] = BoundedRingBuffer(capacity=3, policy="drop_oldest")
    for i in range(5):
        assert buf.push(i) is True

    stats = buf.stats()
    assert stats.current_size == 3
    assert stats.total_dropped == 2
    assert stats.high_watermark == 3

    items = buf.pop_batch(10)
    assert items == [2, 3, 4]
    assert buf.stats().current_size == 0


def test_reject_newest_backpressure_preserves_oldest():
    buf: BoundedRingBuffer[int] = BoundedRingBuffer(capacity=2, policy="reject_newest")
    assert buf.push(10) is True
    assert buf.push(20) is True
    assert buf.push(30) is False

    stats = buf.stats()
    assert stats.total_dropped == 1
    assert buf.pop_batch(5) == [10, 20]


@pytest.mark.asyncio
async def test_wait_and_pop_batch_wakes_on_push():
    buf: BoundedRingBuffer[str] = BoundedRingBuffer(capacity=4)
    buf.push("a")
    buf.push("b")
    batch = await buf.wait_and_pop_batch(max_items=5, timeout=0.1)
    assert batch == ["a", "b"]
