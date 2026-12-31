import asyncio

import pytest

from shop.workers import QueueFull, WorkerPool


async def settle() -> None:
    for _ in range(3):
        await asyncio.sleep(0)


async def test_serves_in_order_and_bounds_the_queue() -> None:
    pool = WorkerPool(1, max_queue=2)
    await pool.acquire()
    order: list[int] = []

    async def wait(number: int) -> None:
        await pool.acquire()
        order.append(number)

    tasks = [asyncio.create_task(wait(i)) for i in range(2)]
    await settle()
    with pytest.raises(QueueFull):
        await pool.acquire()
    pool.release()
    pool.release()
    await asyncio.gather(*tasks)
    assert order == [0, 1]


async def test_cancelled_waiters_leave_no_trace() -> None:
    pool = WorkerPool(1, max_queue=2)
    await pool.acquire()
    waiting = asyncio.create_task(pool.acquire())
    handed_over = asyncio.create_task(pool.acquire())
    await settle()
    waiting.cancel()
    pool.release()  # Before the cancelled task has run.
    await settle()
    assert handed_over.done()
    pool.release()
    handed_late = asyncio.create_task(pool.acquire())
    await handed_late
    third = asyncio.create_task(pool.acquire())
    await settle()
    pool.release()  # Hands the worker to `third`, which is cancelled before it can run.
    third.cancel()
    await settle()
    await asyncio.wait_for(pool.acquire(), 1)


async def test_resize() -> None:
    pool = WorkerPool(1, max_queue=5)
    await pool.acquire()
    waiting = [asyncio.create_task(pool.acquire()) for _ in range(2)]
    pool.resize(3)
    await asyncio.wait_for(asyncio.gather(*waiting), 1)
    pool.resize(1)
    late = asyncio.create_task(pool.acquire())
    pool.release()
    pool.release()
    await settle()
    assert not late.done()
    pool.release()
    await asyncio.wait_for(late, 1)
