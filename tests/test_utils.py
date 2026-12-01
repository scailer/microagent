# mypy: ignore-errors
import asyncio

import pytest

from microagent.utils import IterQueue


async def test_iter_queue_get_value():
    queue = IterQueue()
    queue.put_nowait({'q': 42})

    assert await anext(queue) == {'q': 42}


async def test_iter_queue_close_interrupts_getter():
    queue = IterQueue()

    async def closer():
        await asyncio.sleep(0.01)
        queue.close()

    asyncio.get_running_loop().create_task(closer())

    with pytest.raises(StopAsyncIteration):
        await anext(queue)


async def test_iter_queue_close_idempotent():
    queue = IterQueue()
    queue.close()

    with pytest.raises(StopAsyncIteration):
        await anext(queue)


async def test_iter_queue_cancelled_error_propagates():
    # Внешняя отмена (graceful shutdown, wait_for) не должна глотаться
    queue = IterQueue()
    task = asyncio.get_running_loop().create_task(anext(queue))
    await asyncio.sleep(0.01)
    task.cancel()

    with pytest.raises(asyncio.CancelledError):
        await task
