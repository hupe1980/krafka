"""async with, async for, close and cancellation."""

from __future__ import annotations

import asyncio

import pytest
from helpers import run_async

import krafka
from krafka.testing import FakeBroker


def group(broker: FakeBroker) -> dict[str, str]:
    return {**broker.config, "group.id": "g", "auto.offset.reset": "earliest"}


@run_async
async def test_context_managers_close_every_client() -> None:
    async with FakeBroker() as broker:
        broker.create_topic("t")
        async with krafka.Producer(broker.config) as producer:
            assert repr(producer) == "Producer(started)"
        async with krafka.Consumer(group(broker), ["t"]) as consumer:
            pass
        assert producer.closed
        assert consumer.closed
        assert repr(consumer) == "Consumer(closed, group_id='g')"
        await producer.close()  # idempotent
    assert repr(broker).startswith("FakeBroker(bootstrap_servers='127.0.0.1:")


@run_async
async def test_close_from_another_task_ends_async_for() -> None:
    async with FakeBroker() as broker:
        broker.create_topic("t")
        consumer = krafka.Consumer(group(broker), ["t"])
        await consumer.start()

        async def read() -> list[krafka.ConsumerRecord]:
            return [record async for record in consumer]

        reader = asyncio.create_task(read())
        await asyncio.sleep(0.2)
        await consumer.close()
        assert await reader == []


@run_async
async def test_cancelled_getone_loses_no_record() -> None:
    async with FakeBroker() as broker:
        broker.create_topic("t")
        async with krafka.Consumer(group(broker), ["t"]) as consumer:
            with pytest.raises(TimeoutError):
                await asyncio.wait_for(consumer.getone(), 0.3)
            async with krafka.Producer(broker.config) as producer:
                await producer.send("t", b"first")
            for _ in range(3):  # cancel waits that may have fetched it
                try:
                    record = await asyncio.wait_for(consumer.getone(), 0.05)
                    break
                except TimeoutError:
                    continue
            else:
                record = await consumer.getone()
            assert record is not None
            assert (record.offset, record.value) == (0, b"first")


@run_async
async def test_cancelled_send_after_queueing_still_delivers() -> None:
    async with FakeBroker() as broker:
        broker.create_topic("t")
        config = {**broker.config, "linger.ms": 200}
        async with krafka.Producer(config) as producer:
            task = asyncio.create_task(producer.send("t", b"sent", partition=0))
            await asyncio.sleep(0.05)  # queued, waiting for linger
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
            await producer.flush()
        async with krafka.Consumer(group(broker), ["t"]) as consumer:
            record = await consumer.getone()
        assert record is not None
        assert record.value == b"sent"


@run_async
async def test_poll_returns_a_batch_and_commit_persists_positions() -> None:
    async with FakeBroker() as broker:
        broker.create_topic("t")
        async with krafka.Producer(broker.config) as producer:
            await producer.send_many([krafka.Record("t", str(i), partition=0) for i in range(5)])
        config = {**group(broker), "enable.auto.commit": False}
        async with krafka.Consumer(config, ["t"]) as consumer:
            records: list[krafka.ConsumerRecord] = []
            while len(records) < 5:
                records += await consumer.poll(5.0)
            await consumer.commit({("t", 0): 3})
        async with krafka.Consumer(config, ["t"]) as consumer:
            record = await consumer.getone()
            assert record is not None
            assert record.offset == 3
            # The position after the last of the given records.
            await consumer.commit(records[:2])
        async with krafka.Consumer(config, ["t"]) as consumer:
            record = await consumer.getone()
        assert record is not None
        assert record.offset == 2
        assert record.leader_epoch == 0
        assert record.timestamp_type == "CreateTime"


@run_async
async def test_assign_and_seek_without_a_group() -> None:
    async with FakeBroker() as broker:
        broker.create_topic("t", partitions=2)
        async with krafka.Producer(broker.config) as producer:
            await producer.send_many([krafka.Record("t", str(i), partition=1) for i in range(4)])
        async with krafka.Consumer(broker.config) as consumer:
            await consumer.assign("t", [1])
            await consumer.seek("t", 1, 2)
            record = await consumer.getone()
        assert record is not None
        assert (record.partition, record.offset, record.value) == (1, 2, b"2")


@run_async
async def test_prometheus_text_names_the_client() -> None:
    async with FakeBroker() as broker:
        broker.create_topic("t")
        async with krafka.Producer({**broker.config, "client.id": "billing"}) as producer:
            await producer.send("t", b"x")
            text = producer.prometheus_text()
    assert 'client_id="billing"' in text


@run_async
async def test_commit_inside_async_for_covers_only_returned_records() -> None:
    async with FakeBroker() as broker:
        broker.create_topic("t")
        async with krafka.Producer(broker.config) as producer:
            await producer.send_many([krafka.Record("t", str(i), partition=0) for i in range(5)])
        config = {**group(broker), "enable.auto.commit": False}
        async with krafka.Consumer(config, ["t"]) as consumer:
            async for record in consumer:
                assert record.offset == 0
                await consumer.commit()
                break
        async with krafka.Consumer(config, ["t"]) as consumer:
            following = await consumer.getone()
        assert following is not None
        assert following.offset == 1
