"""Transactions: commit, abort on error and consumer offsets in the transaction."""

from __future__ import annotations

import pytest
from helpers import run_async

import krafka
from krafka.testing import FakeBroker


def committed(broker: FakeBroker, group: str) -> dict[str, str]:
    return {
        **broker.config,
        "group.id": group,
        "auto.offset.reset": "earliest",
        "isolation.level": "read_committed",
        "enable.auto.commit": "false",
    }


@run_async
async def test_committed_records_are_visible_aborted_are_not() -> None:
    async with FakeBroker() as broker:
        broker.create_topic("out")
        async with krafka.TransactionalProducer(broker.config, "tx-1") as producer:
            assert producer.transactional_id == "tx-1"
            with pytest.raises(RuntimeError, match="boom"):
                async with producer.transaction():
                    await producer.send("out", b"aborted", partition=0)
                    raise RuntimeError("boom")
            async with producer.transaction():
                await producer.send_many([krafka.Record("out", b"kept", partition=0)])
        async with krafka.Consumer(committed(broker, "reader"), ["out"]) as consumer:
            record = await consumer.getone()
        assert record is not None
        assert record.value == b"kept"


@run_async
async def test_send_offsets_commits_the_input_position_with_the_output() -> None:
    async with FakeBroker() as broker:
        broker.create_topic("in")
        broker.create_topic("out")
        async with krafka.Producer(broker.config) as producer:
            await producer.send("in", b"a", partition=0)
        config = committed(broker, "pipeline")
        async with (
            krafka.Consumer(config, ["in"]) as consumer,
            krafka.TransactionalProducer(broker.config, "tx-2") as producer,
        ):
            record = await consumer.getone()
            assert record is not None
            async with producer.transaction():
                await producer.send("out", record.value, partition=0)
                await producer.send_offsets({("in", 0): record.offset + 1}, consumer)
        # The group's committed position is past "a": a new member reads nothing.
        async with krafka.Consumer(config, ["in"]) as consumer:
            assert await consumer.poll(0.5) == []


@run_async
async def test_a_transaction_that_sent_nothing_commits_or_aborts_and_stays_usable() -> None:
    async with FakeBroker() as broker:
        broker.create_topic("out")
        async with krafka.TransactionalProducer(broker.config, "tx-empty") as producer:
            async with producer.transaction():
                pass
            with pytest.raises(RuntimeError, match="before any send"):
                async with producer.transaction():
                    raise RuntimeError("before any send")
            async with producer.transaction():
                await producer.send("out", b"after", partition=0)
        async with krafka.Consumer(committed(broker, "reader"), ["out"]) as consumer:
            record = await consumer.getone()
        assert record is not None
        assert record.value == b"after"


@run_async
async def test_a_refused_transaction_carries_the_broker_code() -> None:
    async with FakeBroker() as broker:
        broker.create_topic("out")
        async with krafka.TransactionalProducer(broker.config, "tx-refused") as producer:
            with pytest.raises(krafka.TransactionAbortableError) as info:
                async with producer.transaction():
                    await producer.send("out", b"x" * 2_000_000, partition=0)
            assert info.value.code == 10, "MESSAGE_TOO_LARGE"
