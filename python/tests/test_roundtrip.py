"""Produce and consume through the fake broker: payloads, headers, nulls and batches."""

from __future__ import annotations

from helpers import run_async

import krafka
from krafka.testing import FakeBroker


def group(broker: FakeBroker, name: str = "g") -> dict[str, str]:
    return {**broker.config, "group.id": name, "auto.offset.reset": "earliest"}


async def take(consumer: krafka.Consumer, n: int) -> list[krafka.ConsumerRecord]:
    records: list[krafka.ConsumerRecord] = []
    async for record in consumer:
        records.append(record)
        if len(records) == n:
            break
    return records


@run_async
async def test_send_and_consume_round_trip() -> None:
    async with FakeBroker() as broker:
        broker.create_topic("orders")
        async with krafka.Producer(broker.config) as producer:
            first = await producer.send(
                "orders",
                b"one",
                key=b"k1",
                headers=[("trace", b"abc"), ("trace", "def"), ("empty", None)],
                timestamp=1_700_000_000_000,
            )
            tombstone = await producer.send("orders", None, key="k2")
            keyless = await producer.send("orders", bytearray(b"three"))
        assert (first.topic, first.partition, first.offset) == ("orders", 0, 0)
        assert (tombstone.offset, keyless.offset) == (1, 2)

        async with krafka.Consumer(group(broker), topics="orders") as consumer:
            records = await take(consumer, 3)
        assert [r.offset for r in records] == [0, 1, 2]
        assert records[0].key == b"k1"
        assert records[0].value == b"one"
        assert records[0].headers == [("trace", b"abc"), ("trace", b"def"), ("empty", None)]
        assert records[0].timestamp == 1_700_000_000_000
        assert (records[1].key, records[1].value) == (b"k2", None)
        assert (records[2].key, records[2].value, records[2].headers) == (None, b"three", [])


@run_async
async def test_large_values_are_shared_not_corrupted() -> None:
    value = bytes(range(256)) * 1024
    async with FakeBroker() as broker:
        broker.create_topic("blobs")
        async with krafka.Producer(broker.config) as producer:
            await producer.send("blobs", value, headers={"kind": "blob"})
        async with krafka.Consumer(group(broker), ["blobs"]) as consumer:
            [record] = await take(consumer, 1)
    assert record.value == value
    assert record.headers == [("kind", b"blob")]


@run_async
async def test_enqueue_and_send_many_keep_order() -> None:
    async with FakeBroker() as broker:
        broker.create_topic("events")
        async with krafka.Producer(broker.config) as producer:
            deliveries = [await producer.enqueue("events", f"e{i}", partition=0) for i in range(3)]
            batch = await producer.send_many(
                [krafka.Record("events", f"e{i}", partition=0) for i in range(3, 10)]
            )
            assert all(d.partition == 0 for d in deliveries)
            first = await deliveries[0]
            assert await deliveries[0] is first
            offsets = [(await d).offset for d in deliveries] + [m.offset for m in batch]
            assert offsets == list(range(10))
        async with krafka.Consumer(group(broker), ["events"]) as consumer:
            records = await consumer.poll(5.0)
            while len(records) < 10:
                records += await consumer.poll(5.0)
    assert [r.value for r in records] == [f"e{i}".encode() for i in range(10)]


@run_async
async def test_send_many_reports_each_failure() -> None:
    async with FakeBroker() as broker:
        broker.create_topic("ok")
        config = {**broker.config, "max.block.ms": 200}
        async with krafka.Producer(config) as producer:
            records = [krafka.Record("ok", b"1"), krafka.Record("missing", b"2")]
            outcomes = await producer.send_many(records, return_exceptions=True)
            assert isinstance(outcomes[0], krafka.RecordMetadata)
            assert isinstance(outcomes[1], krafka.UnknownTopicError)
            try:
                await producer.send_many(records)
            except krafka.UnknownTopicError as e:
                assert "missing" in str(e)
            else:
                raise AssertionError("send_many did not raise")


@run_async
async def test_record_is_reusable_and_described() -> None:
    record = krafka.Record("t", b"secret-value", key=b"k", headers=[("h", b"x")], partition=2)
    assert (record.topic, record.key, record.value, record.partition) == (
        "t",
        b"k",
        b"secret-value",
        2,
    )
    assert record.headers == [("h", b"x")]
    assert "secret-value" not in repr(record)
    assert (
        repr(record) == "Record(topic='t', partition=2, key=<1 bytes>, value=<12 bytes>, headers=1)"
    )
