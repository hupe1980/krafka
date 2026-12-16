"""Read, transform and write exactly once: the output records and the input offsets commit
in one transaction.

Runs against an in-process fake broker; set KAFKA_BOOTSTRAP_SERVERS to use a real cluster.
"""

import asyncio
import os

import krafka
from krafka.testing import FakeBroker


async def run(bootstrap: str) -> None:
    async with krafka.Producer({"bootstrap.servers": bootstrap}) as producer:
        await producer.send_many([krafka.Record("words", w) for w in ("kafka", "rust", "python")])

    consumer_config = {
        "bootstrap.servers": bootstrap,
        "group.id": "upper",
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
        "isolation.level": "read_committed",
    }
    async with (
        krafka.Consumer(consumer_config, topics="words") as consumer,
        krafka.TransactionalProducer({"bootstrap.servers": bootstrap}, "upper-1") as producer,
    ):
        records: list[krafka.ConsumerRecord] = []
        while len(records) < 3:
            records += await consumer.poll(timeout=1.0)
        async with producer.transaction():
            for record in records:
                await producer.send("upper-words", (record.value or b"").upper())
            offsets = {(r.topic, r.partition): r.offset + 1 for r in records}
            await producer.send_offsets(offsets, consumer)
        print(f"transformed {len(records)} records in one transaction")


async def main() -> None:
    if bootstrap := os.environ.get("KAFKA_BOOTSTRAP_SERVERS"):
        await run(bootstrap)
        return
    async with FakeBroker() as broker:
        broker.create_topic("words")
        broker.create_topic("upper-words")
        await run(broker.bootstrap_servers)


if __name__ == "__main__":
    asyncio.run(main())
