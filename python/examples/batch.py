"""Produce many records with one call per batch, and consume them in batches.

Runs against an in-process fake broker; set KAFKA_BOOTSTRAP_SERVERS to use a real cluster.
"""

import asyncio
import os

import krafka
from krafka.testing import FakeBroker

COUNT = 10_000


async def run(bootstrap: str) -> None:
    async with krafka.Producer({"bootstrap.servers": bootstrap, "linger.ms": 5}) as producer:
        records = [krafka.Record("batch", f"event {i}".encode()) for i in range(COUNT)]
        written = await producer.send_many(records)
        print(f"wrote {len(written)} records")

    config = {"bootstrap.servers": bootstrap, "group.id": "batch", "auto.offset.reset": "earliest"}
    async with krafka.Consumer(config, topics="batch") as consumer:
        received = 0
        while received < COUNT:
            received += len(await consumer.poll(timeout=1.0))
        print(f"read {received} records")


async def main() -> None:
    if bootstrap := os.environ.get("KAFKA_BOOTSTRAP_SERVERS"):
        await run(bootstrap)
        return
    async with FakeBroker() as broker:
        broker.create_topic("batch", partitions=4)
        await run(broker.bootstrap_servers)


if __name__ == "__main__":
    asyncio.run(main())
