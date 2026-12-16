"""Produce a few records and read them back in a consumer group.

Runs against an in-process fake broker; set KAFKA_BOOTSTRAP_SERVERS to use a real cluster.
"""

import asyncio
import os

import krafka
from krafka.testing import FakeBroker


async def run(bootstrap: str) -> None:
    async with krafka.Producer({"bootstrap.servers": bootstrap}) as producer:
        for i in range(3):
            metadata = await producer.send(
                "quickstart", f"order {i}", key=f"customer-{i % 2}", headers={"source": "example"}
            )
            print(f"wrote {metadata}")

    config = {
        "bootstrap.servers": bootstrap,
        "group.id": "quickstart",
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    }
    async with krafka.Consumer(config, topics="quickstart") as consumer:
        seen = 0
        async for record in consumer:
            print(f"read {record.key!r} -> {record.value!r} at offset {record.offset}")
            seen += 1
            if seen == 3:
                await consumer.commit()
                break


async def main() -> None:
    if bootstrap := os.environ.get("KAFKA_BOOTSTRAP_SERVERS"):
        await run(bootstrap)
        return
    async with FakeBroker() as broker:
        broker.create_topic("quickstart", partitions=2)
        await run(broker.bootstrap_servers)


if __name__ == "__main__":
    asyncio.run(main())
