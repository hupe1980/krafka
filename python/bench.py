"""Records per second through the Python API, per call style.

    python bench.py                          # against the in-process fake broker
    python bench.py --bootstrap host:9092    # against a real cluster

Build the extension in release mode first (``maturin develop --release``). The fake broker
shares the process and the Tokio runtime with the client, so its numbers compare call styles
of this package with each other; they are no measure of a Kafka cluster and no basis for a
comparison with another client.
"""

from __future__ import annotations

import argparse
import asyncio
import time
import uuid
from collections.abc import Awaitable, Callable

import krafka
from krafka.testing import FakeBroker


async def timed(label: str, count: int, body: Callable[[], Awaitable[None]]) -> None:
    started = time.perf_counter()
    await body()
    elapsed = time.perf_counter() - started
    print(f"{label:<28} {count:>9,} records {count / elapsed:>12,.0f} records/s")


async def bench(bootstrap: str, records: int, size: int) -> None:
    value = b"x" * size
    topic = f"bench-{uuid.uuid4().hex[:8]}"
    config = {"bootstrap.servers": bootstrap, "linger.ms": 5}
    async with krafka.AdminClient(config) as admin:
        await admin.create_topics([krafka.NewTopic(topic, partitions=1)])
    async with krafka.Producer(config) as producer:
        await producer.send(topic, value, partition=0)  # metadata and connections

        sequential = max(records // 50, 100)

        async def send() -> None:
            for _ in range(sequential):
                await producer.send(topic, value, partition=0)

        async def enqueue() -> None:
            deliveries = [await producer.enqueue(topic, value) for _ in range(records)]
            for delivery in deliveries:
                await delivery

        async def send_many() -> None:
            batch = [krafka.Record(topic, value) for _ in range(1_000)]
            for _ in range(records // 1_000):
                await producer.send_many(batch)

        await timed("produce: send (awaited)", sequential, send)
        await timed("produce: enqueue", records, enqueue)
        await timed("produce: send_many x1000", records // 1_000 * 1_000, send_many)
    total = 1 + sequential + records + records // 1_000 * 1_000

    def consumer_config(group: str) -> dict[str, str | int]:
        return {
            "bootstrap.servers": bootstrap,
            "group.id": group,
            "auto.offset.reset": "earliest",
            "max.poll.records": 2_000,
        }

    async with krafka.Consumer(consumer_config("bench-iter"), topic) as consumer:

        async def iterate() -> None:
            seen = 0
            async for _ in consumer:
                seen += 1
                if seen == total:
                    break

        await timed("consume: async for", total, iterate)

    async with krafka.Consumer(consumer_config("bench-poll"), topic) as consumer:

        async def poll() -> None:
            seen = 0
            while seen < total:
                seen += len(await consumer.poll(1.0))

        await timed("consume: poll", total, poll)


async def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--bootstrap", help="a real cluster; default: the fake broker")
    parser.add_argument("--records", type=int, default=100_000)
    parser.add_argument("--size", type=int, default=100, help="value size in bytes")
    args = parser.parse_args()
    if args.bootstrap:
        await bench(args.bootstrap, args.records, args.size)
        return
    async with FakeBroker() as broker:
        await bench(broker.bootstrap_servers, args.records, args.size)


if __name__ == "__main__":
    asyncio.run(main())
