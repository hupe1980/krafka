"""Create, describe and delete topics.

Runs against an in-process fake broker; set KAFKA_BOOTSTRAP_SERVERS to use a real cluster.
"""

import asyncio
import os

import krafka
from krafka.testing import FakeBroker


async def run(bootstrap: str) -> None:
    async with krafka.AdminClient({"bootstrap.servers": bootstrap}) as admin:
        await admin.create_topics([krafka.NewTopic("inventory", partitions=3)])
        description = await admin.describe_topic("inventory", include_authorized_operations=True)
        print("operations:", sorted(description.authorized_operations or ()))
        for partition in description.partitions:
            print(f"partition {partition.partition}: leader {partition.leader}")
        await admin.delete_topics(["inventory"])
        print("topics:", await admin.list_topics())


async def main() -> None:
    if bootstrap := os.environ.get("KAFKA_BOOTSTRAP_SERVERS"):
        await run(bootstrap)
        return
    async with FakeBroker() as broker:
        await run(broker.bootstrap_servers)


if __name__ == "__main__":
    asyncio.run(main())
