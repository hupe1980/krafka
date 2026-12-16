"""Topic administration against the fake broker."""

from __future__ import annotations

import pytest
from helpers import run_async

import krafka
from krafka.testing import FakeBroker


@run_async
async def test_create_describe_list_delete() -> None:
    async with FakeBroker() as broker, krafka.AdminClient(broker.config) as admin:
        topic = krafka.NewTopic("orders", partitions=3, config={"cleanup.policy": "compact"})
        assert repr(topic) == "NewTopic(name='orders', partitions=3, replication_factor=None)"
        await admin.create_topics([topic], validate_only=True)
        assert "orders" not in await admin.list_topics()
        await admin.create_topics([topic])
        assert "orders" in await admin.list_topics()
        described = await admin.describe_topics(["orders"])
        assert [p.partition for p in described["orders"].partitions] == [0, 1, 2]
        assert len(described["orders"].topic_id) == 32
        with pytest.raises(krafka.BrokerError) as info:
            await admin.create_topics([krafka.NewTopic("orders", partitions=1)])
        assert info.value.code == 36
        await admin.delete_topics(["orders"])
        assert "orders" not in await admin.list_topics()


def test_new_topic_validates_its_arguments() -> None:
    with pytest.raises(krafka.ConfigError, match="num_partitions"):
        krafka.NewTopic("t", partitions=0)
