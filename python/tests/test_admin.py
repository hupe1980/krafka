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


@run_async
async def test_describe_cluster() -> None:
    async with FakeBroker(brokers=3) as broker, krafka.AdminClient(broker.config) as admin:
        cluster = await admin.describe_cluster()
        assert cluster.cluster_id == "krafka-fake-cluster"
        assert sorted(b.id for b in cluster.brokers) == [0, 1, 2]
        assert cluster.controller_id in {b.id for b in cluster.brokers}
        assert all(b.host and b.port > 0 for b in cluster.brokers)


@run_async
async def test_describe_topics_follows_the_partition_cursor() -> None:
    async with FakeBroker() as broker, krafka.AdminClient(broker.config) as admin:
        broker.create_topic("wide", 2500)
        broker.create_topic("narrow", 1)
        described = await admin.describe_topics(["wide", "narrow"])
        assert [p.partition for p in described["wide"].partitions] == list(range(2500))
        assert len(described["narrow"].partitions) == 1


@run_async
async def test_describe_topic_never_creates_a_missing_topic() -> None:
    async with FakeBroker() as broker, krafka.AdminClient(broker.config) as admin:
        broker.create_topic("orders", 2)
        assert len((await admin.describe_topic("orders")).partitions) == 2
        with pytest.raises(krafka.UnknownTopicError):
            await admin.describe_topic("ordrs")
        assert "ordrs" not in await admin.list_topics()


@run_async
async def test_describe_topic_reports_operations_when_asked() -> None:
    async with FakeBroker() as broker, krafka.AdminClient(broker.config) as admin:
        broker.create_topic("orders", 1)
        assert (await admin.describe_topic("orders")).authorized_operations is None
        described = await admin.describe_topic("orders", include_authorized_operations=True)
        ops = described.authorized_operations
        assert ops is not None and {"WRITE", "DESCRIBE"} <= ops
        assert not ops & {"UNKNOWN", "ANY", "ALL"}


def test_new_topic_validates_its_arguments() -> None:
    with pytest.raises(krafka.ConfigError, match="num_partitions"):
        krafka.NewTopic("t", partitions=0)
