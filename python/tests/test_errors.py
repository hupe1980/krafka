"""KrafkaError maps onto a small exception hierarchy with retriable and fatal flags."""

from __future__ import annotations

import pickle

import pytest
from helpers import run_async

import krafka
from krafka.testing import FakeBroker


def test_hierarchy_extends_the_builtin_exceptions() -> None:
    assert issubclass(krafka.ConfigError, ValueError)
    assert issubclass(krafka.NetworkError, ConnectionError)
    assert issubclass(krafka.KafkaTimeoutError, TimeoutError)
    assert issubclass(krafka.UnknownTopicError, krafka.BrokerError)
    for name in krafka.errors.__all__:
        assert issubclass(getattr(krafka, name), krafka.KafkaError)


def test_errors_pickle_with_their_flags() -> None:
    error = krafka.BrokerError("boom", retriable=True, code=7)
    copy = pickle.loads(pickle.dumps(error))
    assert (type(copy), str(copy), copy.retriable, copy.fatal, copy.code) == (
        krafka.BrokerError,
        "boom",
        True,
        False,
        7,
    )


@run_async
async def test_refused_connection_is_a_retriable_network_error() -> None:
    producer = krafka.Producer(
        {"bootstrap.servers": "127.0.0.1:1", "socket.connection.setup.timeout.ms": 500}
    )
    with pytest.raises(krafka.NetworkError) as info:
        await producer.start()
    assert info.value.retriable
    assert not info.value.fatal


@run_async
async def test_unknown_topic_carries_the_broker_code() -> None:
    async with FakeBroker() as broker, krafka.AdminClient(broker.config) as admin:
        with pytest.raises(krafka.UnknownTopicError) as info:
            await admin.describe_topics(["missing"])
    assert info.value.code == 3
    assert str(info.value).startswith("missing: ")


@run_async
async def test_a_client_used_before_start_says_so() -> None:
    producer = krafka.Producer({"bootstrap.servers": "localhost:9092"})
    with pytest.raises(krafka.KafkaError, match="not started"):
        await producer.send("t", b"x")


@run_async
async def test_a_closed_producer_raises_closed_error() -> None:
    async with FakeBroker() as broker:
        broker.create_topic("t")
        async with krafka.Producer(broker.config) as producer:
            pass
        assert producer.closed
        with pytest.raises(krafka.ClosedError) as info:
            await producer.send("t", b"x")
        assert info.value.fatal
