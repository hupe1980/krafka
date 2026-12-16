"""Configuration by Kafka property name: errors name the key, never the value."""

from __future__ import annotations

import pytest

import krafka

SECRET = "hunter2-do-not-print"


def test_unknown_key_suggests_the_closest() -> None:
    with pytest.raises(krafka.ConfigError, match=r"linger\.mss; did you mean linger\.ms"):
        krafka.Producer({"bootstrap.servers": "localhost:9092", "linger.mss": 5})


def test_config_error_is_a_value_error() -> None:
    with pytest.raises(ValueError, match=r"bootstrap\.servers is required"):
        krafka.Consumer({"group.id": "g"})


def test_values_of_every_scalar_type_are_accepted() -> None:
    config = {
        "bootstrap.servers": "localhost:9092",
        "linger.ms": 5,
        "enable.idempotence": True,
        "client.id": "billing",
    }
    producer = krafka.Producer(config)
    assert repr(producer) == "Producer(client_id='billing', not started)"
    assert not producer.closed


def test_a_non_scalar_value_names_the_key_only() -> None:
    with pytest.raises(TypeError, match=r"the value of sasl\.password must be") as info:
        krafka.Producer({"bootstrap.servers": "x:9092", "sasl.password": [SECRET]})
    assert SECRET not in str(info.value)


def test_secrets_stay_out_of_repr_and_errors() -> None:
    config = {
        "bootstrap.servers": "localhost:9092",
        "security.protocol": "SASL_SSL",
        "sasl.mechanism": "PLAIN",
        "sasl.username": "svc",
        "sasl.password": SECRET,
        "group.id": "g",
    }
    for client in (krafka.Producer(config), krafka.Consumer(config), krafka.AdminClient(config)):
        assert SECRET not in repr(client)
    with pytest.raises(krafka.ConfigError) as info:
        krafka.Producer({**config, "sasl.jaas.config.typo": SECRET})
    assert SECRET not in str(info.value)
    assert SECRET not in repr(info.value)


def test_keys_must_be_strings() -> None:
    with pytest.raises(TypeError, match="configuration keys must be str"):
        krafka.Producer({1: "x"})  # type: ignore[dict-item]
