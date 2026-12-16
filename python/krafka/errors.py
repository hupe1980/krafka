"""The exceptions krafka raises.

Every error from the client is a :class:`KafkaError`. ``retriable`` says whether the same
operation may succeed if tried again; ``fatal`` says the client cannot continue and must be
rebuilt; ``code`` is the broker's error code when a broker answered with one. Messages never
contain a configuration value.
"""

from __future__ import annotations

__all__ = [
    "AuthenticationError",
    "AuthorizationError",
    "BrokerError",
    "ClosedError",
    "ConfigError",
    "FencedError",
    "KafkaError",
    "KafkaTimeoutError",
    "NetworkError",
    "TransactionAbortableError",
    "UnknownTopicError",
]


class KafkaError(Exception):
    """An error from krafka."""

    retriable: bool
    """Whether the same operation may succeed if tried again."""
    fatal: bool
    """Whether the client cannot continue and must be rebuilt."""
    code: int | None
    """The broker's error code, when a broker answered with one."""

    def __init__(
        self,
        message: str,
        *,
        retriable: bool = False,
        fatal: bool = False,
        code: int | None = None,
    ) -> None:
        super().__init__(message)
        self.retriable = retriable
        self.fatal = fatal
        self.code = code


class ConfigError(KafkaError, ValueError):
    """An unknown, unsupported or invalid configuration key or value."""


class NetworkError(KafkaError, ConnectionError):
    """A connection failed or was lost, or an identity provider is down."""


class KafkaTimeoutError(KafkaError, TimeoutError):
    """An operation or a delivery did not finish in time."""


class AuthenticationError(KafkaError):
    """TLS or SASL authentication failed, or the identity provider refused the credential."""


class AuthorizationError(KafkaError):
    """The broker denied the operation (an ACL)."""


class BrokerError(KafkaError):
    """A broker answered with an error code; see ``code``."""


class UnknownTopicError(BrokerError):
    """The topic or partition does not exist."""


class ClosedError(KafkaError):
    """The client is closed."""


class FencedError(KafkaError):
    """A newer producer with the same transactional id fenced this one."""


class TransactionAbortableError(KafkaError):
    """The transaction cannot commit; abort it and start over."""
