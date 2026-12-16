"""An in-process Kafka cluster for tests, without Docker.

:class:`FakeBroker` speaks the Kafka wire protocol on loopback TCP ports, so every krafka
client (and any other Kafka client) connects to it as to a real cluster. Logs are in memory
and nothing is persisted::

    async with FakeBroker() as broker:
        async with krafka.Producer(broker.config) as producer:
            await producer.send("orders", b"payload")

It serves produce, fetch, consumer groups, transactions and topic administration. It is a
test double: it is not covered by semver and its numbers are no benchmark of a real cluster.
"""

from __future__ import annotations

from types import TracebackType
from typing import Self

from . import _native

__all__ = ["FakeBroker"]


class FakeBroker:
    """A fake cluster of ``brokers`` brokers; :meth:`start` or ``async with`` starts it."""

    def __init__(self, brokers: int = 1) -> None:
        if brokers < 1:
            raise ValueError("brokers must be at least 1")
        self._brokers = brokers
        self._native: _native.FakeBroker | None = None

    async def start(self) -> None:
        """Bind the listeners. Calling it again does nothing."""
        if self._native is None:
            self._native = await _native.FakeBroker.start(self._brokers)

    def _started(self) -> _native.FakeBroker:
        if self._native is None:
            raise RuntimeError("the fake broker is not started: use `async with` or start()")
        return self._native

    @property
    def bootstrap_servers(self) -> str:
        """``host:port`` of every broker, comma-separated."""
        return self._started().bootstrap_servers

    @property
    def config(self) -> dict[str, str]:
        """``{"bootstrap.servers": ...}``, to extend with a client's other settings."""
        return {"bootstrap.servers": self.bootstrap_servers}

    def create_topic(self, name: str, partitions: int = 1) -> bool:
        """Create ``name`` with ``partitions`` partitions; ``False`` if it already exists."""
        return self._started().create_topic(name, partitions)

    def close(self) -> None:
        """Stop every listener; connected clients see the connection drop."""
        if self._native is not None:
            self._native.close()

    async def __aenter__(self) -> Self:
        await self.start()
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        self.close()

    def __repr__(self) -> str:
        if self._native is None:
            return "FakeBroker(not started)"
        return repr(self._native)
