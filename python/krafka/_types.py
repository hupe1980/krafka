"""The argument types the clients accept."""

from collections.abc import Iterable, Mapping
from typing import TypeAlias

Payload: TypeAlias = bytes | bytearray | str
"""A key or value: ``bytes``, ``bytearray`` or ``str`` (encoded as UTF-8)."""

HeaderValue: TypeAlias = Payload | None
"""A header value; ``None`` is a null value."""

HeadersArg: TypeAlias = Mapping[str, HeaderValue] | Iterable[tuple[str, HeaderValue]]
"""Headers as a mapping or as ``(name, value)`` pairs; pairs keep duplicates in order."""

ConfigValue: TypeAlias = str | int | float | bool
"""A property value; ``bool`` is written ``true`` or ``false``."""

Config: TypeAlias = Mapping[str, object]
"""Kafka properties by name, such as ``{"bootstrap.servers": "localhost:9092", "linger.ms": 5}``.
Values are :data:`ConfigValue`; another type raises :class:`TypeError` naming the key. The
mapping is typed ``object`` so that a dict mixing ``str`` and ``int`` values type-checks."""
