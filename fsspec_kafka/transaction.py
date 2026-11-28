"""Explicit broker transactions with producer fencing."""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from typing import Self

from .fsspec_kafka import RustTransactionalProducer


@dataclass(frozen=True)
class ProducerMessage:
    value: bytes | None
    key: bytes | None = None
    partition: int | None = None
    timestamp_ms: int | None = None
    headers: tuple[tuple[str, bytes | None], ...] = ()


@dataclass(frozen=True)
class ProducedOffset:
    partition: int
    offset: int


class TransactionalProducer:
    """One caller-named producer; constructing a replacement fences its predecessor.

    Context entry begins a transaction. Clean exit commits and closes; exceptional
    exit aborts and closes. An uncertain commit preserves the producer for explicit
    commit retry. Delivery offsets do not mean publication has committed.
    """

    def __init__(
        self,
        config: Mapping[str, str],
        *,
        transactional_id: str,
        timeout: float = 10.0,
        max_batch_bytes: int = 8 * 1024 * 1024,
        max_batch_messages: int = 10_000,
    ):
        self._native = RustTransactionalProducer(dict(config), transactional_id, timeout, max_batch_bytes, max_batch_messages)
        self._max_batch_bytes = max_batch_bytes
        self._max_batch_messages = max_batch_messages

    @property
    def state(self) -> str:
        return self._native.state

    def begin(self) -> None:
        self._native.begin()

    def produce(self, topic: str, messages: Iterable[ProducerMessage]) -> list[ProducedOffset]:
        batch = []
        size = 0
        for message in messages:
            if len(batch) >= self._max_batch_messages:
                raise ValueError("batch exceeds max_batch_messages")
            size += len(message.value or b"") + len(message.key or b"")
            size += sum(len(key.encode()) + len(value or b"") for key, value in message.headers)
            if size > self._max_batch_bytes:
                raise ValueError("batch exceeds max_batch_bytes")
            batch.append((message.value, message.key, message.partition, message.timestamp_ms, message.headers))
        return [ProducedOffset(*offset) for offset in self._native.produce(topic, batch)]

    def commit(self) -> None:
        self._native.commit()

    def abort(self) -> None:
        self._native.abort()

    def close(self) -> None:
        self._native.close()

    def __enter__(self) -> Self:
        self.begin()
        return self

    def __exit__(self, exc_type, exc, traceback) -> None:
        if exc_type is None:
            if self.state == "active":
                self.commit()
        elif self.state in {"active", "abort_required", "abort_pending"}:
            self.abort()
        self.close()
