"""Positioned JSON row writes to dedicated Kafka topics."""

from __future__ import annotations

import json
from collections.abc import Mapping
from dataclasses import asdict, dataclass
from typing import Any, Literal, Self

import pyarrow as pa

from .fsspec_kafka import RustKafkaSink


@dataclass(frozen=True)
class KafkaSinkOptions:
    timeout: float = 10.0
    max_batch_bytes: int = 8 * 1024 * 1024
    max_batch_messages: int = 10_000
    max_metadata_bytes: int = 256 * 1024
    max_metadata_scan_bytes: int = 64 * 1024 * 1024

    def _limits(self) -> tuple[int, int, int, int]:
        return self.max_batch_bytes, self.max_batch_messages, self.max_metadata_bytes, self.max_metadata_scan_bytes


@dataclass(frozen=True)
class KafkaRecoveryToken:
    topic: str
    metadata_topic: str
    table_id: str
    publication_id: str


@dataclass(frozen=True)
class KafkaBatchReceipt:
    key: str
    start: int
    end: int
    sha256: str


@dataclass(frozen=True)
class KafkaPublicationReceipt:
    recovery: KafkaRecoveryToken
    revision: int
    progress: int
    complete: bool


def _publication(value: str) -> KafkaPublicationReceipt:
    data = json.loads(value)
    data["recovery"] = KafkaRecoveryToken(**data["recovery"])
    return KafkaPublicationReceipt(**data)


def _ipc(schema: pa.Schema, batch: pa.RecordBatch | None = None) -> bytes:
    output = pa.BufferOutputStream()
    with pa.ipc.new_stream(output, schema) as writer:
        if batch is not None:
            writer.write_batch(batch)
    return output.getvalue().to_pybytes()


class KafkaTableSink:
    """A DataSink for one data topic and its dedicated compacted metadata topic."""

    def __init__(self, config: Mapping[str, str], topic: str, metadata_topic: str):
        self._native = RustKafkaSink(dict(config), topic, metadata_topic)

    def open_writer(
        self,
        schema: pa.Schema,
        *,
        mode: Literal["create", "append", "replace"] = "create",
        options: KafkaSinkOptions | Mapping[str, Any] | None = None,
    ) -> KafkaTableWriter:
        if isinstance(options, Mapping):
            options = KafkaSinkOptions(**options)
        options = options or KafkaSinkOptions()
        native = self._native.open_writer(_ipc(schema), mode, options.timeout, options._limits())
        return KafkaTableWriter(native, schema, options)

    def resolve(self, token: KafkaRecoveryToken, *, options: KafkaSinkOptions | None = None) -> KafkaPublicationReceipt:
        options = options or KafkaSinkOptions()
        return _publication(self._native.resolve(json.dumps(asdict(token)), options.timeout, options._limits()))


class KafkaTableWriter:
    """A DataWriter with broker-atomic rows, positions, and durable retry receipts."""

    def __init__(self, native, schema: pa.Schema, options: KafkaSinkOptions):
        self._native = native
        self._schema = schema
        self._options = options
        self._closed = False

    @property
    def schema(self) -> pa.Schema:
        return self._schema

    @property
    def progress_unit(self) -> str:
        return "rows"

    @property
    def position(self) -> int:
        return self._native.position

    @property
    def recovery_token(self) -> KafkaRecoveryToken:
        return KafkaRecoveryToken(**json.loads(self._native.recovery_token))

    def write_batch(self, batch: pa.RecordBatch, *, expected_position: int, key: str) -> KafkaBatchReceipt:
        if batch.get_total_buffer_size() > self._options.max_batch_bytes:
            raise ValueError("batch exceeds max_batch_bytes")
        return KafkaBatchReceipt(**json.loads(self._native.write_batch(_ipc(batch.schema, batch), expected_position, key)))

    def flush(self) -> None:
        self._native.flush()

    def commit(self) -> KafkaPublicationReceipt:
        return _publication(self._native.commit())

    def finish(self) -> KafkaPublicationReceipt:
        receipt = _publication(self._native.finish())
        self._closed = True
        return receipt

    def abort(self) -> None:
        self._native.abort()
        self._closed = True

    def close(self) -> None:
        self.abort()

    def resolve(self, *, retry: bool = False) -> KafkaPublicationReceipt:
        receipt = _publication(self._native.resolve(retry))
        self._closed = self._native.closed
        return receipt

    def __enter__(self) -> Self:
        return self

    def __exit__(self, exc_type, exc_value, traceback) -> None:
        if exc_type is not None:
            self.abort()
        elif not self._closed:
            self.commit()
            self.close()
