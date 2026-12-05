"""Archive original Kafka messages in manifest-published Parquet tables."""

from __future__ import annotations

import json
from dataclasses import dataclass

from .fsspec_kafka import RustKafkaIngestor


@dataclass(frozen=True)
class IngestOptions:
    batch_size: int = 1024
    max_batch_bytes: int = 8 * 1024 * 1024
    target_part_bytes: int = 8 * 1024 * 1024
    memory_limit: int = 64 * 1024 * 1024
    max_manifest_bytes: int = 8 * 1024 * 1024
    max_history_reads: int = 256

    def _limits(self):
        return (self.batch_size, self.max_batch_bytes, self.target_part_bytes, self.memory_limit, self.max_manifest_bytes, self.max_history_reads)


class KafkaIngestor:
    """One Kafka partition and one destination table, resumed from committed data.

    source_id identifies the cluster/topic incarnation. Change it when replacing
    either; it is stored with the table and must not contain credentials.
    """

    def __init__(self, config, topic, partition, destination, *, source_id, start_offset=None, storage_options=None, options=None, timeout=10.0):
        options = options or IngestOptions()
        self._native = RustKafkaIngestor(
            dict(config), destination, dict(storage_options or {}), (source_id, topic, partition, start_offset), options._limits(), timeout
        )

    @property
    def next_offset(self):
        """Durable next Kafka offset; publication progress counts table rows."""
        return self._native.next_offset

    @property
    def closed(self):
        return self._native.closed

    @property
    def recovery_token(self):
        """Current fsspec-data publication token, without credentials."""
        return json.loads(self._native.recovery_token)

    def poll(self, timeout=0.2):
        """Publish one complete batch, or return None after an idle poll."""
        receipt = self._native.poll(timeout)
        return None if receipt is None else json.loads(receipt)

    def resolve(self, *, retry=False):
        """Observe or retry the same uncertain publication before consuming more."""
        return json.loads(self._native.resolve(retry))

    def finish(self):
        """Publish completion explicitly; close does not complete the table."""
        return json.loads(self._native.finish())

    def close(self):
        self._native.close()

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_value, traceback):
        try:
            self.close()
        except Exception:
            if exc_type is None:
                raise
