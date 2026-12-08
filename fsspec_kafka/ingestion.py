"""Archive Kafka messages in manifest-published Parquet tables."""

from __future__ import annotations

import json
from dataclasses import dataclass

from .filesystem import _property
from .fsspec_kafka import RustKafkaIngestor


@dataclass(frozen=True)
class IngestOptions:
    batch_size: int = 1024
    max_batch_bytes: int = 8 * 1024 * 1024
    target_part_bytes: int = 8 * 1024 * 1024
    memory_limit: int = 64 * 1024 * 1024
    max_manifest_bytes: int = 8 * 1024 * 1024
    max_history_reads: int = 256
    batches_per_segment: int | None = None

    def _limits(self):
        return (self.batch_size, self.max_batch_bytes, self.target_part_bytes, self.memory_limit, self.max_manifest_bytes, self.max_history_reads)


class KafkaIngestor:
    """One Kafka partition and one destination table, resumed from committed data.

    source_id identifies the cluster/topic incarnation. Change it when replacing
    either; it is stored with the table and must not contain credentials.
    Pass a codec from a ValueFormatRegistry as value_format to write decoded rows.
    """

    def __init__(
        self,
        config,
        topic,
        partition,
        destination,
        *,
        source_id,
        start_offset=None,
        storage_options=None,
        options=None,
        timeout=10.0,
        value_format=None,
    ):
        options = options or IngestOptions()
        destination_options = {}
        for name, value in dict(storage_options or {}).items():
            if not isinstance(value, (str, bool, int, float)):
                raise TypeError("storage_options values must be strings, booleans or numbers")
            destination_options[name] = _property(value)
        self._native = RustKafkaIngestor(
            dict(config),
            destination,
            destination_options,
            (source_id, topic, partition, start_offset),
            options._limits(),
            timeout,
            options.batches_per_segment,
            value_format,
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


def archive_snapshots(destination, *, through=None, storage_options=None, **read_limits):
    """Yield each segment's snapshot in order, optionally pinned to an ingestion receipt."""
    import os

    from fsspec_data import ManifestTable

    root = os.fspath(destination)
    final = None if through is None else through.get("segment", 0)
    if through is not None and (not isinstance(final, int) or final < 0):
        raise ValueError("invalid archive segment in receipt")

    def snapshot_at(number, generation=None):
        path = root if number == 0 else f"{root.rstrip('/')}/segments/{number:020d}"
        return ManifestTable(path, storage_options=storage_options, **read_limits).snapshot(generation)

    pinned = None
    if through is not None:
        token = through["publication"]["recovery"]
        pinned = snapshot_at(final, token["generation"])
        metadata = pinned.metadata
        if any(metadata[k] != token[k] for k in ("namespace_id", "table_id", "publication_id")):
            raise ValueError("receipt belongs to a different publication")

    number = 0
    while True:
        try:
            snapshot = pinned if pinned is not None and number == final else snapshot_at(number)
        except FileNotFoundError:
            if number == 0 or pinned is not None:
                raise
            return
        metadata = snapshot.metadata
        values = metadata["partition_values"]
        identity = values.get("fsspec_kafka_ingestion")
        segment = values.get("fsspec_kafka_segment")
        if identity is None or (segment is None and number != 0):
            raise ValueError("destination is not a Kafka archive segment")
        archive = (identity, segment and segment["archive_id"], segment and segment["batches"])
        if number == 0:
            initial = archive
        if archive != initial or (segment and segment["number"] != number):
            raise ValueError("archive segment identity changed")
        if number == final:
            yield snapshot
            return
        sealed = segment and snapshot.complete and metadata["receipts"] and snapshot.generation == segment["batches"] - int(number > 0)
        if pinned is not None and not sealed:
            raise ValueError("receipt points beyond the end of the archive")
        yield snapshot
        if not sealed:
            return
        number += 1
