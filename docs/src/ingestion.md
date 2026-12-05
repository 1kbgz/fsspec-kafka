# Kafka ingestion reference

`KafkaIngestor` archives original Kafka messages in a manifest-published Parquet table using released fsspec-data APIs. Each instance reads one partition into one destination. Commits across partitions are independent.

## Construction

```python
from fsspec_kafka import IngestOptions, KafkaIngestor

with KafkaIngestor(
    {"bootstrap.servers": "rp:9092"},
    "orders",
    0,
    "/archive/orders/0",
    source_id="production-orders-v1",
    options=IngestOptions(batch_size=1024),
) as ingestor:
    receipt = ingestor.poll(timeout=1.0)
```

The destination is a native fsspec-rs URL, such as a local path or S3 URL. `storage_options` configures that destination. Publication requires durable, atomic create-if-absent and consistent reads. Support for conditional operations does not certify a particular remote store.

`source_id` is a caller-managed, non-secret identifier for the cluster and topic incarnation. It must change when either is replaced. Broker addresses and credentials are not stored in manifests. The ingestor does not detect topic recreation automatically. Consumer isolation settings must remain consistent across restarts. The default is `read_committed`.

`start_offset` defaults to the current low watermark for a new table. Construction publishes an empty initial manifest with that starting offset. Reopening uses the saved offset, even if no messages have been published. An explicit `start_offset` on reopening must equal the original starting offset.

The destination is owned by the ingestor. External appends, replacements, reordering and compaction are unsupported. Concurrent attempts can race to publish a generation, but only one can win. A losing writer must reopen before consuming more messages.

## Methods and progress

| Method or property     | Result                                                                                             |
| ---------------------- | -------------------------------------------------------------------------------------------------- |
| `poll(timeout=0.2)`    | Publishes one batch and returns a receipt, or returns `None` after an idle poll.                   |
| `next_offset`          | The durable next Kafka offset. It advances only after successful publication.                      |
| `recovery_token`       | The current fsspec-data publication token as a dictionary, without credentials.                    |
| `resolve(retry=False)` | Observes the pending publication. With `retry=True`, retries that same attempt.                    |
| `finish()`             | Publishes completion and returns a receipt. A completed table cannot be reopened for ingestion.    |
| `close()`              | Stops consumption without completing the table. An unresolved publication may still need recovery. |
| `closed`               | Whether the consumer has been closed.                                                              |

A receipt contains `next_offset` and the fsspec-data `publication` receipt. Publication progress counts archived rows. Kafka offsets may contain gaps, so row counts and offsets are independent.

The context manager closes on exit. It does not mark a table complete. Idle polls also leave the table open. No consumer-group offsets are committed.

## Archive schema

| Column         | Arrow type | Nullable | Contents                                                  |
| -------------- | ---------- | -------- | --------------------------------------------------------- |
| `topic`        | Utf8       | No       | Source topic                                              |
| `partition`    | Int32      | No       | Source partition                                          |
| `offset`       | Int64      | No       | Original message offset                                   |
| `timestamp_ms` | Int64      | Yes      | Original timestamp in milliseconds                        |
| `key`          | Binary     | Yes      | Original key bytes                                        |
| `value`        | Binary     | Yes      | Original value bytes, including null tombstones           |
| `headers_json` | Utf8       | No       | Ordered JSON pairs of header name and nullable byte array |

For example, `[["x", null], ["x", []], ["x", [255]]]` preserves duplicate header names, order, null values, empty values and arbitrary bytes. Value formats are not decoded. Archive columns use primitive Arrow types supported by the released manifest writer.

Readers use `fsspec_data.ManifestTable(destination).snapshot().scan()`. They read only published parts. Source identity and the initial offset are stored in the manifest's `partition_values["fsspec_kafka_ingestion"]` field.

## Recovery and errors

Restart discovers the latest manifest and checksum-verifies its final Parquet part. The last archived offset plus one is the next position. There is no separate checkpoint file or directory listing. Parts from failed writes remain invisible and are eligible for fsspec-data orphan cleanup.

An uncertain publication returns an error with `kind == "unknown_outcome"` and blocks further polling. `resolve()` checks that attempt; `resolve(retry=True)` may resend it. Reopening also resumes from the latest visible manifest. If an earlier request arrives late, conditional generation publication prevents it and a replacement writer from both publishing the same batch.

Other failures require reopening from committed progress. Source identity mismatch, a replaced/completed table, or a regressed high watermark returns `conflict`. A low watermark beyond the saved offset returns `gap`. Corrupt checkpoint data returns `corrupt`. The implementation never clamps a saved offset to the broker's available range. Messages already removed by retention or compaction cannot be recovered, and gaps within Kafka's available offset range are accepted.

## Limits

| `IngestOptions` field | Default | Bound                                                                                         |
| --------------------- | ------- | --------------------------------------------------------------------------------------------- |
| `batch_size`          | 1024    | Messages per poll                                                                             |
| `max_batch_bytes`     | 8 MiB   | Raw key, value and header bytes, plus 64 bytes per message                                    |
| `target_part_bytes`   | 8 MiB   | Target encoded Parquet part size                                                              |
| `memory_limit`        | 64 MiB  | Writer input/output and estimated Parquet memory; also the encoded checkpoint part read limit |
| `max_manifest_bytes`  | 8 MiB   | Encoded manifest size                                                                         |
| `max_history_reads`   | 256     | Manifest discovery and receipt-history read budget                                            |

An oversized message fails before publication. One consumed message may be retained for the next batch when it would exceed the current byte limit. Broker buffers, JSON expansion and internal codec allocations are not a hard process-memory cap.

This version is bounded by retained manifest history and manifest size. The released writer searches receipt history for idempotency keys, so a long-running archive eventually reaches the history budget even with small batches. A larger explicit budget permits more generations at greater lookup cost. This API does not yet provide an unbounded ingestion service.

The Rust API exposes the same operations through `PartitionIngestor::open`, `IngestOptions` and `IngestReceipt`, accepting a `KafkaBackend` and destination `SharedFileSystem`.
