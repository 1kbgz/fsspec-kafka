# Kafka ingestion reference

`KafkaIngestor` archives original Kafka messages in a manifest-published Parquet table using fsspec-data. Each instance reads one partition into one destination. An archive can span multiple manifest tables called segments. Commits across partitions are independent.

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

For S3, pass the same destination options to the writer and to `archive_snapshots`. For example, `storage_options={"endpoint_url": "http://localhost:59000", "region": "us-east-1", "virtual_hosted_style_request": False}` selects a local path-style endpoint. Supply credentials through the environment or the `key` and `secret` options. The bucket must already exist.

The destination is owned by the ingestor. External appends, replacements, reordering and compaction are unsupported. Concurrent attempts can race to publish a generation, but only one can win. A losing writer must reopen before consuming more messages.

## Methods and progress

| Method or property     | Result                                                                                                           |
| ---------------------- | ---------------------------------------------------------------------------------------------------------------- |
| `poll(timeout=0.2)`    | Publishes one batch and returns a receipt, or returns `None` after an idle poll.                                 |
| `next_offset`          | The durable next Kafka offset. It advances only after successful publication.                                    |
| `recovery_token`       | The writer’s current fsspec-data publication token. After a poll error, it identifies the attempted publication. |
| `resolve(retry=False)` | Observes the pending publication. With `retry=True`, retries that same attempt.                                  |
| `finish()`             | Publishes completion and returns a receipt. A finished archive cannot be reopened for ingestion.                 |
| `close()`              | Stops consumption without completing the table. An unresolved publication may still need recovery.               |
| `closed`               | Whether the consumer has been closed.                                                                            |

A receipt contains `next_offset` and the fsspec-data `publication` receipt. Publication progress counts archived rows. Kafka offsets may contain gaps, so row counts and offsets are independent.

The context manager closes on exit. It does not mark a table complete. Idle polls also leave the table open. No consumer-group offsets are committed.

## Original-message archive schema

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

For a single table, readers use `fsspec_data.ManifestTable(destination).snapshot().scan()`. For either layout, `archive_snapshots` yields published snapshots in partition order. Source identity and the initial offset are stored in the manifest's `partition_values["fsspec_kafka_ingestion"]` field.

## Decoded archive schema

Pass a configured value format to archive one row per decoded record. Omitting `value_format` selects the original-message schema.

```python
import pyarrow as pa
from fsspec_kafka import DEFAULT_VALUE_FORMATS, KafkaIngestor

schema = pa.schema([("order_id", pa.int64()), ("amount", pa.float64())])
orders = DEFAULT_VALUE_FORMATS.get("arrow", schema=schema)
with KafkaIngestor(
    {"bootstrap.servers": "rp:9092"}, "orders", 0, "/archive/decoded-orders/0",
    source_id="production-orders-v1", value_format=orders,
) as ingestor:
    receipt = ingestor.poll(timeout=1.0)
```

Each row includes its Kafka `topic`, `partition`, `offset`, `timestamp`, `key`, and ordered `headers`. Decoded fields appear under `value`. Batched codecs also include `value_row`, numbered from zero within each message. A tombstone produces one row with a null value. The writer publishes all records from a message together and resumes at the next Kafka offset.

Reopen with the same format name, schema, and codec settings. The manifest stores a fingerprint of the settings. For custom codecs, register a new format name if a decoder changes how it interprets the same inputs.

## Segmented archives

Set `IngestOptions(batches_per_segment=64)` when creating an archive. The archive stores its segment size, so subsequent writers can omit this option. Existing single-table archives keep their layout. A different layout or segment size on reopening returns a conflict.

The last data batch in a segment publishes its complete manifest. The next segment begins at the committed next Kafka offset. Its first publication uses create-if-absent. Two workers can stage that publication concurrently, and the losing worker must reopen. Calling `finish()` exactly at a boundary publishes an empty, completed successor. Closing at the same boundary leaves ingestion resumable.

A segmented receipt includes the zero-based `segment` number. Its publication row count, generation and completion flag refer to that segment. `next_offset` is partition-wide. Segment zero uses the destination itself. Subsequent segments use `segments/<20-digit segment number>` under it.

```python
from fsspec_kafka import archive_snapshots

# receipt is the result of a successful poll or finish.
for snapshot in archive_snapshots(destination, through=receipt):
    for batch in snapshot.scan():
        process(batch)
```

`through` pins the archive to that publication. Without it, iteration reads each segment's latest snapshot and stops at the first open segment, explicit finish, or unpublished successor. Old receipts and generations remain readable after rollover. Pass `storage_options` and any `ManifestTable` read limits to the iterator. Rust callers can open each table with `archive_segment_path(root, number)` and pin the receipt's generation.

For a decoded archive on S3, Polars can read one Arrow batch at a time from a saved receipt.

```python
import polars as pl
from fsspec_kafka import archive_snapshots

for snapshot in archive_snapshots(destination, through=receipt, storage_options=storage_options):
    for batch in snapshot.scan(columns=["partition", "offset", "value"]):
        orders = pl.from_arrow(batch).select("partition", "offset", pl.col("value").struct.field("order_id"))
        process(orders)
```

## Recovery and errors

Restart locates the last published segment by probing numbered generation-zero manifests, then checksum-verifies the final Parquet part in that segment. Segment discovery takes logarithmically many probes (at most 128 for a 64-bit segment number). The last archived offset plus one is the next position. There is no separate checkpoint file or directory listing. Parts from failed writes remain invisible and are eligible for fsspec-data orphan cleanup.

An uncertain publication returns an error with `kind == "unknown_outcome"` and blocks further polling. `resolve()` checks that attempt; `resolve(retry=True)` may resend it. Reopening also resumes from the latest visible manifest. If an earlier request arrives late, conditional generation publication prevents it and a replacement writer from both publishing the same batch.

Other failures require reopening from committed progress. Source identity mismatch, a replaced/completed table, or a regressed high watermark returns `conflict`. A low watermark beyond the saved offset returns `gap`. Corrupt checkpoint data returns `corrupt`. The implementation never clamps a saved offset to the broker's available range. Messages already removed by retention or compaction cannot be recovered, and gaps within Kafka's available offset range are accepted.

## Limits

| `IngestOptions` field | Default | Bound                                                                                         |
| --------------------- | ------- | --------------------------------------------------------------------------------------------- |
| `batches_per_segment` | None    | Maximum data publications per segment. None at creation selects one table.                    |
| `batch_size`          | 1024    | Messages per poll                                                                             |
| `max_batch_bytes`     | 8 MiB   | Raw key, value and header bytes, plus 64 bytes per message                                    |
| `target_part_bytes`   | 8 MiB   | Target encoded Parquet part size                                                              |
| `memory_limit`        | 64 MiB  | Writer input/output and estimated Parquet memory; also the encoded checkpoint part read limit |
| `max_manifest_bytes`  | 8 MiB   | Encoded manifest size                                                                         |
| `max_history_reads`   | 256     | Manifest discovery and receipt-history read budget                                            |

An oversized message fails before publication. Decoded archives check the decoded buffers and repeated envelope bytes against the writer memory limit before expanding the headers. One consumed message may be retained for the next batch when it would exceed the current byte limit. Broker buffers, JSON expansion and internal codec allocations are not a hard process-memory cap.

Receipt lookup searches only the active table. For a segmented archive, choose a segment size within `max_history_reads` and small enough for one segment's part list to fit in `max_manifest_bytes`. Manifest discovery must also fit its read budget. For a single-table archive, lookup cost and manifest size continue to grow with publication count.

The Rust API exposes the same operations through `PartitionIngestor::open`, `IngestOptions` and `IngestReceipt`, accepting a `KafkaBackend` and destination `SharedFileSystem`.
