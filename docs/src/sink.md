# Kafka table sink reference

`KafkaTableSink` implements the Rust `fsspec_data::sink::DataSink` trait and Python `fsspec_data.sink.DataSink` protocol. Its writer implements `DataWriter`. Each Arrow row becomes one JSON object in partition 0. Supported fields are boolean, signed and unsigned integers, finite floats, and UTF-8 strings, including nulls. Nested, binary, temporal, and dictionary fields are unsupported. Field names must be distinct and nonempty.

## Destination

```python
import pyarrow as pa
from fsspec_kafka import KafkaTableSink

sink = KafkaTableSink(
    {"bootstrap.servers": "localhost:9092"},
    topic="orders",
    metadata_topic="orders-progress",
)
batch = pa.record_batch({"id": [1, 2], "name": ["one", "two"]})
with sink.open_writer(batch.schema) as writer:
    receipt = writer.write_batch(batch, expected_position=0, key="request-1")
```

Both topics must exist and have exactly one partition. The data topic requires `cleanup.policy=delete`; the metadata topic requires `cleanup.policy=compact`. Both require `retention.ms=-1` and `retention.bytes=-1`. Invalid configurations fail before publication. The topics must be dedicated to this sink: ordinary Kafka writers, topic deletion/recreation, partition changes, and administrative truncation bypass its guarantees. Broker replication and acknowledgment settings determine durability under machine failures.

The sink derives a stable `transactional.id` from the data topic name. Custom transaction IDs are rejected. Opening a writer initializes that transaction identity, fencing its predecessor, and waits for prior metadata transactions to settle before loading committed state. A failed open after ownership acquisition can therefore fence an existing writer. Consumers used by the sink always use committed isolation, regardless of the supplied `isolation.level`.

`open_writer(schema, mode="create", options=None)` returns `KafkaTableWriter`. `create` requires an unused data topic and absent sink state. `append` requires an incomplete managed table with the same schema. `replace` raises `NotImplementedError` (`not_supported` in Rust); existing Kafka messages are never reinterpreted as a replacement generation.

## Positions and retry receipts

`progress_unit` is `"rows"`. `position` includes accepted, unpublished batches; a publication receipt's `progress` is the durable checkpoint. Kafka offsets include control records and aborted messages and are not row counts.

`write_batch(batch, expected_position=..., key=...)` returns `KafkaBatchReceipt(key, start, end, sha256)`. The retry key is nonempty and at most 1,024 UTF-8 bytes. A repeated key with the same position and JSON payload returns its previous receipt, including after a writer restarts. A changed payload or position for the same key raises `conflict`. A new key at a forward position raises `gap`; an earlier position raises `conflict`. Schema and limit validation failures leave the writer usable. A delivery failure closes it to further writes and attempts to abort pending data.

The SHA-256 digest covers length-prefixed JSON messages. The managed schema is checked separately. Input slices and copied batches that produce the same JSON messages have the same receipt. Retry receipts are retained in the current state record; they are never silently pruned to make room.

## Publication and cleanup

`flush()` stages without publishing; message delivery already completes during `write_batch`. `commit()` publishes data, retry receipts, progress, and a publication marker in one broker transaction and keeps the writer open. `finish()` publishes the same information with completion set and closes the writer. Neither `close()` nor a clean context exit marks a table complete.

`abort()` and `close()` discard pending work and close the writer. Dropping it attempts an abort, without reporting cleanup errors. Previously committed transactions remain published. Python context exit commits and closes on success, and aborts on an exception. A commit error preserves recovery information and prevents further writes.

`KafkaPublicationReceipt` contains `recovery`, `revision`, `progress`, and `complete`. Revisions start at zero and increase per publication. A successful publication does not guarantee that all consumers have already received its commit markers; committed reads may briefly lag.

## Recovery

`recovery_token` identifies the current publication attempt. Persist it before commit or finish. `KafkaRecoveryToken` contains the data topic, metadata topic, table ID, and publication ID; it contains no credentials. Recovery uses the same cluster and credential context.

A commit error reports `unknown_outcome`. `writer.resolve(retry=False)` observes the publication marker. With `retry=True`, a pending native commit may be retried on the same producer, without sending rows again. If recovery confirms publication but the producer cannot accept another transaction, the writer closes and must be reopened. `sink.resolve(token, options=None)` observes a marker independently of the original writer. An absent marker remains `unknown_outcome`, not permission to resend.

A replacement writer fences its predecessor and loads settled committed state. The caller can then resubmit the same batch keys and expected positions: committed keys return receipts, while aborted batches are written once. Completion blocks append, so a completed publication is recovered through its token. Missing or malformed metadata fails closed; it does not reset progress.

Errors use the shared Rust `OperationError` kinds and Python exception attributes `kind` and `retry_safe`. Native sink errors use `retry_safe=False`; application batch replay depends on durable keys and writer state. Local Python validation can raise plain `ValueError` without these attributes.

## Limits

`KafkaSinkOptions` defaults:

| Option                    | Default    | Bound                                                                      |
| ------------------------- | ---------- | -------------------------------------------------------------------------- |
| `timeout`                 | 10 seconds | Individual broker operations and waiting for previous metadata publication |
| `max_batch_bytes`         | 8 MiB      | Input Arrow buffers, encoded row payloads, and producer queue budget       |
| `max_batch_messages`      | 10,000     | Rows accepted in one batch                                                 |
| `max_metadata_bytes`      | 256 KiB    | Encoded state or publication marker                                        |
| `max_metadata_scan_bytes` | 64 MiB     | Metadata keys and values read during one scan                              |

Python also caps serialized Arrow IPC batch bytes. Limits do not bound total resident memory, transient encoding copies, or allocations internal to Arrow and librdkafka. Broker message-size limits still apply to each JSON row and metadata record. Transactions are also subject to Kafka's transaction timeout.

Metadata scans stop after 100,000 records or the configured byte limit. State grows with unique retry keys; publication markers use distinct compacted keys and accumulate across commits. Capacity exhaustion raises an error before accepting additional data or reopening from an incomplete scan. There is no receipt-pruning or checkpoint-compaction API yet. A caller may raise configured limits within broker limits; reaching the fixed record cap requires a new destination.

## Reads

The existing Kafka filesystem reads the JSON values with the supplied schema:

```python
import fsspec

fs = fsspec.filesystem(
    "kafka",
    **{"bootstrap.servers": "localhost:9092"},
    value_format="json",
    value_schema=batch.schema,
)
data = fs.cat_file("orders.parquet")
```

Filesystem readers default to committed isolation. The envelope columns remain available; setting `flatten_value=True` puts decoded fields beside them. Sink schema, completion, and progress metadata are exposed through writer and publication receipts; automatic source state/watch integration is separate.
