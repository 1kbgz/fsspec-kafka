# Shared source watches

`KafkaFileSystem.watch` implements the fsspec-data watch contract for original binary messages in offset-view topics and partitions. It requires fsspec-data with the shared `WatchRequest` API. Older fsspec-data releases retain the existing `stream()` API, and do not advertise a watch facet.

```python
from fsspec_data import WatchRequest
from fsspec_kafka import KafkaFileSystem

source = KafkaFileSystem(
    **{"bootstrap.servers": "rp:9092"},
    source_id="production-orders-v1",
)
with source.watch("orders", request=WatchRequest(idle_timeout_ms=1000)) as watcher:
    for item in watcher:
        process(item.batch)
        save_checkpoint(item.position.to_json())
```

`source_id` is a non-secret identifier for the cluster/topic incarnation. The caller must change it when the cluster or topic is replaced. It is not inferred from broker addresses, and topic recreation cannot be detected automatically. Consumer isolation settings must remain consistent across restarts.

A new watch starts at the current low watermark of each selected partition. A saved `SourcePosition` records the source identity, normalized path, incarnation and next offset of each partition. A resume must specify the same partition set. Its offsets are checked against current low/high watermarks before opening the stream; they are never silently clamped.

Topic watches include all partitions present when opened. A partition-set change, removal, or configured identity change ends the watch with `REPLACED`. Retention beyond a saved offset raises a `gap` error, and a regressed high watermark raises `conflict`. Offset gaps within retained data are accepted. Removed messages cannot be recovered.

`WatchRequest` controls batch size, projection, returned Arrow bytes, polling interval and idle timeout. Positions advance only for delivered rows, including when a native batch is split into smaller output batches. Projection does not remove partition offsets from the cursor. Keys, values, tombstones and headers retain the existing message-table schema.

`cancel()` wakes consumption between bounded broker polls, and `close()` waits for a pending call before releasing the stream. Idle timeout returns `IDLE_TIMEOUT`, cancellation returns `CANCELLED`, and Kafka never infers `COMPLETE` from an empty poll. Consumer-group offsets are not committed.

The returned-batch memory limit includes retained Arrow buffers. Native broker fetches and decoder allocations are outside it. This interface is synchronous; decoded values, array-shaped messages, asynchronous watches and automatic topic-incarnation discovery are not included.

Kafka sources discovered through `fsspec_data.sources` expose the same watch facet when configured with `source_id`. Rust and C consumers can use the shared registry. See the [fsspec-data watch reference](https://github.com/1kbgz/fsspec-data/blob/main/docs/source-watches.md) for the provider and C contracts.
