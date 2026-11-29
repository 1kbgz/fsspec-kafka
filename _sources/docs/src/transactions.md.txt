# Transactional producer reference

Python exports `TransactionalProducer`, `ProducerMessage`, and `ProducedOffset`. Rust exports `TransactionalProducer`, `TransactionOptions`, and `TransactionState`, using the existing `NewMessage` and `MessageOffset` types.

## Construction

```python
producer = TransactionalProducer(
    {"bootstrap.servers": "localhost:9092"},
    transactional_id="orders-writer",
    timeout=10.0,
    max_batch_bytes=8 * 1024 * 1024,
    max_batch_messages=10_000,
)
```

Construction initializes a broker transaction session. `transactional_id` is a nonempty stable identifier for one logical writer. Initializing a replacement with the same ID resolves unfinished transactions from the previous session and fences the previous producer. Independent concurrent writers need different IDs. Kafka transaction-ID expiration and topic retention limit how long broker state is available.

`config` contains librdkafka properties, including authentication and TLS settings. A conflicting `transactional.id` is rejected. The producer forces `enable.idempotence=true`, `acks=all`, and disables automatic topic creation. Topics must already exist. `transaction.timeout.ms` defaults to 60,000 and must exceed the configured message timeout; the broker also limits its maximum value.

`timeout` is a positive number of seconds for initialization, metadata requests, commit, and abort. It also sets `message.timeout.ms`. It is not a deadline for the entire `produce` call: metadata lookup and delivery can each consume time. Operations block the calling thread; Python releases the GIL during native operations. Calls on one producer are serialized.

`max_batch_bytes` counts keys, values, UTF-8 header names, and header values per `produce` call. `max_batch_messages` limits the number of messages. Both must be positive. The native queue uses corresponding byte and message limits. Python checks input incrementally before passing it to Rust; Rust validates the batch before sending any message. These limits do not bound total process memory, container overhead, header count, compression buffers, or allocations internal to librdkafka. Multiple batches may share a transaction.

## Messages and offsets

`ProducerMessage(value, key=None, partition=None, timestamp_ms=None, headers=())` accepts byte values and keys. A `None` value represents a tombstone. An omitted partition uses the configured Kafka partitioner; explicit partitions and timestamps must be nonnegative. Headers are `(str, bytes | None)` pairs; header names cannot contain NUL.

`produce(topic, messages)` returns a list of `ProducedOffset(partition, offset)` after delivery acknowledgments. These offsets identify appended messages; publication requires a successful `commit`. Kafka offsets include gaps from control records and aborted messages, so offset differences are not row counts.

## Operations and states

| State            | Allowed operations                    | Successful result                                 |
| ---------------- | ------------------------------------- | ------------------------------------------------- |
| `ready`          | `begin`, `close`                      | `active`, `closed`                                |
| `active`         | `produce`, `commit`, `abort`, `close` | More pending messages, `ready`, `ready`, `closed` |
| `commit_pending` | `commit`                              | `ready`                                           |
| `abort_required` | `abort`, `close`                      | `ready`, `closed`                                 |
| `abort_pending`  | `abort`, `close`                      | `ready`, `closed`                                 |
| `failed`         | `close`                               | `closed`                                          |
| `closed`         | `close`                               | `closed`                                          |

`begin` starts a new transaction. `commit` publishes its messages and permits another transaction on the same producer. `abort` discards the transaction. `close` aborts unfinished work and releases the producer; it never commits. A pending commit blocks `close` until resolved. A failed producer can be closed, but closing does not establish whether an earlier uncertain commit succeeded.

Python context entry calls `begin`. Clean exit commits an active transaction and closes the producer. Exceptional exit aborts an active or abort-required transaction and closes. A commit error preserves the producer and its state for explicit recovery. Destruction attempts to abort unfinished transactions, but cannot report failures; explicit `abort` or `close` provides an acknowledgment. If a process exits before cleanup, broker timeout or a replacement producer settles its unfinished transaction.

## Errors and recovery

Rust returns `fsspec_rs::OperationError`. Python raises `ValueError` for invalid input, `FileNotFoundError` for missing topics, `PermissionError` for authorization failures, and `OSError` for other native failures. Native operation errors include `kind` and `retry_safe` attributes. Python argument conversion and local batch validation may raise ordinary Python exceptions without these attributes.

Input validation leaves an active transaction usable. A delivery failure may have appended some messages and requires an abort before reuse. A retriable abort failure leaves `abort_pending`, allowing another `abort` attempt. Fatal failures leave `failed`.

A retriable commit error returns `unknown_outcome` and leaves `commit_pending`. Only another `commit` on that same producer is allowed; it retries the existing transaction without sending messages again. An abort-required commit error leaves `abort_required`. Fencing returns `conflict` and invalidates the producer. Fencing does not prove whether an earlier commit succeeded.

All native operation errors set `retry_safe=false`: replaying the message batch is not automatically safe. Recovery after losing the producer requires application-owned receipts or progress records, written in the same transaction as the data and read with committed isolation. For durable batch keys and expected row positions, use the [Kafka table sink](sink.md), which implements the shared `DataSink` contract on top of this producer.

## Filesystem reads

Kafka filesystem consumers default to `isolation.level=read_committed`. They hide pending and aborted transaction messages, and their end offset is the last stable offset. An unfinished transaction can delay visibility of later messages on that partition. Commit markers can take time to become visible after the producer receives its acknowledgment.

An explicit `isolation.level=read_uncommitted` restores raw message visibility, including pending and aborted transactions. Nontransactional filesystem writes remain supported and are immediately committed from a consumer's perspective. Atomic broker publication across partitions does not make separate filesystem reads a consistent snapshot across partitions.
