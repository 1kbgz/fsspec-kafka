# fsspec-kafka

Kafka topics and partitions through fsspec

[![Build Status](https://github.com/1kbgz/fsspec-kafka/actions/workflows/build.yaml/badge.svg?branch=main&event=push)](https://github.com/1kbgz/fsspec-kafka/actions/workflows/build.yaml)
[![codecov](https://codecov.io/gh/1kbgz/fsspec-kafka/branch/main/graph/badge.svg)](https://codecov.io/gh/1kbgz/fsspec-kafka)
[![License](https://img.shields.io/github/license/1kbgz/fsspec-kafka)](https://github.com/1kbgz/fsspec-kafka)
[![PyPI](https://img.shields.io/pypi/v/fsspec-kafka.svg)](https://pypi.python.org/pypi/fsspec-kafka)

## Overview

`KafkaIngestor` archives original messages into resumable manifest-published Parquet tables. See the [ingestion reference](docs/src/ingestion.md) for the API, archive schema and recovery limits.

`fsspec-kafka` registers Kafka with fsspec. Topics are directories, and messages read as Arrow, Parquet, CSV, or JSON Lines. Each protocol arranges a topic's messages in one way:

| Protocol                      | Layout                                              | Contents                                          |
| ----------------------------- | --------------------------------------------------- | ------------------------------------------------- |
| `kafka+offset://`, `kafka://` | `topic/{partition}/{start}-{end}.arrow`             | Fixed offset windows of each partition            |
| `kafka+time://`               | `topic/{YYYY}/{MM}/{DD}/{hh}/{mm}/{ss}/{mmm}.arrow` | Messages by UTC timestamp, plus `topic/weeks/`    |
| `kafka+records://`            | `topic/{key...}`                                    | The latest value of each key in a compacted topic |
| `kafka+history://`            | `topic/{key...}`                                    | Every message of each key                         |

In every protocol, `topic.parquet` (or another extension) reads the whole topic; in `kafka+records`, it holds the latest message of each key.

```python
import fsspec
import pandas as pd

options = {"bootstrap.servers": "localhost:9092"}
fs = fsspec.filesystem("kafka", **options)
fs.ls("orders/0", detail=False)  # ["orders/0/0-10000.arrow", ..., "orders/0/20000-.arrow"]

frame = pd.read_parquet("kafka://orders.parquet", storage_options=options)
```

Storage options are librdkafka properties, except for these:

| Option                      | Default         | Meaning                                                                                 |
| --------------------------- | --------------- | --------------------------------------------------------------------------------------- |
| `timeout`                   | `10.0`          | Seconds to wait for broker requests                                                     |
| `window_size`               | `10000`         | Offsets per `kafka+offset` window                                                       |
| `time_bucket`               | `"millisecond"` | Deepest `kafka+time` level: `year` through `millisecond`                                |
| `list_format`               | `"arrow"`       | Extension used when listing message files                                               |
| `batch_size`                | `1024`          | Messages per Arrow record batch                                                         |
| `allow_admin`               | `False`         | Lets `mkdir` create topics and `rmdir` delete them                                      |
| `partitions`, `replication` | `-1`            | Settings for created topics; `-1` uses the broker default                               |
| `topic_config`              | `{}`            | Configuration for created topics                                                        |
| `value_format`              | `"binary"`      | Built-in or registered message value format; see [reference](docs/src/value-formats.md) |
| `value_options`             | `{}`            | Format-specific options, including Arrow message limits                                 |
| `value_schema`              | `None`          | `pyarrow.Schema` or fsspec-data schema reference                                        |
| `flatten_value`             | `False`         | Puts decoded value fields beside the message columns                                    |
| `key_column`                | `None`          | Input column for message keys when appending                                            |
| `partition_column`          | `None`          | Input column for partitions when appending                                              |
| `timestamp_column`          | `None`          | Input column for timestamps when appending                                              |
| `headers_column`            | `None`          | Input column for headers, a map, when appending                                         |

`isolation.level` defaults to `read_committed`: pending and aborted transactions are hidden. Set it to `read_uncommitted` to include them. Ordinary nontransactional messages remain visible.

Messages are read with `topic`, `partition`, `offset`, `timestamp`, `key`, `headers`, and `value` columns. With `value_format="json"`, `value` is a struct of the `value_schema` fields, which are null for tombstones. `flatten_value=True` puts the fields beside the other columns instead, which CSV needs because it cannot hold structs:

```python
schema = pa.schema([("id", pa.int64()), ("status", pa.string())])
frame = pd.read_csv("kafka://orders.csv", storage_options={**options, "value_format": "json", "value_schema": schema, "flatten_value": True})
```

`value_schema` can also be anything [fsspec-data](https://github.com/1kbgz/fsspec-data) resolves when it is installed, such as a list of `{"name": ..., "type": ...}` fields or a `SchemaRef` to a schema file or Confluent Schema Registry subject. `value_format="avro"` reads bare Avro records with an `.avsc` reference or an Avro schema dict. `value_format="confluent"` reads and writes values in Confluent wire format, with JSON Schema or Avro subjects. For Avro subjects, every registered version is fetched so older messages resolve to the referenced version's schema. Appends write the schema ID of the Confluent reference:

```python
from fsspec_data import SchemaRef

schema = SchemaRef("confluent://orders-value/versions/latest", storage_options={"registry_url": "http://localhost:8081"})
fs = fsspec.filesystem("kafka", **options, value_format="confluent", value_schema=schema, flatten_value=True)
```

Message-file suffixes resolve through `fsspec_data.DEFAULT_REGISTRY`, including registered
custom codecs and compound suffixes. The Python extension shares that registry with native
Kafka reads and appends. Codecs must encode the message schema for reads and decode rows for
appends; the existing message-column mapping still applies. CSV encodings omit headers and
require flattened values. Logical table-sink URLs reject registered encoding suffixes.
See the [codec registration guide](https://github.com/1kbgz/fsspec-data/blob/main/docs/how-to-register-codecs.md)
to register an implementation or package entry point.

Topics are append-only. Opening `topic.format`, or `topic/partition.format` in `kafka+offset`, with mode `"ab"` produces messages when it closes. Binary, JSON, Avro, and Confluent formats produce one message per row. Arrow batches adjacent rows with matching message fields; see [how to use value formats](docs/src/how-to-use-value-formats.md). The mapped columns set the message fields, and the remaining columns are the value: a JSON object with `value_format="json"`, an Avro record with Avro values, an Arrow batch with `value_format="arrow"`, or a single binary or string column with `value_format="binary"`. CSV and JSON Lines columns are typed from `value_schema`.

```python
fs = fsspec.filesystem("kafka", **options, value_format="json", value_schema=schema, key_column="order_id")
with fs.open("orders.parquet", "ab") as file:
    frame.to_parquet(file)
```

Options can also come from fsspec configuration, for example `FSSPEC_KAFKA='{"bootstrap.servers": "localhost:9092"}'`.

`fs.metadata("orders")` returns a topic's configuration and, for each partition, its leader, replicas, in-sync replicas, and low and high watermarks. `fs.metadata("orders/0")` returns one partition's. `fs.offsets_for_time("orders", time)` returns the first offset at or after a time in each partition.

`kafka+time` nests UTC time buckets from years down to `time_bucket`, which defaults to milliseconds. Each bucket is a directory of the next level, and with an extension, such as `orders/2026/11.parquet`, a file of its messages. Buckets at the `time_bucket` level and the ISO weeks in `topic/weeks/` are listed as files. Listings cover the time between a topic's first and last messages. Reads use the broker's time index, which assumes timestamps increase with offsets within a partition.

```python
fs = fsspec.filesystem("kafka+time", **options, time_bucket="hour")
fs.ls("orders/2026/11/17", detail=False)  # ["orders/2026/11/17/00.arrow", ...]
frame = pd.read_parquet("kafka+time://orders/weeks/2026-W47.parquet", storage_options=options)
```

`kafka+records` keeps the latest value of each key in a compacted topic, so it works as a key-value store. Writing a key produces a message and deleting it produces a tombstone. With `allow_admin=True`, `mkdir("state")` creates a compacted topic without time retention.

```python
state = fsspec.get_mapper("kafka+records://state", **options)
state["user/42"] = b"..."
```

`kafka+history` lists the same keys in any topic, and each key reads as a `list_format` file of every retained message with that key, including tombstones. Listing keys and reading a key both read the whole topic.

Every Kafka filesystem is an [fsspec-data](https://github.com/1kbgz/fsspec-data) data source, so a `dataview` renders its topics, partitions, time buckets, and keys as Parquet, CSV, or JSON files, and each topic's and partition's metadata as `.metadata.json`:

```python
frame = pd.read_parquet("dataview://orders/2026.parquet::kafka+time://", storage_options={"kafka+time": options})
```

`fs.stream` follows a topic or one partition as it grows, returning `pyarrow.RecordBatch` objects with the same columns as `.arrow` files. It starts at `"end"` by default; `"beginning"`, a `datetime`, or the `positions` of an earlier stream are also accepted.

```python
with fs.stream("orders", start="beginning") as stream:
    for batch in stream:  # waits for new messages
        handle(batch)
        save(stream.positions)  # {partition: next offset}, to resume with start=positions
```

From Rust, register the Kafka protocols with an fsspec-rs `FilesystemRegistry` and open URLs with the same storage options. `value_format` selects a registered codec, `value_schema` accepts serialized Rust Arrow schema JSON, and `topic_config.<name>` keys set the configuration of created topics. See the [value-format reference](docs/src/value-formats.md#registry) for codec registration and options.

```rust
let mut registry = fsspec_rs::FilesystemRegistry::default();
fsspec_kafka::register(&mut registry);
let options = [("bootstrap.servers".to_string(), "localhost:9092".to_string())].into();
let (fs, path) = registry.url_to_fs("kafka://orders/0", &options)?;
```

## Transactions

`TransactionalProducer` publishes messages across topics and partitions in one broker transaction. A replacement with the same `transactional_id` fences the previous producer. Topics must already exist.

```python
from fsspec_kafka import ProducerMessage, TransactionalProducer

with TransactionalProducer(options, transactional_id="orders-writer") as producer:
    producer.produce("orders", [ProducerMessage(b'{"id": 42}', partition=0)])
    producer.produce("receipts", [ProducerMessage(b"batch-42", key=b"orders")])
```

Clean context exit commits; an exception aborts unfinished work. Delivery offsets from `produce` do not confirm publication. A timed-out commit can have an unknown outcome and must be resolved before replaying messages. See [transaction states, errors, and limits](docs/src/transactions.md).

## Positioned table writes

`KafkaTableSink` writes Arrow rows as JSON messages and commits their expected positions and retry receipts in the same transaction. Reopening a writer preserves retry keys, so resubmitting a committed batch does not append its rows again. `commit` keeps the table open; `finish` marks it complete.

The first implementation uses dedicated single-partition data and compacted metadata topics, both with time and size deletion disabled. See [Kafka table sink configuration, recovery, and limits](docs/src/sink.md).

## Data-source and sink URLs

With fsspec-data's source/sink registry installed, source entry points cover each
Kafka filesystem view. Sink entry points support `kafka` and `kafka+offset`:

```python
from fsspec_data import open_source, open_sink

source, path = open_source(
    "kafka://orders/0", options={"bootstrap.servers": "rp:9092"}
)
sink = open_sink(
    "kafka://orders",
    options={"bootstrap.servers": "rp:9092", "metadata_topic": "orders-state"},
)
```

Sink URLs identify a logical topic, without a partition, window, or encoding suffix.
The metadata topic is required explicitly. Existing sink requirements for dedicated
data/metadata topics, transactions, and completion still apply. Writer options accept
`KafkaSinkOptions` or a mapping with the same fields.

> [!NOTE]
> This library was generated using [copier](https://copier.readthedocs.io/en/stable/) from the [Base Python Project Template repository](https://github.com/python-project-templates/base).

Kafka topics and partitions also support the [shared source watch API](docs/src/watch.md) with resumable per-partition offsets.
