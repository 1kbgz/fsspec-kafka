# Message value formats

`value_format` selects the encoding of Kafka message payloads. Filename extensions select the rendered file encoding through fsspec-data. For example, an Arrow message payload can be read as `orders.parquet`.

The built-in value formats are `binary`, `json`, `avro`, `confluent`, and `arrow`. Existing formats keep one row per message. Registered formats can declare support for multiple rows per message. `KafkaTableSink` continues to publish JSON values; this registry configures `KafkaFileSystem` reads, streams, and file appends.

## Arrow values

`value_format="arrow"` requires `value_schema`. Each non-null Kafka value is a self-contained Arrow IPC stream containing exactly one nonempty record batch. Readers reject schema mismatches, multiple batches, trailing bytes, and values exceeding their configured limits. Readers and writers must use compatible schemas and limits; schemas are not inferred from the first message.

`value_options` accepts:

| Option                 | Default   | Meaning                                                                                            |
| ---------------------- | --------- | -------------------------------------------------------------------------------------------------- |
| `max_rows_per_message` | `1024`    | Maximum rows in an Arrow message value                                                             |
| `max_message_bytes`    | `1000000` | Uncompressed message budget, including an allowance for keys, headers, and Kafka framing on writes |

Both options require positive integers. Unknown options fail. Appends combine adjacent rows only when their keys, partitions, timestamps, and headers match. Batches split further to fit the byte budget. A row that cannot fit, including its schema and envelope, fails conversion before producing any messages from that input file.

`max_message_bytes` does not query the broker. It must fit the producer's `message.max.bytes` and the topic's `max.message.bytes`; those limits remain independently enforced. The framing allowance is conservative. The limit bounds accepted message sizes, not temporary Arrow allocations or the existing file-write buffer.

## Offsets, rows, and tombstones

Batched formats add a nullable unsigned `value_row` column. All rows from a message repeat its `partition`, `offset`, timestamp, key, and headers; `value_row` starts at zero for each message. A Kafka tombstone produces one null value row with a null `value_row`. An ordinary Arrow row containing null fields has a non-null `value_row`.

Path offset ranges and stream positions continue to count Kafka messages. `batch_size` limits input messages per read batch, so a returned batch can contain more rows. A stream returns complete messages and advances positions only after successful decoding. After a poll or decoding error, it must be reopened from its saved positions. Positions cannot resume partway through a message.

`flatten_value=True` expands value fields beside the message columns. Fields cannot collide with envelope names, including `value_row` for batched formats. Nested output preserves a null outer struct for tombstones.

## Registry

Python exports `ValueFormatRegistry`, `DEFAULT_VALUE_FORMATS`, and `register_value_format(name, factory, replace=False)`. A local registry configures independent codecs; filesystems use the default registry. Names are trimmed, lowercased, and limited to ASCII letters, digits, hyphens, and underscores.

Resolution order is explicit registrations, lazy entry points in `fsspec_kafka.value_formats`, then built-ins. Duplicate explicit registrations require `replace=True`. Duplicate entry points for a requested name, recursive imports, and failed imports raise errors. A failed provider does not fall back to a built-in. `names()` lists installed names without importing entry points. Existing filesystems and codec handles retain their configured implementations after replacement.

Factories receive keyword arguments `schema`, `avro_schema`, `avro_writers`, `schema_id`, and `options`. They return an object with:

| Member                           | Contract                                                                                |
| -------------------------------- | --------------------------------------------------------------------------------------- |
| `schema`                         | Stable `pyarrow.Schema` for value fields                                                |
| `batched`                        | Boolean indicating whether one message can contain multiple rows                        |
| `max_message_bytes`              | Positive integer message budget, or `None` for broker-only limits                       |
| `encode(batch, max_value_bytes)` | Ordered sequence of `(row_count, bytes_or_none)` pairs covering the input batch exactly |
| `decode(values)`                 | One record batch per non-null input value, and `None` for each tombstone                |

Unbatched codecs must return one row per message. Batched codecs must return positive row counts; tombstones always represent one row. Decoded schemas must match the declared fields. Filesystem appends pass only value columns to `encode`, removing configured key, partition, timestamp, and header columns. The byte budget passed to a codec already excludes the envelope allowance. Codec callbacks may be invoked concurrently; implementations are responsible for their own mutable state.

`registry.get(name, *, schema=None, avro_schema=None, avro_writers=(), schema_id=None, options=None)` configures a codec handle. Its `encode(batch, max_value_bytes)` returns `(row_count, bytes_or_none)` pairs. Its `decode(values)` returns a `pyarrow.StructArray` plus row counts per input message. The filesystem adds envelope columns separately. Python batches cross the native boundary through the Arrow C data interface, preserving schema metadata.

Rust exposes `ValueCodec`, `ValueCodecFactory`, `ValueCodecOptions`, and `ValueFormatRegistry`. `ValueFormat::from_name` resolves through `DEFAULT_VALUE_FORMATS`; `ValueFormat::registered` accepts a retained `Arc<dyn ValueCodec>` from a local registry. Legacy enum variants remain available. Rust decoders return `DecodedValues` containing a nullable struct array and counts per message; encoders return `EncodedValue` items. The filesystem validates counts, schemas, tombstones, and encoded size before using their output.

The native filesystem factory accepts registered `value_format` names, `value_options` as a JSON object, and `value_schema` as serialized Rust Arrow `Schema` JSON. `avro_schema`, `avro_writers`, and `value_schema_id` configure Avro/Confluent formats. In Python wheels, libfsspec's Kafka factory uses the extension's value registry, including Python registrations and lazy entry points. Independently linked Rust copies have separate registries.

See [how to use Arrow values and register a codec](how-to-use-value-formats.md).
