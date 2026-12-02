# How to use Arrow values and register a codec

## Append Arrow batches

Use an existing topic and a schema shared by its producers and readers. Configure the message limits to fit your broker and producer settings:

```python
import fsspec
import pyarrow as pa
import pyarrow.parquet as pq

rows = pa.table({"id": [1, 2, 3], "price": [10.5, 11.0, 12.0]})
fs = fsspec.filesystem(
    "kafka",
    **{"bootstrap.servers": "localhost:9092"},
    value_format="arrow",
    value_schema=rows.schema,
    value_options={"max_rows_per_message": 1024, "max_message_bytes": 900_000},
    flatten_value=True,
)
with fs.open("orders/0.arrow", "ab") as file:
    with pa.ipc.new_stream(file, rows.schema) as writer:
        writer.write_table(rows)
with fs.open("orders/0.parquet") as file:
    result = pq.read_table(file)
```

Save stream positions after processing a complete returned batch:

```python
with fs.stream("orders/0", start="beginning") as stream:
    batch = stream.poll(timeout=10)
    if batch is not None:
        process(batch)
        save(stream.positions)
```

To resume, pass the saved mapping as `start`. See the [offset and tombstone contracts](value-formats.md#offsets-rows-and-tombstones).

## Register a Python value codec

Implement the value-format protocol. This example encodes one integer as UTF-8 bytes per message:

```python
import pyarrow as pa
from fsspec_kafka import register_value_format

class DecimalCodec:
    schema = pa.schema([("id", pa.int64())])
    batched = False
    max_message_bytes = 1024

    def encode(self, batch, max_value_bytes):
        return [(1, str(value).encode()) for value in batch.column("id").to_pylist()]

    def decode(self, values):
        return [
            None if value is None else pa.record_batch([[int(value)]], schema=self.schema)
            for value in values
        ]

def decimal_factory(*, schema, avro_schema, avro_writers, schema_id, options):
    return DecimalCodec()

register_value_format("decimal", decimal_factory)
```

Select it with `value_format="decimal"`. For automatic discovery, put the factory in an installed package and declare an entry point:

```toml
[project.entry-points."fsspec_kafka.value_formats"]
decimal = "my_package.values:decimal_factory"
```

Use `replace=True` only when intentionally replacing an existing registration. Construct a new filesystem after replacement; existing instances retain their codecs. With fsspec's instance cache, pass `skip_instance_cache=True` to request a new instance.

## Compare value codecs

Install the development dependencies, then run the benchmarks:

```bash
python -m pytest benchmarks --benchmark-json=benchmark.json
```

The pytest-benchmark JSON can be ingested by `benched`. These benchmarks compare encode/decode of 1,024 rows with 16 integer columns; they exclude broker I/O. Use a release build for performance measurements.
