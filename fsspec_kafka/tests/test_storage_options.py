import json
import pickle

import fsspec
import pyarrow as pa
import pytest

from fsspec_kafka import KafkaFileSystem, KafkaHistoryFileSystem, KafkaIngestor, KafkaRecordsFileSystem, KafkaTimeFileSystem

# Nothing listens here; librdkafka connects only when a request is made.
OPTIONS = {"bootstrap.servers": "127.0.0.1:1", "skip_instance_cache": True}


@pytest.mark.parametrize(
    ("protocol", "cls"),
    [
        ("kafka", KafkaFileSystem),
        ("kafka+offset", KafkaFileSystem),
        ("kafka+time", KafkaTimeFileSystem),
        ("kafka+records", KafkaRecordsFileSystem),
        ("kafka+history", KafkaHistoryFileSystem),
    ],
)
def test_kafka_protocols_are_registered(protocol, cls):
    assert fsspec.get_filesystem_class(protocol) is cls
    fs, path = fsspec.core.url_to_fs(f"{protocol}://orders/2026", **OPTIONS)
    assert type(fs) is cls
    assert path == "orders/2026"


def test_storage_options_are_librdkafka_properties():
    fs = fsspec.filesystem("kafka", **OPTIONS, **{"enable.ssl.certificate.verification": False, "message.max.bytes": 2_000_000})
    assert isinstance(fs, KafkaFileSystem)


def test_ingestor_rejects_nested_destination_options():
    with pytest.raises(TypeError, match="storage_options values"):
        KafkaIngestor({}, "orders", 0, "s3://bucket/orders", source_id="orders", storage_options={"endpoint_url": ["localhost"]})


def test_unknown_librdkafka_properties_are_rejected():
    with pytest.raises(OSError, match="no.such.property"):
        KafkaFileSystem(**OPTIONS, **{"no.such.property": "1"})


def test_invalid_options_are_rejected():
    with pytest.raises(ValueError):
        KafkaFileSystem(**OPTIONS, list_format="xlsx")
    with pytest.raises(ValueError):
        KafkaFileSystem(**OPTIONS, window_size=0)
    with pytest.raises(ValueError, match="time_bucket"):
        KafkaTimeFileSystem(**OPTIONS, time_bucket="week")


@pytest.mark.parametrize(
    "options",
    [
        {"value_format": "json"},
        {"value_format": "confluent"},
        {"value_format": "avro", "value_schema": pa.schema([("id", pa.int64())])},
        {"value_schema": pa.schema([("id", pa.int64())])},
        {"flatten_value": True},
        {"value_format": "avro", "value_schema": {"type": "record", "name": "Order", "fields": [{"name": "id", "type": "nope"}]}},
        {"value_format": "json", "value_schema": pa.schema([("offset", pa.int64())]), "flatten_value": True},
    ],
)
def test_invalid_value_options_are_rejected(options):
    with pytest.raises(ValueError):
        KafkaFileSystem(**OPTIONS, **options)


def test_value_schemas_can_be_fsspec_data_schemas(tmp_path):
    fields = [{"name": "id", "type": "int64"}, {"name": "name", "type": "string"}]
    KafkaFileSystem(**OPTIONS, value_format="json", value_schema=fields)

    path = tmp_path / "value.json"
    path.write_text('{"type": "object", "properties": {"id": {"type": "integer"}}}')
    KafkaFileSystem(**OPTIONS, value_format="confluent", value_schema={"url": str(path), "format": "json-schema"})

    avro = {"type": "record", "name": "Order", "fields": [{"name": "id", "type": "long"}]}
    KafkaFileSystem(**OPTIONS, value_format="avro", value_schema=avro)
    path = tmp_path / "order.avsc"
    path.write_text(json.dumps(avro))
    KafkaFileSystem(**OPTIONS, value_format="avro", value_schema=str(path))

    with pytest.raises(FileNotFoundError):
        KafkaFileSystem(**OPTIONS, value_format="json", value_schema={"url": str(tmp_path / "missing.json"), "format": "json-schema"})


def test_confluent_schema_references_are_rejected(monkeypatch):
    import fsspec_data.confluent

    document = fsspec_data.confluent.ConfluentSchemaDocument("{}", "AVRO", "orders-value", "1", "4", ({"name": "base"},))
    monkeypatch.setattr(fsspec_data.confluent, "fetch_confluent_schema", lambda url, options: document)
    reference = {"url": "confluent://orders-value/versions/latest", "storage_options": {"registry_url": "http://registry"}}

    with pytest.raises(ValueError, match="references"):
        KafkaFileSystem(**OPTIONS, value_format="confluent", value_schema=reference)


def test_filesystem_pickles_from_its_options():
    fs = KafkaFileSystem(**OPTIONS, window_size=100, value_format="json", value_schema=pa.schema([("id", pa.int64())]))
    assert pickle.loads(pickle.dumps(fs)).storage_options == fs.storage_options


@pytest.mark.parametrize("start", ["latest", 5, None])
def test_invalid_stream_starts_are_rejected(start):
    fs = KafkaFileSystem(**OPTIONS)
    with pytest.raises((TypeError, ValueError)):
        fs.stream("orders", start=start)


@pytest.mark.parametrize("protocol", ["kafka", "kafka+offset", "kafka+time", "kafka+records", "kafka+history"])
def test_source_factory_advertises_the_filesystem_options(protocol):
    from dataclasses import is_dataclass

    from fsspec_kafka.data_registry import open_kafka_source

    options = open_kafka_source.storage_options_type  # ty: ignore[missing-attribute]
    assert options is fsspec.get_filesystem_class(protocol).storage_options_type
    assert is_dataclass(options)
    assert options(window_size=5).window_size == 5
    assert "secret" not in repr(options(topic_config={"sasl.password": "secret"}))


def test_kafka_validates_named_options_without_changing_passthrough():
    from fsspec_kafka.data_registry import open_kafka_sink

    schema = pa.schema([("id", pa.int64())])
    cls = fsspec.get_filesystem_class("kafka")
    assert cls.storage_options_type(value_schema=schema).value_schema is schema
    with pytest.raises((TypeError, ValueError), match="allow_admin"):
        cls(**OPTIONS, allow_admin=1)
    assert open_kafka_sink.storage_options_type(metadata_topic="orders_metadata").metadata_topic == "orders_metadata"  # ty: ignore[missing-attribute]
    with pytest.raises(ValueError, match="metadata_topic"):
        open_kafka_sink("kafka://orders", OPTIONS)


def test_kafka_preserves_integer_like_native_options():
    class WindowSize:
        def __index__(self):
            return 5

    window_size = WindowSize()
    fs = KafkaFileSystem(**OPTIONS, window_size=window_size)

    assert fs.storage_options["window_size"] is window_size
    assert fs.storage_options_type(window_size=window_size).window_size == 5


def test_kafka_validation_does_not_display_invalid_mapping_keys():
    with pytest.raises((TypeError, ValueError)) as exc:
        KafkaFileSystem.storage_options_type(topic_config={("secret",): "setting"})  # ty: ignore[invalid-argument-type]
    assert "secret" not in str(exc.value)
    error_json = getattr(exc.value, "json", None)
    if callable(error_json):
        assert "secret" not in error_json()
