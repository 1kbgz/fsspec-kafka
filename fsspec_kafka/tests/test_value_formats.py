import gc
from types import SimpleNamespace

import pyarrow as pa
import pytest

from fsspec_kafka import DEFAULT_VALUE_FORMATS, KafkaFileSystem, ValueFormatRegistry, register_value_format

SCHEMA = pa.schema([("id", pa.int64())], metadata={b"source": b"orders"})
BATCH = pa.record_batch([[1, 2, 3]], schema=SCHEMA)


class DecimalCodec:
    schema = SCHEMA
    batched = False
    max_message_bytes = 1024

    def encode(self, batch, max_value_bytes):
        assert batch.schema.equals(self.schema, check_metadata=True)
        return [(1, str(value).encode()) for value in batch.column(0).to_pylist()]

    def decode(self, values):
        return [None if value is None else pa.record_batch([[int(value)]], schema=self.schema) for value in values]


def factory(**kwargs):
    assert set(kwargs) == {"schema", "avro_schema", "avro_writers", "schema_id", "options"}
    return DecimalCodec()


def test_arrow_roundtrip_preserves_schema_metadata_and_tombstones():
    codec = DEFAULT_VALUE_FORMATS.get("arrow", schema=SCHEMA, options={"max_rows_per_message": 2})
    encoded = codec.encode(BATCH, 1_000_000)
    assert [count for count, _ in encoded] == [2, 1]
    for _, value in encoded:
        assert pa.ipc.open_stream(value).schema.equals(SCHEMA, check_metadata=True)
    values, counts = codec.decode([value for _, value in encoded] + [None])
    assert counts == [2, 1, 1]
    assert values.to_pylist() == [{"id": 1}, {"id": 2}, {"id": 3}, None]
    gc.collect()
    assert values[0].as_py() == {"id": 1}


def test_custom_codec_registration_and_retained_handle():
    registry = ValueFormatRegistry(discover_entry_points=False)
    registry.register(" Decimal ", factory)
    codec = registry.get("decimal", schema=SCHEMA)
    with pytest.raises(ValueError, match="already registered"):
        registry.register("decimal", factory)
    registry.register("decimal", lambda **kw: (_ for _ in ()).throw(ValueError("replacement")), replace=True)
    with pytest.raises(OSError, match="replacement"):
        registry.get("decimal")
    assert codec.encode(BATCH, 1024) == [(1, b"1"), (1, b"2"), (1, b"3")]
    values, counts = codec.decode([b"1", None, b"3"])
    assert values.to_pylist() == [{"id": 1}, None, {"id": 3}]
    assert counts == [1, 1, 1]
    with pytest.raises(OSError, match="invalid literal"):
        codec.decode([b"bad"])


def test_entry_points_are_lazy_and_explicit_registration_wins(monkeypatch):
    loads = []
    entries = [SimpleNamespace(name="decimal", load=lambda: loads.append("decimal") or factory)]
    monkeypatch.setattr("fsspec_kafka.value_formats.importlib.metadata.entry_points", lambda *, group: entries)
    registry = ValueFormatRegistry()
    assert "decimal" not in registry.names()
    assert loads == []
    registry.get("decimal")
    registry.get("decimal")
    assert loads == ["decimal"]
    explicit = ValueFormatRegistry()
    explicit.register("decimal", factory)
    explicit.get("decimal")
    assert loads == ["decimal"]


def test_duplicate_recursive_and_failed_entry_points(monkeypatch):
    entry = SimpleNamespace(name="decimal", load=lambda: factory)
    monkeypatch.setattr("fsspec_kafka.value_formats.importlib.metadata.entry_points", lambda **kw: [entry, entry])
    with pytest.raises(ValueError, match="duplicate"):
        ValueFormatRegistry().get("decimal")
    registry = ValueFormatRegistry()
    entry.load = lambda: registry.get("decimal")
    monkeypatch.setattr("fsspec_kafka.value_formats.importlib.metadata.entry_points", lambda **kw: [entry])
    with pytest.raises(RuntimeError, match="recursive"):
        registry.get("decimal")
    entry.load = lambda: (_ for _ in ()).throw(ImportError("missing dependency"))
    with pytest.raises(ImportError, match="missing dependency"):
        registry.get("decimal")
    entry.load = lambda: factory
    registry.get("decimal")


def test_filesystem_uses_registered_factory():
    calls = []

    def configured(**kwargs):
        calls.append(kwargs)
        return DecimalCodec()

    register_value_format("test-decimal-fs", configured)
    KafkaFileSystem(**{"bootstrap.servers": "localhost:1"}, value_format="test-decimal-fs", value_schema=SCHEMA, value_options={"setting": 7})
    assert len(calls) == 1
    assert calls[0]["schema"].equals(SCHEMA, check_metadata=True)
    assert calls[0]["options"] == {"setting": 7}


@pytest.mark.parametrize("result", [[], [None], [BATCH]])
def test_python_decoder_rejects_bad_cardinality(result):
    class BadCodec(DecimalCodec):
        def decode(self, values):
            return result

    registry = ValueFormatRegistry(discover_entry_points=False)
    registry.register("bad", lambda **kw: BadCodec())
    with pytest.raises(ValueError, match="cardinality|one batch"):
        registry.get("bad").decode([b"1"])


@pytest.mark.parametrize("options", [{"max_rows_per_message": 0}, {"max_message_bytes": -1}, {"unknown": 1}])
def test_arrow_options_are_checked_before_connecting(options):
    with pytest.raises(ValueError):
        KafkaFileSystem(**{"bootstrap.servers": "localhost:1"}, value_format="arrow", value_schema=SCHEMA, value_options=options)


def test_arrow_requires_schema_and_reserves_value_row():
    with pytest.raises(ValueError, match="require"):
        DEFAULT_VALUE_FORMATS.get("arrow")
    with pytest.raises(ValueError, match="value_row"):
        KafkaFileSystem(
            **{"bootstrap.servers": "localhost:1"}, value_format="arrow", value_schema=pa.schema([("value_row", pa.int64())]), flatten_value=True
        )
    codec = DEFAULT_VALUE_FORMATS.get("arrow", schema=SCHEMA, options={"max_message_bytes": 1})
    with pytest.raises(ValueError, match="exceeds"):
        codec.encode(BATCH, 1_000_000)


@pytest.mark.parametrize("result", [[], [(0, b"x")], [(4, b"x")], [(1, b"x" * 1025)], [(2, None)]])
def test_python_encoder_rejects_bad_counts_and_sizes(result):
    class BadCodec(DecimalCodec):
        def encode(self, batch, max_value_bytes):
            return result

    registry = ValueFormatRegistry(discover_entry_points=False)
    registry.register("bad", lambda **kw: BadCodec())
    with pytest.raises(ValueError, match="row counts|omitted|budget"):
        registry.get("bad").encode(BATCH, 1024)


def test_native_filesystem_discovers_value_entrypoint(monkeypatch):
    loads = []
    entry = SimpleNamespace(name="test-native-lazy", load=lambda: loads.append("loaded") or factory)
    monkeypatch.setattr(DEFAULT_VALUE_FORMATS, "_entries", {entry.name: [entry]})
    assert loads == []
    KafkaFileSystem(**{"bootstrap.servers": "localhost:1"}, value_format=entry.name, skip_instance_cache=True)
    assert loads == ["loaded"]


def test_unrelated_invalid_entrypoint_does_not_block_builtins(monkeypatch):
    entry = SimpleNamespace(name="invalid/name", load=lambda: pytest.fail("must remain unloaded"))
    monkeypatch.setattr("fsspec_kafka.value_formats.importlib.metadata.entry_points", lambda **kw: [entry])
    assert ValueFormatRegistry().get("arrow", schema=SCHEMA).encode(BATCH, 1_000_000)
