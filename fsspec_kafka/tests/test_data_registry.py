import pytest

from fsspec_kafka import data_registry


@pytest.mark.parametrize("protocol", ["kafka", "kafka+offset", "kafka+time", "kafka+records", "kafka+history"])
def test_source_preserves_path_and_connection_options(monkeypatch, protocol):
    calls = []
    source = object()

    def url_to_fs(url, **options):
        calls.append((url, options))
        return source, "orders/0/0-1000"

    monkeypatch.setattr(data_registry, "url_to_fs", url_to_fs)
    options = {"bootstrap.servers": "rp:9092", "sasl.username": "user", "sasl.password": "secret"}
    assert data_registry.open_kafka_source(f"{protocol.upper()}://orders/0/0-1000", options) == (source, "orders/0/0-1000")
    assert calls == [(f"{protocol}://orders/0/0-1000", options)]


@pytest.mark.parametrize("url", ["orders", "file://orders", "kafka+unknown://orders"])
def test_source_rejects_non_kafka_urls(url):
    with pytest.raises(ValueError, match="expected a Kafka source URL"):
        data_registry.open_kafka_source(url, {})


def test_sink_options_preserve_credentials_and_explicit_metadata(monkeypatch):
    monkeypatch.setattr(data_registry, "KafkaTableSink", lambda config, topic, metadata: (config, topic, metadata))
    options = {"bootstrap.servers": "rp:9092", "sasl.username": "user", "sasl.password": "secret", "metadata_topic": "orders-state"}
    config, topic, metadata = data_registry.open_kafka_sink("kafka://orders", options)
    assert topic == "orders" and metadata == "orders-state"
    assert config == {k: v for k, v in options.items() if k != "metadata_topic"}
    assert options["metadata_topic"] == "orders-state"


@pytest.mark.parametrize("url", ["kafka://orders/0", "kafka://orders/0/0-1000.parquet", "kafka+time://orders", "kafka://orders.parquet"])
def test_sink_rejects_partition_windows_and_renderings(url):
    with pytest.raises(ValueError):
        data_registry.open_kafka_sink(url, {"metadata_topic": "orders-state"})


def test_metadata_topic_is_not_guessed():
    with pytest.raises(ValueError, match="explicit metadata_topic"):
        data_registry.open_kafka_sink("kafka://orders", {})
