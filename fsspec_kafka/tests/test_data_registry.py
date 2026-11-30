import pytest

from fsspec_kafka import data_registry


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
