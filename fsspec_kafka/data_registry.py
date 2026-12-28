"""Data-source and positioned table-sink entry points for Kafka URLs."""

from __future__ import annotations

from fsspec.core import url_to_fs
from fsspec_data import DEFAULT_REGISTRY

from ._storage_options import KafkaFileSystemOptions, KafkaSinkStorageOptions
from .sink import KafkaTableSink


def open_kafka_source(url, options):
    protocol, separator, path = url.partition("://")
    if not separator or protocol.lower() not in {"kafka", "kafka+offset", "kafka+time", "kafka+records", "kafka+history"}:
        raise ValueError("expected a Kafka source URL")
    return url_to_fs(f"{protocol.lower()}://{path}", **dict(options))


def open_kafka_sink(url, options):
    protocol, separator, topic = url.partition("://")
    if not separator or protocol.lower() not in {"kafka", "kafka+offset"} or not topic or any(c in topic for c in "/?#"):
        raise ValueError("Kafka sink URL must identify one logical topic: kafka://topic")
    options = dict(options)
    metadata_topic = options.pop("metadata_topic", None)
    if not isinstance(metadata_topic, str) or not metadata_topic:
        raise ValueError("Kafka sinks require an explicit metadata_topic option")
    if DEFAULT_REGISTRY.from_path(topic) is not None:
        raise ValueError("Kafka sink URL requires a logical topic without an encoding suffix")
    return KafkaTableSink(options, topic, metadata_topic)


open_kafka_source.storage_options_type = KafkaFileSystemOptions  # ty: ignore[missing-attribute]
open_kafka_sink.storage_options_type = KafkaSinkStorageOptions  # ty: ignore[missing-attribute]
