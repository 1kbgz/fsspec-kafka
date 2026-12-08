__version__ = "0.4.0"

# The extension links libfsspec from the fsspec_rs package, which puts its lib/ on the DLL path.
import fsspec_rs

from .filesystem import KafkaFile, KafkaFileSystem, KafkaHistoryFileSystem, KafkaRecordsFileSystem, KafkaStream, KafkaTimeFileSystem
from .fsspec_kafka import builtin_features, librdkafka_version, linked_to_libfsspec, list_topics
from .ingestion import IngestOptions, KafkaIngestor, archive_snapshots
from .sink import KafkaBatchReceipt, KafkaPublicationReceipt, KafkaRecoveryToken, KafkaSinkOptions, KafkaTableSink, KafkaTableWriter
from .transaction import ProducedOffset, ProducerMessage, TransactionalProducer
from .value_formats import DEFAULT_VALUE_FORMATS, ValueFormatRegistry, register_value_format

__all__ = (
    "DEFAULT_VALUE_FORMATS",
    "IngestOptions",
    "KafkaBatchReceipt",
    "KafkaFile",
    "KafkaFileSystem",
    "KafkaHistoryFileSystem",
    "KafkaIngestor",
    "KafkaPublicationReceipt",
    "KafkaRecordsFileSystem",
    "KafkaRecoveryToken",
    "KafkaSinkOptions",
    "KafkaStream",
    "KafkaTableSink",
    "KafkaTableWriter",
    "KafkaTimeFileSystem",
    "ProducedOffset",
    "ProducerMessage",
    "TransactionalProducer",
    "ValueFormatRegistry",
    "archive_snapshots",
    "builtin_features",
    "librdkafka_version",
    "linked_to_libfsspec",
    "list_topics",
    "register_value_format",
)
