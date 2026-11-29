__version__ = "0.3.2"

# The extension links libfsspec from the fsspec_rs package, which puts its lib/ on the DLL path.
import fsspec_rs

from .filesystem import KafkaFile, KafkaFileSystem, KafkaHistoryFileSystem, KafkaRecordsFileSystem, KafkaStream, KafkaTimeFileSystem
from .fsspec_kafka import builtin_features, librdkafka_version, linked_to_libfsspec, list_topics
from .sink import KafkaBatchReceipt, KafkaPublicationReceipt, KafkaRecoveryToken, KafkaSinkOptions, KafkaTableSink, KafkaTableWriter
from .transaction import ProducedOffset, ProducerMessage, TransactionalProducer

__all__ = (
    "KafkaBatchReceipt",
    "KafkaFile",
    "KafkaFileSystem",
    "KafkaHistoryFileSystem",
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
    "builtin_features",
    "librdkafka_version",
    "linked_to_libfsspec",
    "list_topics",
)
