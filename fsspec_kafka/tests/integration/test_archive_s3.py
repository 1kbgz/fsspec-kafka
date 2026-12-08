import os
import subprocess
import sys
import time
import uuid

import pyarrow as pa
import pytest
from fsspec_rs import S3FileSystem

from fsspec_kafka import (
    DEFAULT_VALUE_FORMATS,
    IngestOptions,
    KafkaFileSystem,
    KafkaIngestor,
    ProducerMessage,
    TransactionalProducer,
    archive_snapshots,
)

BOOTSTRAP = os.environ.get("KAFKA_TEST_BOOTSTRAP", "")
ENDPOINT = os.environ.get("KAFKA_TEST_MINIO_ENDPOINT", "")
pytestmark = pytest.mark.skipif(not (BOOTSTRAP and ENDPOINT), reason="requires the Kafka and MinIO fixtures")


def writer(topic, destination):
    schema = pa.schema([("id", pa.int64())])
    return KafkaIngestor(
        {"bootstrap.servers": BOOTSTRAP},
        topic,
        0,
        destination,
        source_id=topic,
        options=IngestOptions(batch_size=1, batches_per_segment=2),
        value_format=DEFAULT_VALUE_FORMATS.get("arrow", schema=schema),
        storage_options={**minio_options(), "max_retries": 2, "virtual_hosted_style_request": False},
    )


def minio_options():
    return {"key": "minioadmin", "secret": "minioadmin", "region": "us-east-1", "endpoint_url": ENDPOINT}


def publish_one(worker):
    deadline = time.monotonic() + 30
    while time.monotonic() < deadline:
        receipt = worker.poll(0.2)
        if receipt is not None:
            return receipt
    raise AssertionError("no Kafka batch was published")


def test_decoded_s3_archive_recovers_after_publication():
    import polars as pl

    topic = f"archive-{uuid.uuid4().hex}"
    bucket = "kafka-archives"
    destination = f"s3://{bucket}/{topic}"
    kafka = KafkaFileSystem(**{"bootstrap.servers": BOOTSTRAP}, allow_admin=True, partitions=1)
    objects = S3FileSystem(bucket=bucket, **minio_options())
    schema = pa.schema([("id", pa.int64())])
    codec = DEFAULT_VALUE_FORMATS.get("arrow", schema=schema)

    def message(*ids):
        [(_, value)] = codec.encode(pa.record_batch([list(ids)], schema=schema), 1 << 20)
        return ProducerMessage(value, partition=0)

    def rows(through=None):
        columns = ["partition", "offset", "value_row", "value"]
        return [
            row
            for snapshot in archive_snapshots(destination, through=through, storage_options=minio_options())
            for batch in snapshot.scan(columns=columns)
            for row in pl.DataFrame(batch).select("partition", "offset", "value_row", pl.col("value").struct.field("id")).iter_rows()
        ]

    kafka.mkdir(topic)
    try:
        with TransactionalProducer({"bootstrap.servers": BOOTSTRAP}, transactional_id=topic) as producer:
            first, second = producer.produce(topic, [message(11, 12), message(21, 22)])
        with writer(topic, destination) as worker:
            pinned = publish_one(worker)
        first_rows = [(0, first.offset, 0, 11), (0, first.offset, 1, 12)]
        assert rows(pinned) == first_rows

        # The child publishes the second batch, sealing segment zero, and loses its receipt.
        child = subprocess.run([sys.executable, __file__, topic, destination], timeout=60, check=False)
        assert child.returncode == 19
        sealed_rows = [*first_rows, (0, second.offset, 0, 21), (0, second.offset, 1, 22)]
        assert rows() == sealed_rows

        with TransactionalProducer({"bootstrap.servers": BOOTSTRAP}, transactional_id=topic) as producer:
            [third] = producer.produce(topic, [message(31)])
        with writer(topic, destination) as resumed, writer(topic, destination) as competitor:
            assert resumed.next_offset == second.offset + 1
            receipt = publish_one(resumed)
            assert receipt["segment"] == 1
            assert receipt["next_offset"] == third.offset + 1
            with pytest.raises(OSError) as conflict:
                publish_one(competitor)
            assert vars(conflict.value)["kind"] == "conflict"
            finished = resumed.finish()
        expected = [*sealed_rows, (0, third.offset, 0, 31)]
        assert rows() == rows(finished) == expected
        assert rows(pinned) == first_rows
    finally:
        kafka.rmdir(topic)
        if objects.exists(topic):
            objects.rm(topic, recursive=True)


if __name__ == "__main__":
    worker = writer(*sys.argv[1:])
    publish_one(worker)
    os._exit(19)
