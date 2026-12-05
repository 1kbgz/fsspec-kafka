import json
import os
import time
import uuid

import pyarrow as pa
import pytest
from fsspec_data import ManifestTable

from fsspec_kafka import IngestOptions, KafkaFileSystem, KafkaIngestor, ProducerMessage, TransactionalProducer

BOOTSTRAP = os.environ.get("KAFKA_TEST_BOOTSTRAP", "")
pytestmark = pytest.mark.skipif(not BOOTSTRAP, reason="KAFKA_TEST_BOOTSTRAP not set")


def publish(ingestor, count):
    deadline = time.monotonic() + 15
    while True:
        receipt = ingestor.poll(0.2)
        if receipt is not None and receipt["publication"]["num_rows"] >= count:
            return receipt
        assert time.monotonic() < deadline


def test_original_messages_resume_independently_per_partition(tmp_path):
    config = {"bootstrap.servers": BOOTSTRAP}
    fs = KafkaFileSystem(**config, allow_admin=True, partitions=2, skip_instance_cache=True)
    topic = f"fsspec-kafka-ingestion-{uuid.uuid4().hex}"
    fs.mkdir(topic)
    destinations = [str(tmp_path / str(p)) for p in range(2)]
    options = IngestOptions(batch_size=1)
    try:
        with TransactionalProducer(config, transactional_id=topic) as producer:
            sent = producer.produce(
                topic,
                [
                    ProducerMessage(b"first", key=b"\x00\xff", partition=0, headers=(("x", None), ("x", b""), ("x", b"\xff"))),
                    ProducerMessage(b"other", partition=1),
                ],
            )
        with KafkaIngestor(config, topic, 0, destinations[0], source_id=topic, options=options) as first:
            receipt = publish(first, 1)
            checkpoint = sent[0].offset + 1
            assert receipt["next_offset"] == first.next_offset == checkpoint
        assert first.closed
        assert not ManifestTable(destinations[0]).snapshot().complete
        with TransactionalProducer(config, transactional_id=topic) as producer:
            more = producer.produce(topic, [ProducerMessage(None, key=b"deleted", partition=0), ProducerMessage(b"", partition=0)])
        with KafkaIngestor(config, topic, 1, destinations[1], source_id=topic) as second:
            publish(second, 1)
            second.finish()
        with KafkaIngestor(config, topic, 0, destinations[0], source_id=topic, options=options) as first:
            assert first.next_offset == checkpoint
            assert publish(first, 3)["next_offset"] == more[-1].offset + 1
            assert first.poll(0.1) is None
            first.finish()
        snapshot = ManifestTable(destinations[0]).snapshot()
        rows = pa.Table.from_batches(list(snapshot.scan())).to_pylist()
        assert snapshot.complete
        assert [r["offset"] for r in rows] == [sent[0].offset, *[m.offset for m in more]]
        assert [r["value"] for r in rows] == [b"first", None, b""]
        assert rows[0]["key"] == b"\x00\xff"
        assert rows[0]["timestamp_ms"] is not None
        assert json.loads(rows[0]["headers_json"]) == [["x", None], ["x", []], ["x", [255]]]
        assert all(r["topic"] == topic and r["partition"] == 0 for r in rows)
        other = pa.Table.from_batches(list(ManifestTable(destinations[1]).snapshot().scan())).to_pylist()
        assert len(other) == 1 and other[0]["value"] == b"other" and other[0]["partition"] == 1
        with pytest.raises(OSError) as error:
            KafkaIngestor(config, topic, 0, destinations[0], source_id=topic)
        assert vars(error.value)["kind"] == "conflict"
    finally:
        fs.rmdir(topic)
