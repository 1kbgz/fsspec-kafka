import json
import os
import time
import uuid

import pyarrow as pa
import pytest
from fsspec_data import ManifestTable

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
        assert [s.progress for s in archive_snapshots(destinations[0], through=receipt)] == [1]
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
        with pytest.raises(ValueError, match="different publication"):
            next(archive_snapshots(destinations[1], through=receipt))
        with pytest.raises(OSError) as error:
            KafkaIngestor(config, topic, 0, destinations[0], source_id=topic)
        assert vars(error.value)["kind"] == "conflict"
    finally:
        fs.rmdir(topic)


def test_segmented_archive_survives_process_exit_after_old_history_bound(tmp_path):
    import subprocess
    import sys

    config = {"bootstrap.servers": BOOTSTRAP}
    topic = f"fsspec-kafka-rollover-{uuid.uuid4().hex}"
    fs = KafkaFileSystem(**config, allow_admin=True, partitions=1, skip_instance_cache=True)
    destination = str(tmp_path / "archive")
    fs.mkdir(topic)
    try:
        with TransactionalProducer(config, transactional_id=topic) as producer:
            messages = [
                ProducerMessage(
                    None if i % 5 == 0 else str(i).encode(), key=bytes([i % 256]), partition=0, headers=(("x", None), ("x", b""), ("x", b"\xff"))
                )
                for i in range(270)
            ]
            offsets = producer.produce(topic, messages)
        # Exit after the broker data has been published but before the caller saves its receipt.
        child = subprocess.run(
            [
                sys.executable,
                "-c",
                """
import os, sys, time
from fsspec_kafka import DEFAULT_VALUE_FORMATS, IngestOptions, KafkaIngestor
broker, topic, path = sys.argv[1:]
worker = KafkaIngestor({"bootstrap.servers": broker}, topic, 0, path, source_id=topic,
                       options=IngestOptions(batch_size=1, batches_per_segment=8, max_history_reads=16))
deadline = time.monotonic() + 90
count = 0
while time.monotonic() < deadline:
    if worker.poll(0.2) is not None:
        count += 1
        if count == 264:
            os._exit(19)
raise RuntimeError("archive did not reach the crash checkpoint")
""",
                BOOTSTRAP,
                topic,
                destination,
            ],
            timeout=120,
            check=False,
        )
        assert child.returncode == 19
        with KafkaIngestor(config, topic, 0, destination, source_id=topic, options=IngestOptions(batch_size=1, max_history_reads=16)) as resumed:
            assert resumed.next_offset == offsets[263].offset + 1
            receipts = []
            deadline = time.monotonic() + 30
            while len(receipts) != 6:
                assert time.monotonic() < deadline
                receipt = resumed.poll(0.2)
                if receipt:
                    receipts.append(receipt)
            finished = resumed.finish()
        assert finished["next_offset"] == offsets[-1].offset + 1
        rows = [row for snap in archive_snapshots(destination) for batch in snap.scan() for row in batch.to_pylist()]
        assert [row["offset"] for row in rows] == [offset.offset for offset in offsets]
        assert [row["key"] for row in rows] == [m.key for m in messages]
        assert [row["value"] for row in rows] == [m.value for m in messages]
        assert all(json.loads(row["headers_json"]) == [["x", None], ["x", []], ["x", [255]]] for row in rows)
        pinned = list(archive_snapshots(destination, through=receipts[0]))
        assert sum(s.num_rows for s in pinned) == 265
        assert pinned[-1].generation == receipts[0]["publication"]["recovery"]["generation"]
        assert not pinned[-1].complete
        with pytest.raises(OSError) as exc:
            KafkaIngestor(config, topic, 0, destination, source_id=topic)
        assert vars(exc.value)["kind"] == "conflict"
    finally:
        fs.rmdir(topic)


def test_decoded_archive_repeats_offsets_and_resumes_across_segments(tmp_path):
    schema = pa.schema([("ids", pa.list_(pa.int64()))])
    batch = pa.record_batch([[[7, 8], []]], schema=schema)
    codec = DEFAULT_VALUE_FORMATS.get("arrow", schema=schema)
    [(count, payload)] = codec.encode(batch, 1024 * 1024)
    assert count == 2
    config = {"bootstrap.servers": BOOTSTRAP}
    fs = KafkaFileSystem(**config, allow_admin=True, partitions=1, skip_instance_cache=True)
    topic = f"fsspec-decoded-{uuid.uuid4().hex}"
    root = str(tmp_path / "decoded")
    fs.mkdir(topic)
    try:
        with TransactionalProducer(config, transactional_id=topic) as producer:
            sent = producer.produce(
                topic,
                [
                    ProducerMessage(payload, key=b"a", partition=0, headers=(("x", b"1"), ("x", None))),
                    ProducerMessage(None, key=b"a", partition=0),
                ],
            )
        with KafkaIngestor(
            config, topic, 0, root, source_id=topic, value_format=codec, options=IngestOptions(batch_size=1, batches_per_segment=1)
        ) as first:
            published = publish(first, 2)
            assert published["next_offset"] == sent[0].offset + 1
        for changed in (None, DEFAULT_VALUE_FORMATS.get("arrow", schema=pa.schema([("id", pa.int64())]))):
            with pytest.raises(OSError) as exc:
                KafkaIngestor(config, topic, 0, root, source_id=topic, value_format=changed)
            assert vars(exc.value)["kind"] == "conflict"
        with KafkaIngestor(config, topic, 0, root, source_id=topic, value_format=DEFAULT_VALUE_FORMATS.get("arrow", schema=schema)) as second:
            assert second.next_offset == published["next_offset"]
            last = publish(second, 1)
            assert last["next_offset"] == sent[1].offset + 1
        rows = [row for snap in archive_snapshots(root, through=last) for batch in snap.scan() for row in batch.to_pylist()]
        assert [(r["partition"], r["offset"], r["value_row"]) for r in rows] == [
            (0, sent[0].offset, 0),
            (0, sent[0].offset, 1),
            (0, sent[1].offset, None),
        ]
        assert [r["value"] for r in rows] == [{"ids": [7, 8]}, {"ids": []}, None]
        assert rows[0]["headers"] == rows[1]["headers"] == [("x", b"1"), ("x", None)]
    finally:
        fs.rmdir(topic)
