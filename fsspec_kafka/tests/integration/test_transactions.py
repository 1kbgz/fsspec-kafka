import gc
import os
import subprocess
import sys
import time
import uuid

import pytest
from pyarrow import ipc

from fsspec_kafka import KafkaFileSystem, KafkaRecordsFileSystem, ProducerMessage, TransactionalProducer

BOOTSTRAP = os.environ.get("KAFKA_TEST_BOOTSTRAP", "")
pytestmark = pytest.mark.skipif(not BOOTSTRAP, reason="KAFKA_TEST_BOOTSTRAP not set")


@pytest.fixture
def destination():
    config = {"bootstrap.servers": BOOTSTRAP}
    fs = KafkaFileSystem(**config, allow_admin=True, partitions=1, skip_instance_cache=True)
    topics = [f"fsspec-kafka-transaction-{uuid.uuid4().hex}" for _ in range(2)]
    for topic in topics:
        fs.mkdir(topic)
    yield config, fs, topics
    for topic in topics:
        fs.rmdir(topic)


def values(fs, topic):
    data = fs.cat_file(f"{topic}/0.arrow?start=0&limit=1000")
    return ipc.open_stream(data).read_all().column("value").to_pylist()


def assert_visible(fs, topic, expected):
    deadline = time.monotonic() + 10
    while True:
        actual = values(fs, topic)
        if actual == expected:
            return
        assert time.monotonic() < deadline, (actual, expected)
        time.sleep(0.05)


def test_commit_and_abort_keep_markers_with_data(destination):
    config, fs, (data, markers) = destination
    raw = KafkaFileSystem(**config, **{"isolation.level": "read_uncommitted"}, skip_instance_cache=True)
    producer = TransactionalProducer(config, transactional_id=data)
    try:
        producer.begin()
        offsets = producer.produce(data, [ProducerMessage(b"pending", key=b"key", partition=0, headers=(("source", b"test"),))])
        assert offsets[0].partition == 0
        assert values(raw, data) == [b"pending"]
        assert values(fs, data) == []
        producer.abort()
        assert values(fs, data) == []
        producer.begin()
        producer.produce(data, [ProducerMessage(b"published", partition=0)])
        producer.produce(markers, [ProducerMessage(b"receipt", partition=0)])
        producer.commit()
        assert producer.state == "ready"
        assert_visible(fs, data, [b"published"])
        assert_visible(fs, markers, [b"receipt"])
    finally:
        producer.close()


def test_replacement_producer_fences_old_writer(destination):
    config, fs, (data, _) = destination
    first = TransactionalProducer(config, transactional_id=data)
    replacement = None
    try:
        first.begin()
        first.produce(data, [ProducerMessage(b"old", partition=0)])
        replacement = TransactionalProducer(config, transactional_id=data)
        with pytest.raises(OSError) as error:
            first.commit()
        assert vars(error.value)["kind"] == "conflict"
        assert vars(error.value)["retry_safe"] is False
        assert first.state == "failed"
        replacement.begin()
        replacement.produce(data, [ProducerMessage(b"new", partition=0)])
        replacement.commit()
        assert_visible(fs, data, [b"new"])
    finally:
        first.close()
        if replacement is not None:
            replacement.close()


def test_context_exception_explicit_close_and_drop_abort(destination):
    config, fs, (data, _) = destination
    with pytest.raises(RuntimeError), TransactionalProducer(config, transactional_id=data) as producer:
        producer.produce(data, [ProducerMessage(b"exception", partition=0)])
        raise RuntimeError("stop")
    assert values(fs, data) == []
    producer = TransactionalProducer(config, transactional_id=data)
    producer.begin()
    producer.produce(data, [ProducerMessage(b"closed", partition=0)])
    producer.close()
    assert values(fs, data) == []
    producer = TransactionalProducer(config, transactional_id=data)
    producer.begin()
    producer.produce(data, [ProducerMessage(b"dropped", partition=0)])
    del producer
    gc.collect()
    assert values(fs, data) == []
    with TransactionalProducer(config, transactional_id=data) as producer:
        producer.produce(data, [ProducerMessage(b"clean", partition=0)])
    assert_visible(fs, data, [b"clean"])


def test_limits_reject_before_sending_and_leave_transaction_usable(destination):
    config, fs, (data, _) = destination
    with TransactionalProducer(config, transactional_id=data, max_batch_bytes=4, max_batch_messages=1) as producer:
        with pytest.raises(ValueError):
            producer.produce(data, [ProducerMessage(b"large")])
        with pytest.raises(ValueError):
            producer.produce(data, (ProducerMessage(b"x") for _ in range(2)))
        assert producer.state == "active"
        producer.produce(data, [ProducerMessage(b"ok", partition=0)])
    assert_visible(fs, data, [b"ok"])


@pytest.mark.parametrize("commit", [False, True])
def test_process_exit_resolved_by_replacement_epoch(destination, commit):
    config, fs, (data, _) = destination
    code = """
import os, sys
from fsspec_kafka import ProducerMessage, TransactionalProducer
writer = TransactionalProducer({'bootstrap.servers': sys.argv[1]}, transactional_id=sys.argv[2])
writer.begin()
writer.produce(sys.argv[2], [ProducerMessage(b'previous', partition=0)])
if sys.argv[3] == 'True':
    writer.commit()
os._exit(0)
"""
    subprocess.run([sys.executable, "-c", code, BOOTSTRAP, data, str(commit)], check=True, timeout=30)
    with TransactionalProducer(config, transactional_id=data) as producer:
        producer.produce(data, [ProducerMessage(b"replacement", partition=0)])
    assert_visible(fs, data, ([b"previous"] if commit else []) + [b"replacement"])


@pytest.fixture
def records_destination():
    config = {"bootstrap.servers": BOOTSTRAP}
    records = KafkaRecordsFileSystem(**config, allow_admin=True, partitions=1, skip_instance_cache=True)
    topic = f"fsspec-kafka-transaction-{uuid.uuid4().hex}"
    records.mkdir(topic)
    yield config, records, topic
    records.rmdir(topic)


def test_records_index_revisits_pending_transactions(records_destination):
    config, records, data = records_destination
    with TransactionalProducer(config, transactional_id=data) as producer:
        producer.produce(data, [ProducerMessage(b"published", key=b"key", partition=0)])
        assert records.ls(data, detail=False) == []
    deadline = time.monotonic() + 10
    while not records.exists(f"{data}/key"):
        assert time.monotonic() < deadline
        time.sleep(0.05)
    assert records.cat_file(f"{data}/key") == b"published"
    producer = TransactionalProducer(config, transactional_id=data)
    try:
        producer.begin()
        producer.produce(data, [ProducerMessage(b"aborted", key=b"key", partition=0)])
        assert records.cat_file(f"{data}/key") == b"published"
        producer.abort()
        producer.begin()
        producer.produce(data, [ProducerMessage(b"updated", key=b"key", partition=0)])
        producer.commit()
        deadline = time.monotonic() + 10
        while records.cat_file(f"{data}/key") != b"updated":
            assert time.monotonic() < deadline
            time.sleep(0.05)
    finally:
        producer.close()


def test_failed_delivery_requires_abort_before_reuse(destination):
    config, fs, (data, _) = destination
    producer = TransactionalProducer(config, transactional_id=data)
    try:
        producer.begin()
        producer.produce(data, [ProducerMessage(b"pending", partition=0)])
        with pytest.raises(FileNotFoundError):
            producer.produce(f"missing-{uuid.uuid4().hex}", [ProducerMessage(b"missing")])
        assert producer.state == "abort_required"
        with pytest.raises(ValueError):
            producer.commit()
        producer.abort()
        assert values(fs, data) == []
        producer.begin()
        producer.produce(data, [ProducerMessage(None, key=b"deleted", partition=0, headers=(("null", None), ("empty", b"")))])
        producer.commit()
        assert_visible(fs, data, [None])
        rows = ipc.open_stream(fs.cat_file(f"{data}/0.arrow?start=0&limit=1000")).read_all().to_pylist()
        assert rows[0]["key"] == b"deleted"
        assert rows[0]["headers"] == [("null", None), ("empty", b"")]
    finally:
        producer.close()


def test_context_exit_after_explicit_publication_or_abort(destination):
    config, fs, (data, _) = destination
    with TransactionalProducer(config, transactional_id=data) as producer:
        producer.produce(data, [ProducerMessage(b"explicit", partition=0)])
        producer.commit()
    assert_visible(fs, data, [b"explicit"])
    with pytest.raises(RuntimeError), TransactionalProducer(config, transactional_id=data) as producer:
        producer.produce(data, [ProducerMessage(b"discarded", partition=0)])
        producer.abort()
        raise RuntimeError("after abort")
    assert values(fs, data) == [b"explicit"]
