import json
import os
import subprocess
import sys
import time
import uuid
from dataclasses import replace

import pyarrow as pa
import pytest
from fsspec_data.sink import DataSink, DataWriter

from fsspec_kafka import KafkaFileSystem, KafkaSinkOptions, KafkaTableSink

BOOTSTRAP = os.environ.get("KAFKA_TEST_BOOTSTRAP", "")
pytestmark = pytest.mark.skipif(not BOOTSTRAP, reason="KAFKA_TEST_BOOTSTRAP not set")
BATCH = pa.record_batch({"id": [1, 2], "name": ["one", None]})


@pytest.fixture
def destination():
    config = {"bootstrap.servers": BOOTSTRAP}
    data, metadata = [f"fsspec-kafka-sink-{uuid.uuid4().hex}" for _ in range(2)]
    for topic, policy in [(data, "delete"), (metadata, "compact")]:
        admin = KafkaFileSystem(
            **config,
            allow_admin=True,
            partitions=1,
            topic_config={"cleanup.policy": policy, "retention.ms": "-1", "retention.bytes": "-1"},
            skip_instance_cache=True,
        )
        admin.mkdir(topic)
    fs = KafkaFileSystem(**config, allow_admin=True, skip_instance_cache=True)
    deadline = time.monotonic() + 10
    for topic in [data, metadata]:
        while True:
            try:
                fs.info(f"{topic}/0")
                break
            except OSError:
                assert time.monotonic() < deadline
                time.sleep(0.05)
    yield KafkaTableSink(config, data, metadata), fs, data, metadata, config
    fs.rmdir(data)
    fs.rmdir(metadata)


def rows(fs, topic):
    result = pa.ipc.open_stream(fs.cat_file(f"{topic}/0.arrow?start=0&limit=100000")).read_all()
    return [json.loads(value) for value in result.column("value").to_pylist()]


def visible(fs, topic, count):
    deadline = time.monotonic() + 10
    while True:
        data = rows(fs, topic)
        if len(data) == count:
            return data
        assert time.monotonic() < deadline, data
        time.sleep(0.05)


def test_sink_publication_retry_reopen_and_completion(destination):
    sink, fs, topic, _, _ = destination
    assert isinstance(sink, DataSink)
    writer = sink.open_writer(BATCH.schema)
    assert isinstance(writer, DataWriter)
    assert writer.schema == BATCH.schema
    assert writer.progress_unit == "rows"
    token = writer.recovery_token
    first = writer.write_batch(BATCH, expected_position=0, key="batch-1")
    assert writer.write_batch(BATCH, expected_position=0, key="batch-1") == first
    assert writer.position == 2
    writer.flush()
    assert rows(fs, topic) == []
    receipt = writer.commit()
    assert receipt.recovery == token
    assert receipt.progress == 2 and not receipt.complete
    assert sink.resolve(token) == receipt
    assert visible(fs, topic, 2) == [{"id": 1, "name": "one"}, {"id": 2}]
    writer.close()
    with sink.open_writer(BATCH.schema, mode="append") as writer:
        assert writer.position == 2
        assert writer.write_batch(BATCH, expected_position=0, key="batch-1") == first
        writer.write_batch(BATCH, expected_position=2, key="batch-2")
        completed = writer.finish()
        assert completed.progress == 4 and completed.complete
    visible(fs, topic, 4)
    assert sink.resolve(token) == receipt
    with pytest.raises(OSError) as error:
        sink.open_writer(BATCH.schema, mode="append")
    assert vars(error.value)["kind"] == "conflict"
    with pytest.raises(FileExistsError):
        sink.open_writer(BATCH.schema)


def test_positions_conflicting_retries_and_validation_leave_writer_usable(destination):
    sink, fs, topic, _, _ = destination
    with sink.open_writer(BATCH.schema) as writer:
        for position, kind in [(1, "gap")]:
            with pytest.raises(OSError) as error:
                writer.write_batch(BATCH, expected_position=position, key="gap")
            assert vars(error.value)["kind"] == kind
        writer.write_batch(BATCH, expected_position=0, key="batch")
        for batch, position, key in [(BATCH, 0, "different"), (BATCH, 1, "batch"), (BATCH.slice(0, 1), 0, "batch")]:
            with pytest.raises(OSError) as error:
                writer.write_batch(batch, expected_position=position, key=key)
            assert vars(error.value)["kind"] == "conflict"
        with pytest.raises(ValueError):
            writer.write_batch(BATCH, expected_position=2, key="")
        with pytest.raises(ValueError):
            writer.write_batch(pa.record_batch({"other": [1]}), expected_position=2, key="schema")
        with pytest.raises(ValueError):
            writer.resolve()
    visible(fs, topic, 2)


def test_abort_drop_and_context_exit_never_complete(destination):
    sink, fs, topic, _, _ = destination
    with pytest.raises(RuntimeError), sink.open_writer(BATCH.schema) as writer:
        writer.write_batch(BATCH, expected_position=0, key="aborted")
        raise RuntimeError("stop")
    assert rows(fs, topic) == []
    writer = sink.open_writer(BATCH.schema)
    writer.write_batch(BATCH, expected_position=0, key="dropped")
    del writer
    with sink.open_writer(BATCH.schema) as writer:
        writer.write_batch(BATCH, expected_position=0, key="published")
    with sink.open_writer(BATCH.schema, mode="append") as writer:
        writer.write_batch(BATCH, expected_position=2, key="discarded")
        writer.close()
    visible(fs, topic, 2)


def test_replacement_fences_previous_writer(destination):
    sink, fs, topic, _, _ = destination
    first = sink.open_writer(BATCH.schema)
    first.commit()
    first.write_batch(BATCH, expected_position=0, key="old")
    second = sink.open_writer(BATCH.schema, mode="append")
    assert second.position == 0
    with pytest.raises(OSError):
        first.commit()
    with second:
        second.write_batch(BATCH, expected_position=0, key="new")
    visible(fs, topic, 2)


@pytest.mark.parametrize("publish", [False, True])
def test_process_exit_and_durable_retry(destination, publish):
    sink, fs, topic, metadata, _ = destination
    with sink.open_writer(BATCH.schema):
        pass
    code = """
import json, os, sys
import pyarrow as pa
from dataclasses import asdict
from fsspec_kafka import KafkaTableSink
sink = KafkaTableSink({'bootstrap.servers': sys.argv[1]}, sys.argv[2], sys.argv[3])
batch = pa.record_batch({'id': [1, 2], 'name': ['one', None]})
writer = sink.open_writer(batch.schema, mode='append')
writer.write_batch(batch, expected_position=0, key='request')
print(json.dumps(asdict(writer.recovery_token)), flush=True)
if sys.argv[4] == 'True':
    writer.commit()
os._exit(0)
"""
    result = subprocess.run(
        [sys.executable, "-c", code, BOOTSTRAP, topic, metadata, str(publish)], check=True, timeout=30, capture_output=True, text=True
    )
    from fsspec_kafka import KafkaRecoveryToken

    token = KafkaRecoveryToken(**json.loads(result.stdout))
    with sink.open_writer(BATCH.schema, mode="append") as writer:
        assert writer.position == (2 if publish else 0)
        writer.write_batch(BATCH, expected_position=0, key="request")
    visible(fs, topic, 2)
    if publish:
        assert sink.resolve(token).progress == 2
    else:
        with pytest.raises(OSError) as error:
            sink.resolve(token)
        assert vars(error.value)["kind"] == "unknown_outcome"


def test_limits_schema_modes_and_recovery_identity(destination):
    sink, fs, topic, _, _ = destination
    with pytest.raises(FileNotFoundError):
        sink.open_writer(BATCH.schema, mode="append")
    with pytest.raises(NotImplementedError):
        sink.open_writer(BATCH.schema, mode="replace")
    with pytest.raises(ValueError):
        sink.open_writer(BATCH.schema, options=KafkaSinkOptions(max_metadata_bytes=0))
    with pytest.raises(ValueError):
        sink.open_writer(BATCH.schema, options=KafkaSinkOptions(max_metadata_bytes=1))
    with pytest.raises(NotImplementedError):
        sink.open_writer(pa.schema([("nested", pa.list_(pa.int64()))]))
    with sink.open_writer(BATCH.schema, options=KafkaSinkOptions(max_batch_bytes=4096, max_batch_messages=2)) as writer:
        with pytest.raises(ValueError):
            writer.write_batch(pa.record_batch({"id": [1], "name": ["x" * 4096]}), expected_position=0, key="large")
        with pytest.raises(ValueError):
            writer.write_batch(pa.record_batch({"id": [1, 2, 3], "name": [None, None, None]}, schema=BATCH.schema), expected_position=0, key="count")
        with pytest.raises(ValueError):
            sink.resolve(replace(writer.recovery_token, topic="other"))
        writer.write_batch(BATCH, expected_position=0, key="small")
    visible(fs, topic, 2)
    with pytest.raises(OSError):
        sink.open_writer(pa.schema([("id", pa.string())]), mode="append")


def test_requires_dedicated_topics_without_expiration(destination):
    _, fs, data, _, config = destination
    unmanaged = f"fsspec-kafka-unmanaged-{uuid.uuid4().hex}"
    try:
        fs.mkdir(unmanaged)
        sink = KafkaTableSink(config, data, unmanaged)
        with pytest.raises(ValueError, match="disable time/size deletion"):
            sink.open_writer(BATCH.schema)
    finally:
        fs.rmdir(unmanaged)


def test_scalar_values_reject_nonfinite_floats_and_preserve_nulls(destination):
    sink, fs, topic, _, _ = destination
    batch = pa.record_batch({"flag": [True, None], "u64": pa.array([2**64 - 1, 0], type=pa.uint64()), "float": [1.5, None]})
    with sink.open_writer(batch.schema) as writer:
        bad = pa.record_batch({"flag": [True], "u64": pa.array([0], type=pa.uint64()), "float": [float("nan")]})
        with pytest.raises(ValueError, match="finite"):
            writer.write_batch(bad, expected_position=0, key="bad")
        writer.write_batch(batch, expected_position=0, key="scalars")
    assert visible(fs, topic, 2) == [{"flag": True, "u64": 2**64 - 1, "float": 1.5}, {"u64": 0}]


def test_unmanaged_messages_and_metadata_corruption_are_rejected(destination):
    sink, fs, topic, metadata, _ = destination
    with fs.open(f"{topic}/0.jsonl", "ab") as file:
        file.write(b'{"value":"unmanaged"}\n')
    with pytest.raises(OSError) as error:
        sink.open_writer(BATCH.schema)
    assert vars(error.value)["kind"] == "conflict"
    from fsspec_kafka import ProducerMessage, TransactionalProducer

    with TransactionalProducer({"bootstrap.servers": BOOTSTRAP}, transactional_id=metadata) as producer:
        producer.produce(metadata, [ProducerMessage(b"invalid-json", key=b"state", partition=0)])
    with pytest.raises(OSError) as error:
        sink.open_writer(BATCH.schema, mode="append")
    assert vars(error.value)["kind"] == "corrupt"
