import os
import threading
import uuid
from dataclasses import replace

import fsspec_data as data
import pytest

from fsspec_kafka import KafkaFileSystem, ProducerMessage, TransactionalProducer

BOOTSTRAP = os.environ.get("KAFKA_TEST_BOOTSTRAP", "")
pytestmark = pytest.mark.skipif(not BOOTSTRAP or not hasattr(data, "WatchRequest"), reason="broker and shared watch API required")


def test_watch_resume_slices_messages_and_keeps_partition_offsets(monkeypatch):
    watch_request = getattr(data, "WatchRequest", None)
    position_type = getattr(data, "SourcePosition", None)
    assert watch_request is not None and position_type is not None
    config = {"bootstrap.servers": BOOTSTRAP}
    topic = f"fsspec-watch-{uuid.uuid4().hex}"
    fs = KafkaFileSystem(**config, source_id=topic, allow_admin=True, partitions=2, skip_instance_cache=True)
    fs.mkdir(topic)
    try:
        with TransactionalProducer(config, transactional_id=topic) as producer:
            producer.produce(topic, [ProducerMessage(b"a", partition=0), ProducerMessage(b"b", partition=0), ProducerMessage(None, partition=1)])
        assert fs.describe(topic).has("watch")
        with fs.watch(topic, request=watch_request(batch_size=1, idle_timeout_ms=200)) as watcher:
            first = next(watcher)
            saved = position_type.from_json(first.position.to_json())
            # A caller modifying a returned cursor cannot change the live reader's position.
            first.position.cursor["offsets"]["0"] = 999
            assert watcher.position == saved
        resumed = KafkaFileSystem(**config, source_id=topic, skip_instance_cache=True)
        with resumed.watch(topic, request=watch_request(start=saved, batch_size=1, idle_timeout_ms=200, columns=["value"])) as watcher:
            rest = [item.batch.column(0).to_pylist()[0] for item in watcher]
            assert len(rest) == 2
            assert watcher.end_reason == data.WatchEnd.IDLE_TIMEOUT
        for invalid in [replace(saved, source="other"), replace(saved, generation="other"), replace(saved, cursor={"offsets": {"0": 0}})]:
            with pytest.raises((OSError, ValueError)):
                fs.watch(topic, request=watch_request(start=invalid))
        original_metadata = resumed.metadata

        def retained(path):
            metadata = original_metadata(path)
            for partition in metadata["partitions"]:
                partition["low"] = partition["high"] + 10
            return metadata

        with monkeypatch.context() as patch:
            patch.setattr(resumed, "metadata", retained)
            with pytest.raises(OSError) as caught:
                resumed.watch(topic, request=watch_request(start=saved))
            assert vars(caught.value)["kind"] == "gap"
        watcher = resumed.watch(topic, request=watch_request(start=watcher.position))
        thread = threading.Thread(target=lambda: list(watcher))
        thread.start()
        watcher.cancel()
        thread.join(5)
        assert not thread.is_alive() and watcher.end_reason == data.WatchEnd.CANCELLED
        watcher.close()
    finally:
        fs.rmdir(topic)


def test_watch_requires_identity_and_original_message_format():
    fs = KafkaFileSystem(**{"bootstrap.servers": BOOTSTRAP}, skip_instance_cache=True)
    with pytest.raises(ValueError, match="source_id"):
        fs.watch("unused")
