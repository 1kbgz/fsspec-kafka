import pyarrow as pa
import pytest

from fsspec_kafka import KafkaSinkOptions, KafkaTableSink


@pytest.mark.parametrize("data,metadata", [("", "meta"), ("data", ""), ("same", "same"), ("nul\0", "meta")])
def test_invalid_sink_topics_fail_without_connecting(data, metadata):
    with pytest.raises(ValueError):
        KafkaTableSink({}, data, metadata)


def test_sink_rejects_custom_transactional_identity():
    with pytest.raises(ValueError):
        KafkaTableSink({"transactional.id": "other"}, "data", "meta")


@pytest.mark.parametrize("options", [KafkaSinkOptions(timeout=float("nan")), KafkaSinkOptions(timeout=0), KafkaSinkOptions(max_batch_bytes=0)])
def test_invalid_sink_limits_fail_without_connecting(options):
    with pytest.raises(ValueError):
        KafkaTableSink({}, "data", "meta").open_writer(pa.schema([("id", pa.int64())]), options=options)


def test_context_preserves_unknown_commit_for_explicit_recovery():
    import json

    from fsspec_kafka import KafkaTableWriter

    receipt = {
        "recovery": {"topic": "data", "metadata_topic": "meta", "table_id": "table", "publication_id": "publication"},
        "revision": 0,
        "progress": 2,
        "complete": True,
    }

    class LostAcknowledgement:
        closed = False
        retried = False

        def commit(self):
            raise OSError("commit acknowledgement lost")

        abort = staticmethod(pytest.fail)

        def resolve(self, retry):
            self.retried = retry
            self.closed = True
            return json.dumps(receipt)

    native = LostAcknowledgement()
    writer = KafkaTableWriter(native, pa.schema([("id", pa.int64())]), KafkaSinkOptions())
    with pytest.raises(OSError, match="acknowledgement"), writer:
        pass
    resolved = writer.resolve(retry=True)
    assert native.retried
    assert resolved.complete and resolved.progress == 2
    with writer:
        pass  # A recovered, closed writer must not submit another commit.
