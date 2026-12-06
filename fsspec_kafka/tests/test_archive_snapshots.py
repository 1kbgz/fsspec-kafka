from dataclasses import asdict

import pyarrow as pa
import pytest
from fsspec_data import ManifestTable, SinkOptions

from fsspec_kafka import archive_snapshots


def publish(root, *, number=0, archive_id="orders-archive", complete=True):
    path = root if number == 0 else root / "segments" / f"{number:020d}"
    values = {
        "fsspec_kafka_ingestion": {"version": 1, "source_id": "cluster", "topic": "orders", "partition": 0, "start_offset": 0},
        "fsspec_kafka_segment": {"archive_id": archive_id, "number": number, "start_offset": number, "batches": 1},
    }
    batch = pa.record_batch({"offset": [number]})
    with ManifestTable(path).open_writer(batch.schema, options=SinkOptions(partition_values=values)) as writer:
        if number == 0:
            writer.commit()
        writer.write_batch(batch, expected_position=0, key=str(number))
        receipt = writer.finish() if complete else writer.commit()
    return {"segment": number, "publication": asdict(receipt), "next_offset": number + 1}


def test_sealed_archive_is_readable_before_successor_exists(tmp_path):
    first = publish(tmp_path)
    assert [s.progress for s in archive_snapshots(tmp_path)] == [1]
    assert [s.progress for s in archive_snapshots(tmp_path, through=first)] == [1]
    with pytest.raises(FileNotFoundError):
        list(archive_snapshots(tmp_path, through={**first, "segment": 1}))
    publish(tmp_path, number=1, archive_id="different-archive")
    reader = archive_snapshots(tmp_path)
    assert next(reader).progress == 1
    with pytest.raises(ValueError, match="identity changed"):
        next(reader)
    assert len(list(archive_snapshots(tmp_path, through=first))) == 1


def test_reader_rejects_successor_of_open_segment(tmp_path):
    publish(tmp_path, complete=False)
    later = publish(tmp_path, number=1)
    assert len(list(archive_snapshots(tmp_path))) == 1
    with pytest.raises(ValueError, match="beyond the end"):
        next(archive_snapshots(tmp_path, through=later))


def test_reader_rejects_missing_or_unrelated_table(tmp_path):
    with pytest.raises(FileNotFoundError):
        next(archive_snapshots(tmp_path))
    with pytest.raises(ValueError, match="invalid archive segment"):
        next(archive_snapshots(tmp_path, through={"segment": -1}))
    with ManifestTable(tmp_path).open_writer(pa.schema([("offset", pa.int64())])):
        pass
    with pytest.raises(ValueError, match="not a Kafka archive"):
        next(archive_snapshots(tmp_path))
