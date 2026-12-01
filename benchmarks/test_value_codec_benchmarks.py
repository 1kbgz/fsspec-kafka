"""Run with pytest-benchmark; output can be uploaded to benched."""

import pyarrow as pa
import pytest

from fsspec_kafka import DEFAULT_VALUE_FORMATS


@pytest.fixture(params=["json", "arrow"])
def values(request):
    batch = pa.record_batch({f"column_{index}": list(range(1024)) for index in range(16)})
    return DEFAULT_VALUE_FORMATS.get(request.param, schema=batch.schema), batch


def test_encode_values(benchmark, values):
    codec, batch = values
    encoded = benchmark(codec.encode, batch, 1_000_000)
    assert sum(rows for rows, _ in encoded) == batch.num_rows
    benchmark.extra_info["messages"] = len(encoded)
    benchmark.extra_info["bytes"] = sum(len(value) for _, value in encoded)


def test_decode_values(benchmark, values):
    codec, batch = values
    encoded = [value for _, value in codec.encode(batch, 1_000_000)]
    decoded, counts = benchmark(codec.decode, encoded)
    assert len(decoded) == sum(counts) == batch.num_rows
