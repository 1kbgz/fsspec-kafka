import os
import time
import uuid

import fsspec
import pytest

BOOTSTRAP = os.environ.get("KAFKA_TEST_BOOTSTRAP", "")

if not BOOTSTRAP:
    pytest.skip("KAFKA_TEST_BOOTSTRAP not set", allow_module_level=True)

from fsspec_rs.testing.records import *


@pytest.fixture
def records_storage_options():
    return {"bootstrap.servers": BOOTSTRAP}


@pytest.fixture
def records_url(records_storage_options):
    topic = f"fsspec-kafka-records-{uuid.uuid4().hex}"
    fs = fsspec.filesystem("kafka+records", **records_storage_options, allow_admin=True, partitions=3, skip_instance_cache=True)
    fs.mkdir(topic)
    # Wait until partition leaders serve reads before the conformance tests start.
    deadline = time.monotonic() + 10
    while True:
        try:
            fs.ls(topic)
            break
        except OSError as error:
            if "NotLeaderForPartition" not in str(error) or time.monotonic() >= deadline:
                raise
            time.sleep(0.05)
    yield f"kafka+records://{topic}"
    fs.rmdir(topic)
