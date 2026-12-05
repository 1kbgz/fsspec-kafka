"""Original-message watches using the shared fsspec-data contract."""

import threading
import time
from importlib import import_module

from pyarrow import ipc


def failure(kind, message):
    error = OSError(message)
    vars(error)["kind"] = kind
    vars(error)["retry_safe"] = False
    return error


class KafkaWatcher:
    def __init__(self, fs, path, request):
        self._api = import_module("fsspec_data.source_watch")
        self._position_type = self._api.SourcePosition
        self._fs = fs
        self._path = fs._strip_protocol(path).rstrip("/")
        self._source_id = fs._watch_source_id
        if not self._source_id:
            raise ValueError("watch requires source_id identifying the cluster/topic incarnation")
        info = fs.info(self._path)
        if fs._view != "offset" or info.get("kind") not in {"topic", "partition"} or fs._watch_value_format != "binary":
            raise NotImplementedError("watch supports original binary messages in offset-view topics and partitions")
        self._request = self._api.WatchRequest.from_json((request or self._api.WatchRequest()).to_json())
        for name in ("batch_size", "max_batch_bytes", "poll_interval_ms"):
            value = getattr(self._request, name)
            if type(value) is not int or value <= 0:
                raise ValueError(f"{name} must be a positive integer")
        timeout = self._request.idle_timeout_ms
        if timeout is not None and (type(timeout) is not int or timeout < 0):
            raise ValueError("idle_timeout_ms must be a nonnegative integer")
        self._marks = self._watermarks()
        offsets = {str(p): m["low"] for p, m in self._marks.items()}
        if self._request.start is not None:
            start = self._request.start
            if start.source != self._source_id or start.path != self._path or start.generation != self._source_id:
                raise failure("conflict", "watch position belongs to another source/path/incarnation")
            if not isinstance(start.cursor, dict) or set(start.cursor) != {"offsets"}:
                raise ValueError("invalid Kafka watch cursor")
            offsets = dict(start.cursor["offsets"])
            if set(offsets) != {str(p) for p in self._marks} or any(type(v) is not int or not 0 <= v < 2**63 for v in offsets.values()):
                raise ValueError("watch cursor must specify every watched partition")
        self._offsets = offsets
        self._check_range(self._marks)
        # A zero-row encoding returns the native schema without reading message data.
        schema_path = self._path if info["kind"] == "partition" else f"{self._path}/{min(self._marks)}"
        schema = ipc.open_stream(fs.cat_file(f"{schema_path}.arrow?limit=0")).schema
        self._columns = self._request.columns
        self.schema = schema
        if self._columns is not None:
            import pyarrow as pa

            self.schema = pa.schema([schema.field(name) for name in self._columns], metadata=schema.metadata)
        self._cancelled = threading.Event()
        self._lock = threading.Lock()
        self._pending = None
        self._idle_since = time.monotonic()
        self.end_reason = None
        self._stream = fs.stream(self._path, start={int(p): n for p, n in offsets.items()})

    def _watermarks(self):
        metadata = self._fs.metadata(self._path)
        partitions = metadata.get("partitions", [metadata])
        return {p["partition"]: p for p in partitions}

    @property
    def position(self):
        return self._position_type(self._source_id, self._path, self._source_id, {"offsets": dict(self._offsets)})

    def _check_range(self, marks):
        for partition, mark in marks.items():
            offset = self._offsets[str(partition)]
            if offset < mark["low"]:
                raise failure("gap", "Kafka retention passed the saved watch position")
            if offset > mark["high"]:
                raise failure("conflict", "Kafka high watermark regressed behind the saved position")

    def _stop(self, reason):
        self.end_reason = reason
        self._pending = None
        self._stream.close()

    def __iter__(self):
        return self

    def __next__(self):
        from fsspec_data import WatchEnd

        with self._lock:
            if self.end_reason is not None:
                raise StopIteration
            try:
                while True:
                    if self._cancelled.is_set():
                        self._stop(WatchEnd.CANCELLED)
                        raise StopIteration
                    try:
                        marks = self._watermarks()
                    except FileNotFoundError:
                        self._stop(WatchEnd.REPLACED)
                        raise StopIteration from None
                    if set(marks) != set(self._marks) or self._fs._watch_source_id != self._source_id:
                        self._stop(WatchEnd.REPLACED)
                        raise StopIteration
                    self._check_range(marks)
                    if self._pending is None:
                        timeout = self._request.poll_interval_ms / 1000
                        if self._request.idle_timeout_ms is not None:
                            remaining = self._request.idle_timeout_ms / 1000 - (time.monotonic() - self._idle_since)
                            timeout = max(0, min(timeout, remaining))
                        self._pending = self._stream.poll(timeout)
                    if self._cancelled.is_set():
                        continue
                    if self._pending is None:
                        if self._request.idle_timeout_ms is not None and time.monotonic() - self._idle_since >= self._request.idle_timeout_ms / 1000:
                            self._stop(WatchEnd.IDLE_TIMEOUT)
                            raise StopIteration
                        continue
                    marks = self._watermarks()
                    if set(marks) != set(self._marks):
                        self._stop(WatchEnd.REPLACED)
                        raise StopIteration
                    self._check_range(marks)
                    batch = self._pending.slice(0, self._request.batch_size)
                    result = batch if self._columns is None else batch.select(self._columns)
                    if result.get_total_buffer_size() > self._request.max_batch_bytes:
                        raise ValueError("watch batch exceeds max_batch_bytes")
                    offsets = dict(self._offsets)
                    for partition, offset in zip(batch.column("partition").to_pylist(), batch.column("offset").to_pylist(), strict=True):
                        if str(partition) not in offsets or offset < offsets[str(partition)]:
                            raise failure("conflict", "Kafka returned a different partition or regressed offset")
                        offsets[str(partition)] = offset + 1
                    self._pending = self._pending.slice(batch.num_rows) if batch.num_rows < self._pending.num_rows else None
                    self._offsets = offsets
                    self._idle_since = time.monotonic()
                    return self._api.SourceWatchBatch(result, self.position)
            except StopIteration:
                raise
            except BaseException:
                self._cancelled.set()
                self._pending = None
                self._stream.close()
                raise

    def cancel(self):
        self._cancelled.set()

    def close(self):
        from fsspec_data import WatchEnd

        self.cancel()
        with self._lock:
            if self.end_reason is None:
                self._stop(WatchEnd.CANCELLED)

    def __enter__(self):
        return self

    def __exit__(self, *args):
        self.close()
