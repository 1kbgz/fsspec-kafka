"""Factories for Kafka message values, separate from rendered file codecs."""

import importlib.metadata
import json
import re
import threading

from .fsspec_kafka import NativeValueFormatRegistry

VALUE_FORMAT_ENTRY_POINT_GROUP = "fsspec_kafka.value_formats"


def _name(value):
    if not isinstance(value, str) or not re.fullmatch(r"[a-z0-9_-]+", value.strip().lower()):
        raise ValueError("invalid value format name")
    return value.strip().lower()


class ValueFormatRegistry:
    """Factories configure codecs once; existing filesystems retain selected codecs."""

    def __init__(self, *, discover_entry_points=True, _shared=False):
        self._native = NativeValueFormatRegistry(_shared)
        self._discover_entry_points = discover_entry_points
        self._entries = None
        self._lock = threading.RLock()
        self._loading = threading.local()

    def register(self, name, factory, *, replace=False):
        if not callable(factory):
            raise TypeError("value format factory must be callable")
        self._native.register(_name(name), factory, replace)

    def _discover(self, name):
        if not self._discover_entry_points or self._native.registered(name):
            return
        with self._lock:
            if self._entries is None:
                entries = {}
                for entry in importlib.metadata.entry_points(group=VALUE_FORMAT_ENTRY_POINT_GROUP):
                    try:
                        name_key = _name(entry.name)
                    except ValueError:
                        continue
                    entries.setdefault(name_key, []).append(entry)
                self._entries = entries
            entries = self._entries.get(name, [])
            if len(entries) > 1:
                raise ValueError(f"duplicate value format entry points for {name}")
            if not entries:
                return
        loading = getattr(self._loading, "names", set())
        if name in loading:
            raise RuntimeError(f"recursive value format lookup for {name}")
        self._loading.names = loading | {name}
        try:
            factory = entries[0].load()
        finally:
            self._loading.names = loading
        with self._lock:
            if not self._native.registered(name):
                try:
                    self.register(name, factory)
                except ValueError:
                    if not self._native.registered(name):
                        raise

    def get(self, name, *, schema=None, avro_schema=None, avro_writers=(), schema_id=None, options=None):
        """Configure a retained codec. encode returns (row count, value) pairs;
        decode returns a StructArray and row counts for the input messages."""
        name = _name(name)
        self._discover(name)
        return self._native.get(
            name,
            json.dumps({"avro_schema": avro_schema, "avro_writers": avro_writers, "schema_id": schema_id, "options": options or {}}),
            schema,
        )

    def names(self):
        """Installed format names, without loading entry points."""
        return tuple(self._native.names())


DEFAULT_VALUE_FORMATS = ValueFormatRegistry(_shared=True)


def register_value_format(name, factory, *, replace=False):
    DEFAULT_VALUE_FORMATS.register(name, factory, replace=replace)
