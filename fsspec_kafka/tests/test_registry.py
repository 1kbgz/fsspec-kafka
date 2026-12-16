"""The kafka protocol is registered in libfsspec, so any consumer of the shared library can open it."""

from ctypes import CDLL, POINTER, Structure, byref, c_char_p, c_size_t, c_void_p, string_at
from importlib import import_module
from pathlib import Path
from sys import platform

import fsspec_rs
import pytest
from fsspec_rs.fsspec_rs import protocols

import fsspec_kafka


class String(Structure):
    _fields_ = [("data", c_void_p), ("len", c_size_t)]


@pytest.fixture(scope="module")
def lib():
    if not fsspec_kafka.linked_to_libfsspec():  # pragma: no cover
        pytest.skip("this build keeps its own registry")
    name = {"win32": "fsspec.dll", "darwin": "libfsspec.dylib"}.get(platform, "libfsspec.so")
    lib = CDLL(str(Path(fsspec_rs.get_library_dirs()[0]) / name))
    lib.fsspec_last_error_message.restype = c_char_p
    lib.fsspec_options_new.restype = c_void_p
    lib.fsspec_options_set.argtypes = [c_void_p, c_char_p, c_size_t, c_char_p, c_size_t]
    lib.fsspec_options_free.argtypes = [c_void_p]
    lib.fsspec_url_to_fs.argtypes = [c_char_p, c_size_t, c_void_p, POINTER(c_void_p), POINTER(String)]
    lib.fsspec_fs_release.argtypes = [c_void_p]
    lib.fsspec_string_free.argtypes = [String]
    return lib


def test_kafka_is_registered_in_the_shared_registry():
    assert fsspec_kafka.linked_to_libfsspec() == fsspec_rs.fsspec_rs.linked_to_libfsspec()
    assert {"kafka", "kafka+offset", "kafka+time", "kafka+records", "kafka+history"} <= set(protocols())


def test_libfsspec_opens_kafka_urls(lib):
    # Building the filesystem does not connect to the cluster, so a dead address is fine.
    options = lib.fsspec_options_new()
    assert lib.fsspec_options_set(options, b"bootstrap.servers", 17, b"localhost:1", 11) == 0
    fs = c_void_p()
    path = String()
    url = b"kafka://topic"
    assert lib.fsspec_url_to_fs(url, len(url), options, byref(fs), byref(path)) == 0, lib.fsspec_last_error_message()
    lib.fsspec_options_free(options)
    assert string_at(path.data, path.len) == b"topic"
    lib.fsspec_string_free(path)
    lib.fsspec_fs_release(fs)


def test_shared_filesystem_factory_uses_python_value_registry(lib):
    import pyarrow as pa

    calls = []

    class Codec:
        schema = pa.schema([("id", pa.int64())])
        batched = False
        max_message_bytes = None

    def factory(**kwargs):
        calls.append(kwargs)
        return Codec()

    fsspec_kafka.register_value_format("test-shared-value", factory)
    options = lib.fsspec_options_new()
    fs = c_void_p()
    path = String()
    try:
        for key, value in [(b"bootstrap.servers", b"localhost:1"), (b"value_format", b"test-shared-value"), (b"value_options", b'{"setting":7}')]:
            assert lib.fsspec_options_set(options, key, len(key), value, len(value)) == 0
        url = b"kafka://topic"
        assert lib.fsspec_url_to_fs(url, len(url), options, byref(fs), byref(path)) == 0, lib.fsspec_last_error_message()
        assert len(calls) == 1
        assert calls[0]["options"] == {"setting": 7}
    finally:
        lib.fsspec_options_free(options)
        if fs:
            lib.fsspec_fs_release(fs)
            lib.fsspec_string_free(path)


@pytest.mark.skipif(platform == "win32", reason="Windows does not resolve imports through a DLL handle")
def test_extension_links_the_shared_data_registry():
    from fsspec_kafka import fsspec_kafka as native

    if not native.linked_to_libfsspec():
        pytest.skip("direct build")

    def registry(module):
        get_registry = CDLL(module.__file__).fsspec_data_registry_v1
        get_registry.restype = c_void_p
        return get_registry()

    handle = registry(import_module("fsspec_data.fsspec_data"))
    assert handle
    assert registry(native) == handle
