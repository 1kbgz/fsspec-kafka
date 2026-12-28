"""Kafka filesystem and sink settings owned by this provider."""

from collections.abc import Mapping
from dataclasses import dataclass, field
from operator import index
from typing import TYPE_CHECKING, Annotated, Any, SupportsFloat, SupportsIndex, dataclass_transform

try:
    import pydantic
except ModuleNotFoundError as exc:
    if exc.name != "pydantic":
        raise
    pydantic = None

_PYDANTIC_V2 = pydantic is not None and pydantic.VERSION.startswith("2.")


@dataclass_transform(frozen_default=True, kw_only_default=True, field_specifiers=(field,))
def _options(cls):
    if _PYDANTIC_V2:
        from pydantic import ConfigDict, ValidationError, model_validator
        from pydantic.dataclasses import dataclass as validated
        from pydantic_core import InitErrorDetails

        @model_validator(mode="wrap")
        @classmethod
        def redact_errors(cls, data, handler):
            try:
                return handler(data)
            except ValidationError as exc:
                # Pydantic's hide_input_in_errors only applies to str(exc).
                errors = [
                    InitErrorDetails(
                        type=error["type"],
                        loc=error["loc"][:1] + ("[key]",) if error["loc"][-1:] == ("[key]",) else error["loc"],
                        ctx=error.get("ctx", {}),
                        input="<redacted>",
                    )
                    for error in exc.errors(include_input=False)
                ]
                raise ValidationError.from_exception_data(exc.title, errors, hide_input=True) from None

        cls._redact_errors = redact_errors
        config = ConfigDict(strict=True, extra="forbid", hide_input_in_errors=True)
        return validated(cls, config=config, frozen=True, kw_only=True)
    return dataclass(cls, frozen=True, kw_only=True)


def _normalize_index(value):
    if isinstance(value, SupportsIndex) and not isinstance(value, bool):
        return index(value)
    return value


if _PYDANTIC_V2 and not TYPE_CHECKING:
    from pydantic import BeforeValidator

    _NativeInt = Annotated[int, BeforeValidator(_normalize_index)]
else:
    _NativeInt = int


@_options
class KafkaFileSystemOptions:
    """Kafka view and codec settings. Dotted properties go to librdkafka."""

    timeout: float = 10.0
    window_size: _NativeInt = 10_000
    list_format: str = "arrow"
    batch_size: _NativeInt = 1024
    allow_admin: bool = False
    partitions: _NativeInt = -1
    replication: _NativeInt = -1
    topic_config: Mapping[str, Any] | None = field(default=None, repr=False)
    source_id: str | None = None
    value_format: str = "binary"
    value_options: dict[str, Any] | None = field(default=None, repr=False)
    value_schema: Any = field(default=None, repr=False)
    flatten_value: bool = False
    key_column: str | None = None
    partition_column: str | None = None
    timestamp_column: str | None = None
    headers_column: str | None = None
    time_bucket: str = "millisecond"

    def __post_init__(self):
        if isinstance(self.timeout, bool) or not isinstance(self.timeout, (SupportsFloat, SupportsIndex)):
            raise TypeError("timeout must be numeric")
        if not 0 <= float(self.timeout) < float(2**64):
            raise ValueError("timeout must be finite, nonnegative and in range")
        for name in ("window_size", "batch_size", "partitions", "replication"):
            value = _normalize_index(getattr(self, name))
            if type(value) is not int:
                raise TypeError(f"{name} must be an integer")
            object.__setattr__(self, name, value)
        if self.window_size <= 0 or self.batch_size <= 0:
            raise ValueError("window_size and batch_size must be positive")
        for name in ("allow_admin", "flatten_value"):
            if not isinstance(getattr(self, name), bool):
                raise TypeError(f"{name} must be a bool")
        for name in ("list_format", "value_format", "time_bucket"):
            if not isinstance(getattr(self, name), str):
                raise TypeError(f"{name} must be a string")
        for name in ("source_id", "key_column", "partition_column", "timestamp_column", "headers_column"):
            value = getattr(self, name)
            if value is not None and not isinstance(value, str):
                raise TypeError(f"{name} must be a string")
        if self.source_id == "":
            raise ValueError("source_id must be a nonempty string")
        for name, expected in (("topic_config", Mapping), ("value_options", dict)):
            value = getattr(self, name)
            if value is not None and (not isinstance(value, expected) or not all(isinstance(key, str) for key in value)):
                raise TypeError(f"{name} must be a mapping with string keys")


@_options
class KafkaSinkStorageOptions:
    """The positioned sink needs one metadata topic and librdkafka properties."""

    metadata_topic: str

    def __post_init__(self):
        if not isinstance(self.metadata_topic, str) or not self.metadata_topic:
            raise ValueError("Kafka sinks require an explicit metadata_topic option")
