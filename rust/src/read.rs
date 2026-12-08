use std::cmp::min;
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::sync::{Arc, Mutex};

use arrow::array::{
    Array, ArrayRef, AsArray, BinaryArray, BinaryBuilder, Int32Builder, Int64Builder, MapBuilder,
    RecordBatch, StringBuilder, StructArray, TimestampMillisecondBuilder, UInt64Builder,
};
use arrow::compute::{concat_batches, interleave};
use arrow::datatypes::{DataType, Field, Fields, Schema, SchemaRef, TimeUnit};
use fsspec_data::{
    avro_arrow_schema, AvroFraming, AvroValueDecoder, CodecWriter, DataFormat, DEFAULT_REGISTRY,
};
use fsspec_rs::{FileInfo, FsError, FsFile, FsResult};

use crate::backend::{Message, MessageStream};

/// How message values become columns.
#[derive(Clone, Debug, Default, PartialEq)]
pub enum ValueFormat {
    /// A retained implementation selected from a value-format registry.
    Registered(crate::RegisteredValue),
    /// `value: binary`.
    #[default]
    Binary,
    /// JSON objects decoded with `schema`, nested in a `value` struct column or, with
    /// `flatten`, placed beside the envelope columns. Decoded fields are nullable because
    /// tombstones have no value.
    Json { schema: SchemaRef, flatten: bool },
    /// JSON objects in Confluent wire format, where a zero magic byte and a big-endian
    /// schema ID precede each value. Reads accept any schema ID. Appends write `schema_id`,
    /// so appending needs one.
    ConfluentJson {
        schema: SchemaRef,
        flatten: bool,
        schema_id: Option<u32>,
    },
    /// Avro records read with the reader schema `avro_schema` (Avro JSON), whose Arrow form
    /// is `schema`. With Confluent framing, older writer schemas resolve to the reader
    /// schema. Appends write bare datums, or the Confluent wire format with `schema_id`.
    /// Build with [`ValueFormat::avro`].
    Avro {
        schema: SchemaRef,
        avro_schema: String,
        framing: AvroFraming,
        schema_id: Option<u32>,
        flatten: bool,
    },
}

impl ValueFormat {
    pub fn from_name(
        name: &str,
        options: &crate::ValueCodecOptions,
        flatten: bool,
    ) -> FsResult<Self> {
        Self::registered(crate::DEFAULT_VALUE_FORMATS.get(name, options)?, flatten)
    }
    pub fn registered(codec: Arc<dyn crate::ValueCodec>, flatten: bool) -> FsResult<Self> {
        if flatten && codec.schema().is_none() {
            return Err(crate::value::invalid(
                "flatten_value does not apply to binary values",
            ));
        }
        if codec.batched() && codec.schema().is_none() {
            return Err(crate::value::invalid("batched codecs require a schema"));
        }
        if codec.max_message_bytes() == Some(0) {
            return Err(crate::value::invalid("max_message_bytes must be positive"));
        }
        Ok(Self::Registered(crate::RegisteredValue { codec, flatten }))
    }
    pub(crate) fn codec(&self) -> Arc<dyn crate::ValueCodec> {
        match self {
            Self::Registered(v) => v.codec.clone(),
            _ => Arc::new(crate::value::BuiltinCodec(self.clone())),
        }
    }
    pub(crate) fn batched(&self) -> bool {
        matches!(self, Self::Registered(v) if v.codec.batched())
    }

    /// Avro values with the reader schema `avro_schema` (Avro JSON).
    pub fn avro(
        avro_schema: String,
        framing: AvroFraming,
        schema_id: Option<u32>,
        flatten: bool,
    ) -> FsResult<Self> {
        let schema = avro_arrow_schema(&avro_schema)
            .map_err(|error| FsError::InvalidArgument(format!("invalid Avro schema: {error}")))?;
        Ok(Self::Avro {
            schema,
            avro_schema,
            framing,
            schema_id,
            flatten,
        })
    }

    /// The schema and `flatten` setting of decoded values, or `None` for binary values.
    pub(crate) fn decoded(&self) -> Option<(&SchemaRef, bool)> {
        match self {
            Self::Registered(v) => v.codec.schema().map(|s| (s, v.flatten)),
            Self::Binary => None,
            Self::Json { schema, flatten }
            | Self::ConfluentJson {
                schema, flatten, ..
            }
            | Self::Avro {
                schema, flatten, ..
            } => Some((schema, *flatten)),
        }
    }
}

/// Arrow schema of message files. CSV cannot encode maps, so CSV files leave out `headers`.
pub fn message_schema(format: DataFormat, value: &ValueFormat) -> SchemaRef {
    let mut fields = vec![
        Field::new("topic", DataType::Utf8, false),
        Field::new("partition", DataType::Int32, false),
        Field::new("offset", DataType::Int64, false),
        Field::new(
            "timestamp",
            DataType::Timestamp(
                TimeUnit::Millisecond,
                Some(
                    if format == DataFormat::Csv {
                        "+00:00"
                    } else {
                        "UTC"
                    }
                    .into(),
                ),
            ),
            true,
        ),
        Field::new("key", DataType::Binary, true),
    ];
    if format != DataFormat::Csv {
        fields.push(Field::new(
            "headers",
            headers_builder().finish().data_type().clone(),
            false,
        ));
    }
    if value.batched() {
        fields.push(Field::new("value_row", DataType::UInt64, true));
    }
    match value.decoded() {
        None => fields.push(Field::new("value", DataType::Binary, true)),
        Some((schema, false)) => fields.push(Field::new(
            "value",
            DataType::Struct(nullable_fields(schema)),
            true,
        )),
        Some((schema, true)) => {
            fields.extend(nullable_fields(schema).iter().map(|f| f.as_ref().clone()))
        }
    }
    Arc::new(Schema::new(fields))
}

pub(crate) fn nullable_fields(schema: &Schema) -> Fields {
    schema
        .fields()
        .iter()
        .map(|field| field.as_ref().clone().with_nullable(true))
        .collect()
}

fn headers_builder() -> MapBuilder<StringBuilder, BinaryBuilder> {
    MapBuilder::new(None, StringBuilder::new(), BinaryBuilder::new())
}

/// Groups messages into record batches of at most `batch_size` rows.
pub struct MessageBatches {
    topic: String,
    messages: MessageStream,
    value: ValueFormat,
    schema: SchemaRef,
    batch_size: usize,
}

impl MessageBatches {
    pub fn new(
        topic: &str,
        messages: MessageStream,
        format: DataFormat,
        value: ValueFormat,
        batch_size: usize,
    ) -> Self {
        Self {
            topic: topic.to_string(),
            messages,
            schema: message_schema(format, &value),
            value,
            batch_size,
        }
    }

    pub fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }

    fn batch(&self, messages: &[Message]) -> FsResult<RecordBatch> {
        message_batch(&self.topic, &self.schema, &self.value, messages)
    }
}

/// `messages` as one record batch with `schema`, the `message_schema` for `value`.
pub(crate) fn message_batch(
    topic_name: &str,
    schema: &SchemaRef,
    value: &ValueFormat,
    messages: &[Message],
) -> FsResult<RecordBatch> {
    message_batch_bounded(topic_name, schema, value, messages, None)
}

pub(crate) fn message_batch_bounded(
    topic_name: &str,
    schema: &SchemaRef,
    value: &ValueFormat,
    messages: &[Message],
    memory_limit: Option<usize>,
) -> FsResult<RecordBatch> {
    let inputs = messages
        .iter()
        .map(|m| m.value.as_deref())
        .collect::<Vec<_>>();
    let codec = value.codec();
    let decoded = codec.decode(&inputs)?;
    crate::value::validate_decoded(codec.as_ref(), &inputs, &decoded)?;
    if let Some(limit) = memory_limit {
        // A small encoded batch can repeat a large key or header for thousands of rows.
        let mut bytes = decoded.values.get_buffer_memory_size();
        for (message, &rows) in messages.iter().zip(&decoded.rows_per_message) {
            let mut envelope = topic_name
                .len()
                .saturating_add(64)
                .saturating_add(message.key.as_ref().map_or(0, Vec::len));
            for (key, value) in &message.headers {
                envelope = envelope
                    .saturating_add(8)
                    .saturating_add(key.len())
                    .saturating_add(value.as_ref().map_or(0, Vec::len));
            }
            bytes = bytes.saturating_add(rows.saturating_mul(envelope));
            if bytes >= limit {
                return Err(crate::value::invalid(
                    "decoded records and repeated Kafka headers exceed writer memory limit",
                ));
            }
        }
    }
    let mut value_row = UInt64Builder::new();
    let mut topic = StringBuilder::new();
    let mut partition = Int32Builder::new();
    let mut offset = Int64Builder::new();
    // CSV uses an offset timezone so shared encoders need no timezone database.
    let mut timestamp = TimestampMillisecondBuilder::new().with_data_type(
        schema
            .field_with_name("timestamp")
            .map_err(arrow_error)?
            .data_type()
            .clone(),
    );
    let mut key = BinaryBuilder::new();
    let mut headers = headers_builder();
    for (message, count) in messages.iter().zip(&decoded.rows_per_message) {
        for row in 0..*count {
            value_row.append_option(message.value.as_ref().map(|_| row as u64));
            topic.append_value(topic_name);
            partition.append_value(message.partition);
            offset.append_value(message.offset);
            timestamp.append_option(message.timestamp_ms);
            key.append_option(message.key.as_deref());
            for (name, header) in &message.headers {
                headers.keys().append_value(name);
                headers.values().append_option(header.as_deref());
            }
            headers.append(true).map_err(arrow_error)?;
        }
    }
    let mut columns: Vec<ArrayRef> = vec![
        Arc::new(topic.finish()),
        Arc::new(partition.finish()),
        Arc::new(offset.finish()),
        Arc::new(timestamp.finish()),
        Arc::new(key.finish()),
    ];
    if schema.column_with_name("headers").is_some() {
        columns.push(Arc::new(headers.finish()));
    }
    if value.batched() {
        columns.push(Arc::new(value_row.finish()));
    }
    match value.decoded() {
        Some((_, true)) => columns.extend_from_slice(decoded.values.columns()),
        Some((_, false)) => columns.push(Arc::new(decoded.values)),
        None => columns.push(decoded.values.column(0).clone()),
    }
    RecordBatch::try_new(schema.clone(), columns).map_err(arrow_error)
}

pub(crate) fn decode_builtin(
    value: &ValueFormat,
    inputs: &[Option<&[u8]>],
) -> FsResult<StructArray> {
    let mut values = inputs.to_vec();
    if let ValueFormat::ConfluentJson { .. } = value {
        for value in values.iter_mut().flatten() {
            *value = confluent_payload(value)?;
        }
    }
    match value {
        ValueFormat::Binary => {
            let array = BinaryArray::from(values);
            let nulls = array.nulls().cloned();
            StructArray::try_new(
                vec![Field::new("value", DataType::Binary, true)].into(),
                vec![Arc::new(array)],
                nulls,
            )
            .map_err(arrow_error)
        }
        ValueFormat::Json { schema, .. } | ValueFormat::ConfluentJson { schema, .. } => {
            decode_json(schema, &values)
        }
        ValueFormat::Avro {
            schema,
            avro_schema,
            framing,
            ..
        } => decode_avro(schema, avro_schema, framing, &values),
        ValueFormat::Registered(_) => unreachable!("registered values use their retained codec"),
    }
}

/// Decodes one struct row per value, with null rows for tombstones.
fn decode_avro(
    schema: &Schema,
    avro_schema: &str,
    framing: &AvroFraming,
    values: &[Option<&[u8]>],
) -> FsResult<StructArray> {
    let invalid = |error: fsspec_data::InterchangeError| {
        FsError::Other(format!("invalid Avro value: {error}"))
    };
    let mut decoder = AvroValueDecoder::new(avro_schema, framing.clone(), values.len().max(1))
        .map_err(invalid)?;
    let mut indices = Vec::with_capacity(values.len());
    let mut rows = 0;
    for value in values {
        match value {
            None => indices.push((0, 0)),
            Some(value) => {
                decoder.push(value).map_err(invalid)?;
                indices.push((1, rows));
                rows += 1;
            }
        }
    }
    let fields = nullable_fields(schema);
    let decoded = match decoder.flush().map_err(invalid)? {
        Some(batch) => StructArray::try_new(fields.clone(), batch.columns().to_vec(), None)
            .map_err(arrow_error)?,
        None => StructArray::new_null(fields.clone(), 0),
    };
    let sources = [StructArray::new_null(fields, 1), decoded];
    let arrays = sources.iter().map(|s| s as &dyn Array).collect::<Vec<_>>();
    Ok(interleave(&arrays, &indices)
        .map_err(arrow_error)?
        .as_struct()
        .clone())
}

/// The JSON after a Confluent wire format prefix.
fn confluent_payload(value: &[u8]) -> FsResult<&[u8]> {
    match value {
        [0, _, _, _, _, payload @ ..] => Ok(payload),
        _ => Err(FsError::Other(
            "value is not in Confluent wire format".to_string(),
        )),
    }
}

/// Decodes one struct row per value, with null rows for tombstones. Values are decoded
/// together as JSON lines, except values containing a raw newline, which are decoded one at
/// a time.
fn decode_json(schema: &Schema, values: &[Option<&[u8]>]) -> FsResult<StructArray> {
    let fields = nullable_fields(schema);
    let decode = |data: &[u8], rows: usize| -> FsResult<StructArray> {
        let schema = Arc::new(Schema::new(fields.clone()));
        let decoded = DEFAULT_REGISTRY
            .get(DataFormat::JsonLines)
            .and_then(|codec| codec.decode(data, Some(schema.clone())))
            .map_err(|error| FsError::Other(format!("invalid JSON value: {error}")))?;
        let batch = concat_batches(&schema, &decoded.batches).map_err(arrow_error)?;
        if batch.num_rows() != rows {
            return Err(FsError::Other(format!(
                "{rows} JSON values decoded to {} rows; each value must be one JSON object",
                batch.num_rows()
            )));
        }
        Ok(batch.into())
    };
    // Source 0 is a null row, source 1 the joined values, then one per separate value.
    let mut sources = vec![StructArray::new_null(fields.clone(), 1)];
    let mut joined = Vec::new();
    let mut joined_rows = 0;
    let mut indices = Vec::with_capacity(values.len());
    let mut separate = Vec::new();
    for value in values {
        match value {
            None => indices.push((0, 0)),
            Some(value) if value.contains(&b'\n') => {
                separate.push(decode(value, 1)?);
                indices.push((1 + separate.len(), 0));
            }
            Some(value) => {
                joined.extend_from_slice(value);
                joined.push(b'\n');
                indices.push((1, joined_rows));
                joined_rows += 1;
            }
        }
    }
    sources.push(decode(&joined, joined_rows)?);
    sources.extend(separate);
    let arrays = sources.iter().map(|s| s as &dyn Array).collect::<Vec<_>>();
    Ok(interleave(&arrays, &indices)
        .map_err(arrow_error)?
        .as_struct()
        .clone())
}

impl Iterator for MessageBatches {
    type Item = FsResult<RecordBatch>;

    fn next(&mut self) -> Option<Self::Item> {
        let mut messages = Vec::new();
        while messages.len() < self.batch_size {
            match self.messages.next() {
                Some(Ok(message)) => messages.push(message),
                Some(Err(error)) => return Some(Err(error)),
                None => break,
            }
        }
        (!messages.is_empty()).then(|| self.batch(&messages))
    }
}

#[derive(Clone, Default)]
struct SharedBuffer {
    inner: Arc<Mutex<Vec<u8>>>,
}

impl SharedBuffer {
    fn take(&self) -> io::Result<Vec<u8>> {
        let mut guard = self
            .inner
            .lock()
            .map_err(|_| io::Error::other("stream buffer lock is poisoned"))?;
        Ok(std::mem::take(&mut *guard))
    }
}

impl Write for SharedBuffer {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        let mut guard = self
            .inner
            .lock()
            .map_err(|_| io::Error::other("stream buffer lock is poisoned"))?;
        guard.extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// A read-only file that encodes message batches only as far as reads and seeks require.
pub struct EncodedFile {
    batches: MessageBatches,
    writer: Option<Box<dyn CodecWriter>>,
    sink: SharedBuffer,
    emitted: Vec<u8>,
    position: u64,
    info: FileInfo,
    eof: bool,
}

impl EncodedFile {
    pub fn new(batches: MessageBatches, format: DataFormat, info: FileInfo) -> FsResult<Self> {
        let codec = DEFAULT_REGISTRY
            .get(format)
            .map_err(|e| FsError::Other(e.to_string()))?;
        Self::with_codec(batches, codec, info)
    }
    pub(crate) fn with_codec(
        batches: MessageBatches,
        codec: Arc<dyn fsspec_data::Codec>,
        info: FileInfo,
    ) -> FsResult<Self> {
        let sink = SharedBuffer::default();
        let writer = codec
            .start_owned_writer(batches.schema(), Box::new(sink.clone()))
            .map_err(|error| FsError::Other(error.to_string()))?;
        let mut file = Self {
            batches,
            writer: Some(writer),
            sink,
            emitted: Vec::new(),
            position: 0,
            info,
            eof: false,
        };
        file.drain_sink()?;
        Ok(file)
    }

    fn drain_sink(&mut self) -> io::Result<()> {
        self.emitted.extend_from_slice(&self.sink.take()?);
        Ok(())
    }

    fn fill_until(&mut self, target_len: Option<usize>) -> io::Result<()> {
        while !self.eof && target_len.is_none_or(|target| self.emitted.len() < target) {
            match self.batches.next() {
                Some(Ok(batch)) => {
                    self.writer
                        .as_mut()
                        .expect("writer is present until eof")
                        .write_batch(&batch)
                        .map_err(io::Error::other)?;
                    self.drain_sink()?;
                }
                Some(Err(error)) => return Err(io::Error::other(error)),
                None => {
                    if let Some(writer) = self.writer.take() {
                        writer.finish().map_err(io::Error::other)?;
                    }
                    self.eof = true;
                    self.drain_sink()?;
                }
            }
        }
        Ok(())
    }
}

impl Read for EncodedFile {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        if buf.is_empty() {
            return Ok(0);
        }
        let start = usize::try_from(self.position).map_err(|_| {
            io::Error::new(io::ErrorKind::InvalidInput, "file position is too large")
        })?;
        self.fill_until(Some(start.saturating_add(buf.len())))?;
        if start >= self.emitted.len() {
            return Ok(0);
        }
        let count = min(buf.len(), self.emitted.len() - start);
        buf[..count].copy_from_slice(&self.emitted[start..start + count]);
        self.position += count as u64;
        Ok(count)
    }
}

impl Write for EncodedFile {
    fn write(&mut self, _buf: &[u8]) -> io::Result<usize> {
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "file is read-only",
        ))
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl Seek for EncodedFile {
    fn seek(&mut self, pos: SeekFrom) -> io::Result<u64> {
        let position = match pos {
            SeekFrom::Start(position) => Some(position),
            SeekFrom::Current(offset) => self.position.checked_add_signed(offset),
            SeekFrom::End(offset) => {
                self.fill_until(None)?;
                (self.emitted.len() as u64).checked_add_signed(offset)
            }
        }
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "invalid seek position"))?;
        if let Ok(target) = usize::try_from(position) {
            self.fill_until(Some(target))?;
        }
        self.position = position;
        Ok(position)
    }
}

impl FsFile for EncodedFile {
    fn info(&self) -> FsResult<FileInfo> {
        let mut info = self.info.clone();
        if self.eof {
            info.size = self.emitted.len() as u64;
            info.extra.insert("size_known".into(), "true".into());
        }
        Ok(info)
    }

    fn size(&self) -> FsResult<Option<u64>> {
        Ok(self.eof.then_some(self.emitted.len() as u64))
    }
}

pub(crate) fn arrow_error(error: arrow::error::ArrowError) -> FsError {
    FsError::Other(error.to_string())
}

#[cfg(test)]
mod tests {
    use arrow::array::{AsArray, Int64Array, StringArray};
    use arrow::datatypes::Int64Type;

    use super::*;

    fn message(offset: i64, value: Option<&str>) -> Message {
        Message {
            partition: 0,
            offset,
            timestamp_ms: None,
            key: None,
            headers: Vec::new(),
            value: value.map(|value| value.as_bytes().to_vec()),
        }
    }

    fn json(flatten: bool) -> ValueFormat {
        ValueFormat::Json {
            schema: Arc::new(Schema::new(vec![
                Field::new("id", DataType::Int64, false),
                Field::new("name", DataType::Utf8, false),
            ])),
            flatten,
        }
    }

    fn batch(value: &ValueFormat, values: &[Option<&str>]) -> FsResult<RecordBatch> {
        let messages = values
            .iter()
            .enumerate()
            .map(|(offset, value)| message(offset as i64, *value))
            .collect::<Vec<_>>();
        let schema = message_schema(DataFormat::Arrow, value);
        message_batch("orders", &schema, value, &messages)
    }

    #[test]
    fn csv_timestamps_use_an_offset_timezone() {
        let mut row = message(0, Some("value"));
        row.timestamp_ms = Some(1000);
        for (format, timezone) in [(DataFormat::Csv, "+00:00"), (DataFormat::Arrow, "UTC")] {
            let schema = message_schema(format, &ValueFormat::Binary);
            let batch =
                message_batch("orders", &schema, &ValueFormat::Binary, &[row.clone()]).unwrap();
            let timestamp = batch.column_by_name("timestamp").unwrap();
            assert_eq!(
                timestamp.data_type(),
                &DataType::Timestamp(TimeUnit::Millisecond, Some(timezone.into()))
            );
            assert_eq!(
                timestamp
                    .as_primitive::<arrow::datatypes::TimestampMillisecondType>()
                    .value(0),
                1000
            );
        }
    }

    #[test]
    fn json_values_keep_message_order() {
        let values = [
            Some(r#"{"id": 1, "name": "a"}"#),
            None,
            Some("{\n  \"id\": 2,\n  \"name\": \"b\"\n}\n"),
            Some(r#"{"id": 3, "name": "c", "extra": true}"#),
        ];
        let nested = batch(&json(false), &values).unwrap();
        let value = nested.column_by_name("value").unwrap().as_struct();
        assert_eq!(value.null_count(), 1);
        assert!(value.is_null(1));
        assert_eq!(
            value
                .column_by_name("id")
                .unwrap()
                .as_primitive::<Int64Type>(),
            &Int64Array::from(vec![Some(1), None, Some(2), Some(3)])
        );

        let flat = batch(&json(true), &values).unwrap();
        assert_eq!(
            flat.schema(),
            message_schema(DataFormat::Arrow, &json(true))
        );
        assert!(flat.schema().field_with_name("id").unwrap().is_nullable());
        assert_eq!(
            flat.column_by_name("name").unwrap().as_string::<i32>(),
            &StringArray::from(vec![Some("a"), None, Some("b"), Some("c")])
        );
    }

    #[test]
    fn confluent_values_drop_the_wire_format_prefix() {
        let ValueFormat::Json { schema, flatten } = json(true) else {
            unreachable!()
        };
        let confluent = ValueFormat::ConfluentJson {
            schema,
            flatten,
            schema_id: None,
        };
        let decoded = batch(&confluent, &[Some("\0\0\0\0\x07{\"id\": 1}"), None]).unwrap();
        assert_eq!(
            decoded
                .column_by_name("id")
                .unwrap()
                .as_primitive::<Int64Type>(),
            &Int64Array::from(vec![Some(1), None])
        );
        for value in [r#"{"id": 1}"#, "\0\0\0"] {
            assert!(batch(&confluent, &[Some(value)]).is_err(), "{value:?}");
        }
    }

    const ORDER_V1: &str = r#"{"type": "record", "name": "Order", "fields": [
        {"name": "id", "type": "long"}]}"#;
    const ORDER_V2: &str = r#"{"type": "record", "name": "Order", "fields": [
        {"name": "id", "type": "long"},
        {"name": "note", "type": "string", "default": "none"}]}"#;

    /// One Avro value per row of `columns`, encoded with `schema`.
    fn avro_values(schema: &str, schema_id: Option<u32>, columns: Vec<ArrayRef>) -> Vec<Vec<u8>> {
        let mut encoder = fsspec_data::AvroValueEncoder::new(schema, schema_id).unwrap();
        let batch = RecordBatch::try_new(encoder.schema(), columns).unwrap();
        encoder.encode(&batch).unwrap()
    }

    fn avro_batch(value: &ValueFormat, values: &[Option<Vec<u8>>]) -> FsResult<RecordBatch> {
        let messages = values
            .iter()
            .enumerate()
            .map(|(offset, value)| Message {
                value: value.clone(),
                ..message(offset as i64, None)
            })
            .collect::<Vec<_>>();
        let schema = message_schema(DataFormat::Arrow, value);
        message_batch("orders", &schema, value, &messages)
    }

    #[test]
    fn avro_values_resolve_writer_schemas_and_keep_tombstones() {
        let old = avro_values(ORDER_V1, Some(1), vec![Arc::new(Int64Array::from(vec![1]))]);
        let new = avro_values(
            ORDER_V2,
            Some(2),
            vec![
                Arc::new(Int64Array::from(vec![2])),
                Arc::new(StringArray::from(vec!["x"])),
            ],
        );
        let framing =
            AvroFraming::Confluent(vec![(1, ORDER_V1.to_string()), (2, ORDER_V2.to_string())]);
        let value = ValueFormat::avro(ORDER_V2.to_string(), framing, None, false).unwrap();
        let batch =
            avro_batch(&value, &[Some(old[0].clone()), None, Some(new[0].clone())]).unwrap();
        let orders = batch.column_by_name("value").unwrap().as_struct();
        assert!(orders.is_null(1));
        assert_eq!(
            orders
                .column_by_name("id")
                .unwrap()
                .as_primitive::<Int64Type>(),
            &Int64Array::from(vec![Some(1), None, Some(2)])
        );
        assert_eq!(
            orders.column_by_name("note").unwrap().as_string::<i32>(),
            &StringArray::from(vec![Some("none"), None, Some("x")])
        );

        let bare =
            ValueFormat::avro(ORDER_V1.to_string(), AvroFraming::Unframed, None, true).unwrap();
        let values = avro_values(ORDER_V1, None, vec![Arc::new(Int64Array::from(vec![3, 4]))]);
        let batch = avro_batch(&bare, &values.into_iter().map(Some).collect::<Vec<_>>()).unwrap();
        assert_eq!(
            batch
                .column_by_name("id")
                .unwrap()
                .as_primitive::<Int64Type>(),
            &Int64Array::from(vec![3, 4])
        );

        assert!(avro_batch(&bare, &[Some(vec![0xff])]).is_err());
        assert!(ValueFormat::avro("{".to_string(), AvroFraming::Unframed, None, false).is_err());
    }

    #[test]
    fn values_that_are_not_one_json_object_fail() {
        for value in [r#"{"id": 1}{"id": 2}"#, "", "not json", "{\"id\": \n"] {
            assert!(
                batch(&json(false), &[Some(r#"{"id": 0}"#), Some(value)]).is_err(),
                "{value:?}"
            );
        }
    }
}
