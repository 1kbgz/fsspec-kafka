//! Publish one Kafka partition as an append-only manifest table.
use crate::backend::LiveMessages;
use crate::{KafkaBackend, Message, MessageOffset};
use arrow::{
    array::{Array, ArrayRef, BinaryArray, Int32Array, Int64Array, RecordBatch, StringArray},
    datatypes::{DataType, Field, Schema, SchemaRef},
};
use fsspec_data::{
    manifest::{ManifestReader, PublicationKind, ReadLimits, Selection, Snapshot},
    sink::{
        FileDataSink, PublicationReceipt, RecoveryAction, RecoveryToken, SinkOptions, WriteMode,
    },
    CancellationToken, InterchangeError, ScanSelection, StreamOptions, DEFAULT_REGISTRY,
};
use fsspec_rs::{ErrorKind, OperationError, SharedFileSystem};
use serde::{Deserialize, Serialize};
use std::{io::Cursor, sync::Arc, time::Duration};

type Result<T> = std::result::Result<T, OperationError>;
const SEGMENT: &str = "fsspec_kafka_segment";
const IDENTITY: &str = "fsspec_kafka_ingestion";

/// Source identity must change when the cluster/topic is replaced. Never put credentials here.
#[derive(Clone, Debug)]
pub struct IngestOptions {
    pub source_id: String,
    pub topic: String,
    pub partition: i32,
    /// Used only when creating the table. None starts at the current low watermark.
    pub start_offset: Option<i64>,
    pub batch_size: usize,
    pub max_batch_bytes: usize,
    /// Opt in on creation. Existing archives remember their segment size.
    pub batches_per_segment: Option<u64>,
    pub sink: SinkOptions,
    /// Decode one output row per record. None archives the original message bytes.
    pub value_format: Option<crate::ConfiguredValueCodec>,
}
impl IngestOptions {
    pub fn new(source_id: impl Into<String>, topic: impl Into<String>, partition: i32) -> Self {
        Self {
            source_id: source_id.into(),
            topic: topic.into(),
            partition,
            start_offset: None,
            batch_size: 1024,
            batches_per_segment: None,
            max_batch_bytes: 8 * 1024 * 1024,
            sink: SinkOptions::default(),
            value_format: None,
        }
    }
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Identity {
    version: u32,
    source_id: String,
    topic: String,
    partition: i32,
    start_offset: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    value_format: Option<String>,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Segment {
    archive_id: String,
    batches: u64,
    number: u64,
    start_offset: i64,
}

impl Segment {
    fn next(&self, start_offset: i64) -> Result<Self> {
        Ok(Self {
            number: self
                .number
                .checked_add(1)
                .ok_or_else(|| error(ErrorKind::Invalid, "archive segment number exhausted"))?,
            start_offset,
            ..self.clone()
        })
    }

    fn last_batch(&self, generation: u64) -> bool {
        // Segment zero also has an empty initial publication.
        generation == self.batches - u64::from(self.number > 0)
    }
}

/// The original table remains at the archive root.
pub fn archive_segment_path(root: &str, number: u64) -> String {
    if number == 0 {
        root.into()
    } else {
        format!("{}/segments/{number:020}", root.trim_end_matches('/'))
    }
}

fn read_snapshot(
    fs: &SharedFileSystem,
    root: &str,
    limits: ReadLimits,
    selection: Selection,
) -> Result<Option<Snapshot>> {
    match ManifestReader::new(fs.clone(), root, limits)?.read(selection) {
        Ok(s) => Ok(Some(s)),
        Err(e) if e.kind() == ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e),
    }
}

fn segment_of(snapshot: &Snapshot) -> Result<Option<Segment>> {
    snapshot
        .manifest()
        .partition_values
        .get(SEGMENT)
        .map(|value| {
            serde_json::from_value(value.clone())
                .map_err(|e| error(ErrorKind::Corrupt, e.to_string()))
        })
        .transpose()
}

fn archive_tail(
    fs: &SharedFileSystem,
    root: &str,
    limits: ReadLimits,
    requested: Option<u64>,
) -> Result<(Option<Snapshot>, Option<Segment>)> {
    let Some(first) = read_snapshot(fs, root, limits, Selection::Latest)? else {
        return Ok((None, None));
    };
    let segment = segment_of(&first)?;
    if requested.is_some() && requested != segment.as_ref().map(|s| s.batches) {
        return Err(error(
            ErrorKind::Conflict,
            "archive segment size or layout changed",
        ));
    }
    let Some(initial) = segment else {
        return Ok((Some(first), None));
    };
    if initial.number != 0 || initial.batches == 0 {
        return Err(error(ErrorKind::Corrupt, "invalid initial archive segment"));
    }
    let m = first.manifest();
    if !m.complete || !initial.last_batch(m.generation) || m.receipts.is_empty() {
        return Ok((Some(first), Some(initial)));
    }
    let number = latest_segment(fs, root, limits)?;
    if number == 0 {
        return Ok((Some(first), Some(initial)));
    }
    let tail = read_snapshot(
        fs,
        &archive_segment_path(root, number),
        limits,
        Selection::Latest,
    )?
    .ok_or_else(|| error(ErrorKind::Corrupt, "published archive segment disappeared"))?;
    let segment = segment_of(&tail)?
        .filter(|s| {
            s.archive_id == initial.archive_id
                && s.batches == initial.batches
                && s.number == number
                && s.start_offset >= initial.start_offset
                && tail.manifest().partition_values.get(IDENTITY)
                    == m.partition_values.get(IDENTITY)
        })
        .ok_or_else(|| {
            error(
                ErrorKind::Corrupt,
                "archive segment does not match its root",
            )
        })?;
    Ok((Some(tail), Some(segment)))
}

// Successors can only be created after their predecessor's final data publication.
// Probing generation zero finds the tail without reading any archived rows.
fn latest_segment(fs: &SharedFileSystem, root: &str, limits: ReadLimits) -> Result<u64> {
    let exists = |n| {
        read_snapshot(
            fs,
            &archive_segment_path(root, n),
            limits,
            Selection::Generation(0),
        )
        .map(|s| s.is_some())
    };
    let mut low = 0;
    let mut high = 1u64;
    while exists(high)? {
        low = high;
        if high == u64::MAX {
            return Ok(high);
        }
        high = high.saturating_mul(2);
    }
    while high - low > 1 {
        let mid = low + (high - low) / 2;
        if exists(mid)? {
            low = mid;
        } else {
            high = mid;
        }
    }
    Ok(low)
}

#[derive(Clone, Debug, Serialize)]
pub struct IngestReceipt {
    /// Durable next Kafka offset, distinct from publication.progress (table rows).
    pub next_offset: i64,
    pub publication: PublicationReceipt,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub segment: Option<u64>,
}

/// Each poll publishes a complete message batch. No consumer-group offsets are committed.
pub struct PartitionIngestor {
    backend: Arc<dyn KafkaBackend>,
    destination: SharedFileSystem,
    root: String,
    segment: Option<Segment>,
    rollover: bool,
    messages: Option<Box<dyn LiveMessages>>,
    writer: FileDataSink,
    schema: SchemaRef,
    options: IngestOptions,
    next_offset: i64,
    pending: Option<i64>,
    failed: bool,
    lookahead: Option<Message>,
}
impl PartitionIngestor {
    pub fn open(
        backend: Arc<dyn KafkaBackend>,
        destination: SharedFileSystem,
        root: impl Into<String>,
        mut options: IngestOptions,
    ) -> Result<Self> {
        if options.source_id.is_empty()
            || options.topic.is_empty()
            || options.partition < 0
            || options.batch_size == 0
            || options.max_batch_bytes == 0
            || options.start_offset.is_some_and(|v| v < 0)
            || options.batches_per_segment == Some(0)
            || options.sink.partition_values.contains_key(SEGMENT)
            || options.sink.partition_values.contains_key(IDENTITY)
        {
            return Err(error(
                ErrorKind::Invalid,
                "invalid ingestion source, limits, or reserved partition value",
            ));
        }
        if !backend
            .topic(&options.topic)?
            .partitions
            .iter()
            .any(|p| p.id == options.partition)
        {
            return Err(error(ErrorKind::NotFound, "Kafka partition not found"));
        }
        let schema = options.value_format.as_ref().map_or_else(schema, |v| {
            crate::message_schema(fsspec_data::DataFormat::Arrow, &v.value)
        });
        let value_format = options.value_format.as_ref().map(|v| v.identity.clone());
        let root = root.into();
        let limits = ReadLimits {
            max_manifest_bytes: options.sink.max_manifest_bytes,
            max_part_bytes: options.sink.parts.memory_limit,
            max_manifest_reads: options.sink.max_history_reads,
        };
        let (mut snapshot, mut segment) =
            archive_tail(&destination, &root, limits, options.batches_per_segment)?;
        let creating = snapshot.is_none();
        let marks = backend.watermarks(&options.topic, options.partition)?;
        let start_offset = match &snapshot {
            Some(s) => {
                let value = s.manifest().partition_values.get(IDENTITY).ok_or_else(|| {
                    error(ErrorKind::Conflict, "destination is not an ingestion table")
                })?;
                let identity: Identity = serde_json::from_value(value.clone())
                    .map_err(|e| error(ErrorKind::Corrupt, e.to_string()))?;
                if identity.value_format != value_format {
                    return Err(error(
                        ErrorKind::Conflict,
                        "archive value format, schema or settings changed",
                    ));
                }
                if identity.version != 1
                    || identity.source_id != options.source_id
                    || identity.topic != options.topic
                    || identity.partition != options.partition
                    || options
                        .start_offset
                        .is_some_and(|v| v != identity.start_offset)
                {
                    return Err(error(
                        ErrorKind::Conflict,
                        "ingestion source identity changed",
                    ));
                }
                if s.manifest().deleted
                    || s.manifest().schema != *schema
                    || s.manifest().progress_unit != "rows"
                    || s.manifest().kind == PublicationKind::Replace
                {
                    return Err(error(
                        ErrorKind::Conflict,
                        "ingestion table is deleted, replaced, or has a different schema/progress unit",
                    ));
                }
                identity.start_offset
            }
            None => options.start_offset.unwrap_or(marks.low),
        };
        let identity = Identity {
            version: 1,
            source_id: options.source_id.clone(),
            topic: options.topic.clone(),
            partition: options.partition,
            start_offset,
            value_format,
        };
        options.sink.partition_values.insert(
            IDENTITY.into(),
            serde_json::to_value(identity).map_err(invalid)?,
        );
        if creating {
            segment = options.batches_per_segment.map(|batches| Segment {
                archive_id: uuid::Uuid::new_v4().to_string(),
                batches,
                number: 0,
                start_offset,
            });
        }
        if segment
            .as_ref()
            .is_some_and(|s| s.batches > options.sink.max_history_reads as u64)
        {
            return Err(error(
                ErrorKind::Invalid,
                "batches_per_segment exceeds the receipt history budget",
            ));
        }
        let next_offset = snapshot
            .as_ref()
            .map(|s| {
                checkpoint(
                    s,
                    &options.topic,
                    options.partition,
                    segment.as_ref().map_or(start_offset, |s| s.start_offset),
                )
            })
            .transpose()?
            .unwrap_or(start_offset);
        if let Some(s) = snapshot.as_ref().filter(|s| s.manifest().complete) {
            let m = s.manifest();
            match &segment {
                Some(current) if current.last_batch(m.generation) && !m.receipts.is_empty() => {
                    let mut partition_values = m.partition_values.clone();
                    partition_values.remove(SEGMENT);
                    if partition_values != options.sink.partition_values {
                        return Err(error(
                            ErrorKind::Conflict,
                            "partition values changed at rollover",
                        ));
                    }
                    segment = Some(current.next(next_offset)?);
                    snapshot = None;
                }
                _ => return Err(error(ErrorKind::Conflict, "ingestion is complete")),
            }
        }
        check_range(next_offset, marks.low, marks.high)?;
        let path = archive_segment_path(&root, segment.as_ref().map_or(0, |s| s.number));
        if let Some(s) = &segment {
            options
                .sink
                .partition_values
                .insert(SEGMENT.into(), serde_json::to_value(s).map_err(invalid)?);
        }
        let mut writer = FileDataSink::open(
            destination.clone(),
            &path,
            if snapshot.is_some() {
                WriteMode::Append
            } else {
                WriteMode::Create
            },
            schema.clone(),
            options.sink.clone(),
        )?;
        if let Some(snapshot) = snapshot {
            let m = snapshot.manifest();
            let token = writer.recovery_token();
            if token.table_id != m.table_id
                || token.generation
                    != m.generation
                        .checked_add(1)
                        .ok_or_else(|| error(ErrorKind::Conflict, "generation exhausted"))?
                || writer.position() != m.progress
            {
                return Err(error(
                    ErrorKind::Conflict,
                    "destination advanced while opening ingestion; reopen",
                ));
            }
        }
        let messages = backend.follow(
            &options.topic,
            vec![MessageOffset {
                partition: options.partition,
                offset: next_offset,
            }],
        )?;
        // Persist the initial offset even if the process stops before its first batch.
        if creating {
            writer.commit()?;
        }
        Ok(Self {
            backend,
            root,
            destination,
            segment,
            rollover: false,
            messages: Some(messages),
            writer,
            schema,
            options,
            next_offset,
            pending: None,
            failed: false,
            lookahead: None,
        })
    }
    /// Open an unpublished successor. Its first batch or explicit finish wins generation zero.
    fn open_successor(&mut self) -> Result<()> {
        if self.rollover {
            let next = self.segment.as_ref().unwrap().next(self.next_offset)?;
            let path = archive_segment_path(&self.root, next.number);
            self.options.sink.partition_values.insert(
                SEGMENT.into(),
                serde_json::to_value(&next).map_err(invalid)?,
            );
            self.writer = FileDataSink::open(
                self.destination.clone(),
                path,
                WriteMode::Create,
                self.schema.clone(),
                self.options.sink.clone(),
            )?;
            self.segment = Some(next);
            self.rollover = false;
        }
        Ok(())
    }
    pub fn next_offset(&self) -> i64 {
        self.next_offset
    }
    pub fn recovery_token(&self) -> RecoveryToken {
        self.writer.recovery_token()
    }
    pub fn is_closed(&self) -> bool {
        self.messages.is_none()
    }
    pub fn poll(&mut self, timeout: Duration) -> Result<Option<IngestReceipt>> {
        self.ready()?;
        let result = self.read_publish(timeout);
        if result.is_err() {
            self.failed = true;
        }
        result
    }
    fn read_publish(&mut self, timeout: Duration) -> Result<Option<IngestReceipt>> {
        self.open_successor()?;
        self.check_retention()?;
        let messages = self.messages.as_mut().unwrap();
        let first = match self.lookahead.take() {
            Some(m) => Some(m),
            None => messages.poll(timeout)?,
        };
        let Some(first) = first else { return Ok(None) };
        let mut size = message_bytes(&first)?;
        if size > self.options.max_batch_bytes {
            return Err(error(
                ErrorKind::Invalid,
                "Kafka message exceeds ingestion byte limit",
            ));
        }
        let mut batch = vec![first];
        while batch.len() < self.options.batch_size {
            let Some(message) = messages.poll(Duration::ZERO)? else {
                break;
            };
            let next_size = size
                .checked_add(message_bytes(&message)?)
                .ok_or_else(|| error(ErrorKind::Invalid, "message size overflow"))?;
            if next_size > self.options.max_batch_bytes {
                self.lookahead = Some(message);
                break;
            }
            size = next_size;
            batch.push(message);
        }
        self.check_retention()?;
        let mut next = self.next_offset;
        for message in &batch {
            if message.partition != self.options.partition || message.offset < next {
                return Err(error(
                    ErrorKind::Conflict,
                    "Kafka returned a different partition or regressed offset",
                ));
            }
            next = message
                .offset
                .checked_add(1)
                .ok_or_else(|| error(ErrorKind::Invalid, "Kafka offset overflow"))?;
        }
        let batch = match &self.options.value_format {
            Some(format) => crate::read::message_batch_bounded(
                &self.options.topic,
                &self.schema,
                &format.value,
                &batch,
                Some(self.options.sink.parts.memory_limit),
            )?,
            None => archive_batch(&self.options.topic, &batch)?,
        };
        let key = format!("kafka:{}:{next}", self.next_offset);
        self.writer
            .write_batch(self.writer.position(), &key, &batch)?;
        self.pending = Some(next);
        let publication = if self
            .segment
            .as_ref()
            .is_some_and(|s| s.last_batch(self.writer.recovery_token().generation))
        {
            self.writer.finish()?
        } else {
            self.writer.commit()?
        };
        self.accept(publication).map(Some)
    }
    fn check_retention(&self) -> Result<()> {
        let marks = self
            .backend
            .watermarks(&self.options.topic, self.options.partition)?;
        check_range(self.next_offset, marks.low, marks.high)
    }
    fn ready(&self) -> Result<()> {
        if self.pending.is_some() {
            return Err(error(
                ErrorKind::UnknownOutcome,
                "resolve publication or reopen before polling",
            ));
        }
        if self.is_closed() || self.failed {
            return Err(error(
                ErrorKind::Conflict,
                "ingestion is closed or failed; reopen from committed progress",
            ));
        }
        Ok(())
    }
    fn accept(&mut self, publication: PublicationReceipt) -> Result<IngestReceipt> {
        if let Some(next) = self.pending.take() {
            self.rollover =
                publication.complete && next > self.next_offset && self.segment.is_some();
            self.next_offset = next;
        }
        self.failed = false;
        if publication.complete && !self.rollover {
            self.messages = None;
        }
        Ok(IngestReceipt {
            next_offset: self.next_offset,
            publication,
            segment: self.segment.as_ref().map(|s| s.number),
        })
    }
    /// Resolve the same uncertain publication. Polling is blocked until success.
    pub fn resolve(&mut self, action: RecoveryAction) -> Result<IngestReceipt> {
        if self.pending.is_none() {
            return Err(error(
                ErrorKind::Invalid,
                "no pending ingestion publication",
            ));
        }
        let publication = self.writer.resolve(action)?;
        self.accept(publication)
    }
    /// Complete the table explicitly; idle polls and close never complete it.
    pub fn finish(&mut self) -> Result<IngestReceipt> {
        self.ready()?;
        self.open_successor()?;
        self.pending = Some(self.next_offset);
        let publication = self.writer.finish()?;
        self.accept(publication)
    }
    pub fn close(&mut self) -> Result<()> {
        self.messages = None;
        self.lookahead = None;
        self.writer.close()
    }
}
fn check_range(next: i64, low: i64, high: i64) -> Result<()> {
    if low < 0 || high < low || next < 0 {
        return Err(error(
            ErrorKind::Corrupt,
            "invalid Kafka watermarks or checkpoint",
        ));
    }
    if next < low {
        return Err(error(
            ErrorKind::Gap,
            "Kafka retention passed committed progress",
        ));
    }
    if next > high {
        return Err(error(
            ErrorKind::Conflict,
            "Kafka high watermark precedes committed progress",
        ));
    }
    Ok(())
}
fn checkpoint(snapshot: &Snapshot, topic: &str, partition: i32, start: i64) -> Result<i64> {
    let Some(part) = snapshot.manifest().parts.last() else {
        return Ok(start);
    };
    if part.encoding != "parquet" || part.num_rows == 0 {
        return Err(error(
            ErrorKind::Corrupt,
            "ingestion part must be nonempty Parquet",
        ));
    }
    let bytes = snapshot.read_part(snapshot.manifest().parts.len() - 1)?;
    let mut rows = DEFAULT_REGISTRY
        .get("parquet")
        .map_err(data_error)?
        .decode_reader_selected(
            Box::new(Cursor::new(bytes)),
            None,
            &ScanSelection {
                columns: Some(vec!["topic".into(), "partition".into(), "offset".into()]),
                row_offset: usize::try_from(part.num_rows - 1).map_err(invalid)?,
            },
            StreamOptions {
                batch_size: 1,
                row_limit: Some(1),
                byte_limit: None,
            },
            CancellationToken::new(),
        )
        .map_err(data_error)?;
    let row = rows
        .next()
        .ok_or_else(|| error(ErrorKind::Corrupt, "ingestion part has no checkpoint row"))?
        .map_err(data_error)?;
    if row.num_rows() != 1 || row.columns().iter().any(|a| a.null_count() != 0) {
        return Err(error(ErrorKind::Corrupt, "invalid checkpoint row"));
    }
    let topics = row
        .column(0)
        .as_any()
        .downcast_ref::<StringArray>()
        .ok_or_else(|| error(ErrorKind::Corrupt, "invalid checkpoint topic"))?;
    let partitions = row
        .column(1)
        .as_any()
        .downcast_ref::<Int32Array>()
        .ok_or_else(|| error(ErrorKind::Corrupt, "invalid checkpoint partition"))?;
    let offsets = row
        .column(2)
        .as_any()
        .downcast_ref::<Int64Array>()
        .ok_or_else(|| error(ErrorKind::Corrupt, "invalid checkpoint offset"))?;
    if topics.value(0) != topic || partitions.value(0) != partition || offsets.value(0) < start {
        return Err(error(
            ErrorKind::Corrupt,
            "checkpoint source or offset does not match table identity",
        ));
    }
    offsets
        .value(0)
        .checked_add(1)
        .ok_or_else(|| error(ErrorKind::Corrupt, "checkpoint offset overflow"))
}
fn message_bytes(message: &Message) -> Result<usize> {
    let lengths = [
        64,
        message.key.as_ref().map_or(0, Vec::len),
        message.value.as_ref().map_or(0, Vec::len),
    ];
    lengths
        .into_iter()
        .chain(
            message
                .headers
                .iter()
                .flat_map(|(k, v)| [k.len(), v.as_ref().map_or(0, Vec::len)]),
        )
        .try_fold(0usize, |sum, n| {
            sum.checked_add(n)
                .ok_or_else(|| error(ErrorKind::Invalid, "message size overflow"))
        })
}
fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("topic", DataType::Utf8, false),
        Field::new("partition", DataType::Int32, false),
        Field::new("offset", DataType::Int64, false),
        Field::new("timestamp_ms", DataType::Int64, true),
        Field::new("key", DataType::Binary, true),
        Field::new("value", DataType::Binary, true),
        Field::new("headers_json", DataType::Utf8, false),
    ]))
}
fn archive_batch(topic: &str, messages: &[Message]) -> Result<RecordBatch> {
    let headers = messages
        .iter()
        .map(|m| serde_json::to_string(&m.headers).map_err(invalid))
        .collect::<Result<Vec<_>>>()?;
    let columns: Vec<ArrayRef> = vec![
        Arc::new(StringArray::from(vec![topic; messages.len()])),
        Arc::new(Int32Array::from_iter_values(
            messages.iter().map(|m| m.partition),
        )),
        Arc::new(Int64Array::from_iter_values(
            messages.iter().map(|m| m.offset),
        )),
        Arc::new(Int64Array::from_iter(
            messages.iter().map(|m| m.timestamp_ms),
        )),
        Arc::new(BinaryArray::from_iter(
            messages.iter().map(|m| m.key.as_deref()),
        )),
        Arc::new(BinaryArray::from_iter(
            messages.iter().map(|m| m.value.as_deref()),
        )),
        Arc::new(StringArray::from(headers)),
    ];
    RecordBatch::try_new(schema(), columns).map_err(invalid)
}
fn invalid(e: impl std::fmt::Display) -> OperationError {
    error(ErrorKind::Invalid, e.to_string())
}
fn error(kind: ErrorKind, message: impl Into<String>) -> OperationError {
    OperationError::Detailed {
        kind,
        message: message.into(),
        retry_safe: false,
    }
}
fn data_error(e: InterchangeError) -> OperationError {
    match e {
        InterchangeError::Operation(e) => e,
        InterchangeError::FileSystem(e) => e.into(),
        e => error(ErrorKind::Corrupt, e.to_string()),
    }
}

#[cfg(test)]
#[path = "ingestion_tests.rs"]
mod tests;
