//! Positioned JSON row writes with transactional progress and retry receipts.
use std::{
    collections::{BTreeMap, HashMap, HashSet},
    sync::Arc,
    time::{Duration, Instant},
};

use arrow::{
    array::{Array, Float32Array, Float64Array, RecordBatch},
    datatypes::{DataType, SchemaRef},
};
use fsspec_data::sink::{DataSink, DataWriter, RecoveryAction, WriteMode};
use fsspec_rs::{ErrorKind, FsError, OperationError};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::{
    KafkaBackend, MessageColumns, NewMessage, PartitionRange, RdKafkaBackend, TransactionOptions,
    TransactionState, TransactionalProducer, ValueFormat,
};

type Result<T> = std::result::Result<T, OperationError>;

#[derive(Clone, Debug)]
pub struct KafkaSinkOptions {
    pub transaction: TransactionOptions,
    pub max_metadata_bytes: usize,
    pub max_metadata_scan_bytes: usize,
}
impl Default for KafkaSinkOptions {
    fn default() -> Self {
        Self {
            transaction: TransactionOptions::default(),
            max_metadata_bytes: 256 * 1024,
            max_metadata_scan_bytes: 64 * 1024 * 1024,
        }
    }
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct KafkaRecoveryToken {
    pub topic: String,
    pub metadata_topic: String,
    pub table_id: String,
    pub publication_id: String,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct KafkaBatchReceipt {
    pub key: String,
    pub start: u64,
    pub end: u64,
    pub sha256: String,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct KafkaPublicationReceipt {
    pub recovery: KafkaRecoveryToken,
    pub revision: u64,
    pub progress: u64,
    pub complete: bool,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct State {
    version: u32,
    schema: serde_json::Value,
    publication: KafkaPublicationReceipt,
    batches: BTreeMap<String, KafkaBatchReceipt>,
}

/// One dedicated, single-partition data topic and one compacted metadata topic.
#[derive(Clone)]
pub struct KafkaTableSink {
    config: HashMap<String, String>,
    topic: String,
    metadata_topic: String,
}
impl KafkaTableSink {
    pub fn new(config: HashMap<String, String>, topic: &str, metadata_topic: &str) -> Result<Self> {
        if topic == metadata_topic
            || [topic, metadata_topic]
                .iter()
                .any(|t| t.is_empty() || t.contains('\0'))
        {
            return Err(error(
                ErrorKind::Invalid,
                "distinct nonempty data and metadata topics are required",
            ));
        }
        if config.contains_key("transactional.id") {
            return Err(error(
                ErrorKind::Invalid,
                "the sink derives transactional.id from the data topic",
            ));
        }
        Ok(Self {
            config,
            topic: topic.into(),
            metadata_topic: metadata_topic.into(),
        })
    }
    fn backend(&self, committed: bool, options: &KafkaSinkOptions) -> Result<RdKafkaBackend> {
        let mut config = self.config.clone();
        config.insert(
            "isolation.level".into(),
            if committed {
                "read_committed"
            } else {
                "read_uncommitted"
            }
            .into(),
        );
        RdKafkaBackend::new(&config, options.transaction.timeout).map_err(fs_error)
    }
    /// Observe a publication marker without acquiring ownership or replaying data.
    pub fn resolve(
        &self,
        token: &KafkaRecoveryToken,
        options: &KafkaSinkOptions,
    ) -> Result<KafkaPublicationReceipt> {
        self.check_token(token)?;
        validate_options(options)?;
        let backend = self.backend(true, options)?;
        validate_topic(&backend, &self.metadata_topic, true)?;
        let mut found = None;
        self.scan(&backend, options, |key, value| {
            if key == marker_key(token).as_bytes() {
                let receipt: KafkaPublicationReceipt = decode(value)?;
                if &receipt.recovery != token {
                    return Err(error(
                        ErrorKind::Corrupt,
                        "publication marker identity differs",
                    ));
                }
                found = Some(receipt);
            }
            Ok(())
        })?;
        found.ok_or_else(|| {
            error(
                ErrorKind::UnknownOutcome,
                "publication marker is not visible; do not replay an unresolved batch",
            )
        })
    }
    fn check_token(&self, token: &KafkaRecoveryToken) -> Result<()> {
        if token.topic != self.topic || token.metadata_topic != self.metadata_topic {
            return Err(error(
                ErrorKind::Invalid,
                "recovery token belongs to another destination",
            ));
        }
        Ok(())
    }
    fn scan(
        &self,
        backend: &RdKafkaBackend,
        options: &KafkaSinkOptions,
        mut visit: impl FnMut(&[u8], &[u8]) -> Result<()>,
    ) -> Result<()> {
        let watermarks = backend
            .watermarks(&self.metadata_topic, 0)
            .map_err(fs_error)?;
        let mut bytes = 0usize;
        let mut records = 0usize;
        for message in backend
            .read(
                &self.metadata_topic,
                vec![PartitionRange {
                    partition: 0,
                    start: watermarks.low,
                    end: watermarks.high,
                }],
            )
            .map_err(fs_error)?
        {
            let message = message.map_err(fs_error)?;
            let key = message
                .key
                .ok_or_else(|| error(ErrorKind::Corrupt, "metadata record has no key"))?;
            let value = message
                .value
                .ok_or_else(|| error(ErrorKind::Corrupt, "metadata tombstones are unsupported"))?;
            records += 1;
            bytes = bytes
                .checked_add(key.len())
                .and_then(|n| n.checked_add(value.len()))
                .ok_or_else(|| error(ErrorKind::Invalid, "metadata scan size overflow"))?;
            if value.len() > options.max_metadata_bytes
                || bytes > options.max_metadata_scan_bytes
                || records > 100_000
            {
                return Err(error(
                    ErrorKind::Invalid,
                    "metadata scan exceeds configured limits",
                ));
            }
            visit(&key, &value)?;
        }
        Ok(())
    }
    fn load(&self, backend: &RdKafkaBackend, options: &KafkaSinkOptions) -> Result<Option<State>> {
        let mut state: Option<State> = None;
        let mut has_marker = false;
        self.scan(backend, options, |key, value| {
            if key == b"state" {
                let next: State = decode(value)?;
                self.check_token(&next.publication.recovery)
                    .map_err(|e| error(ErrorKind::Corrupt, e.to_string()))?;
                validate_state(&next)?;
                state = Some(next);
            } else if key.starts_with(b"commit/") {
                has_marker = true;
            } else {
                return Err(error(
                    ErrorKind::Corrupt,
                    "unknown metadata key in dedicated topic",
                ));
            }
            Ok(())
        })?;
        if state.is_none() && has_marker {
            return Err(error(
                ErrorKind::Corrupt,
                "publication markers exist without table state",
            ));
        }
        Ok(state)
    }
}
impl DataSink for KafkaTableSink {
    type Options = KafkaSinkOptions;
    type Writer = KafkaTableWriter;
    fn open_writer(
        &self,
        schema: SchemaRef,
        mode: WriteMode,
        options: KafkaSinkOptions,
    ) -> Result<KafkaTableWriter> {
        if matches!(mode, WriteMode::Replace) {
            return Err(error(
                ErrorKind::NotSupported,
                "Kafka topic replacement requires a versioned reader",
            ));
        }
        validate_schema(&schema)?;
        validate_options(&options)?;
        let backend = self.backend(true, &options)?;
        validate_topic(&backend, &self.topic, false)?;
        validate_topic(&backend, &self.metadata_topic, true)?;
        let id = format!(
            "fsspec-kafka-sink-{:x}",
            Sha256::digest(self.topic.as_bytes())
        );
        // Ownership must precede the metadata snapshot. A successor fences us before it
        // can publish; a predecessor's commit markers must be visible before we read state.
        let producer = TransactionalProducer::new(&self.config, &id, options.transaction.clone())?;
        let raw = self.backend(false, &options)?;
        let end = raw
            .watermarks(&self.metadata_topic, 0)
            .map_err(fs_error)?
            .high;
        let deadline = Instant::now() + options.transaction.timeout;
        while backend
            .watermarks(&self.metadata_topic, 0)
            .map_err(fs_error)?
            .high
            < end
        {
            if Instant::now() >= deadline {
                return Err(error(
                    ErrorKind::UnknownOutcome,
                    "previous metadata transaction has not settled",
                ));
            }
            std::thread::sleep(Duration::from_millis(25));
        }
        let previous = self.load(&backend, &options)?;
        let schema_json = serde_json::to_value(schema.as_ref()).map_err(invalid)?;
        let mut state = match (mode, previous) {
            (WriteMode::Create, Some(_)) => {
                return Err(error(
                    ErrorKind::AlreadyExists,
                    "managed table already exists",
                ))
            }
            (WriteMode::Append, None) => {
                return Err(error(ErrorKind::NotFound, "managed table does not exist"))
            }
            (WriteMode::Append, Some(state)) => {
                if state.publication.complete || state.schema != schema_json {
                    return Err(error(
                        ErrorKind::Conflict,
                        "table is complete or schema differs",
                    ));
                }
                state
            }
            (WriteMode::Create, None) => {
                let watermarks = backend.watermarks(&self.topic, 0).map_err(fs_error)?;
                if backend
                    .read(
                        &self.topic,
                        vec![PartitionRange {
                            partition: 0,
                            start: watermarks.low,
                            end: watermarks.high,
                        }],
                    )
                    .map_err(fs_error)?
                    .next()
                    .transpose()
                    .map_err(fs_error)?
                    .is_some()
                {
                    return Err(error(
                        ErrorKind::Conflict,
                        "data topic contains unmanaged messages",
                    ));
                }
                State {
                    version: 1,
                    schema: schema_json,
                    batches: BTreeMap::new(),
                    publication: KafkaPublicationReceipt {
                        recovery: KafkaRecoveryToken {
                            topic: self.topic.clone(),
                            metadata_topic: self.metadata_topic.clone(),
                            table_id: Uuid::new_v4().to_string(),
                            publication_id: String::new(),
                        },
                        revision: 0,
                        progress: 0,
                        complete: false,
                    },
                }
            }
            (WriteMode::Replace, _) => unreachable!(),
        };
        if matches!(mode, WriteMode::Append) {
            state.publication.revision = state
                .publication
                .revision
                .checked_add(1)
                .ok_or_else(|| error(ErrorKind::Invalid, "revision overflow"))?;
        }
        state.publication.recovery.publication_id = Uuid::new_v4().to_string();
        check_metadata(&state, &options)?;
        Ok(KafkaTableWriter {
            sink: self.clone(),
            schema,
            options,
            state,
            producer: Some(producer),
            closed: false,
            uncertain: false,
        })
    }
}

pub struct KafkaTableWriter {
    sink: KafkaTableSink,
    schema: SchemaRef,
    options: KafkaSinkOptions,
    state: State,
    producer: Option<TransactionalProducer>,
    closed: bool,
    uncertain: bool,
}
impl KafkaTableWriter {
    pub fn is_closed(&self) -> bool {
        self.closed
    }
    fn ready(&self) -> Result<()> {
        if self.uncertain {
            return Err(error(
                ErrorKind::UnknownOutcome,
                "resolve the pending publication first",
            ));
        }
        if self.closed {
            return Err(error(ErrorKind::Invalid, "writer is closed"));
        }
        Ok(())
    }
    fn begin(&mut self) -> Result<()> {
        if self.producer.as_ref().unwrap().state() == TransactionState::Ready {
            self.producer.as_mut().unwrap().begin()?;
        }
        Ok(())
    }
    fn send(&mut self, topic: &str, messages: Vec<NewMessage>) -> Result<()> {
        let result = self.begin().and_then(|()| {
            self.producer
                .as_mut()
                .unwrap()
                .produce(topic, messages)
                .map(|_| ())
        });
        if result.is_err() {
            self.closed = true;
            let _ = self.producer.as_mut().unwrap().close();
        }
        result
    }
    fn accept(&mut self, receipt: KafkaPublicationReceipt) -> Result<KafkaPublicationReceipt> {
        self.uncertain = false;
        // Observing a marker establishes publication, but cannot restore a fenced or
        // pending native session. Such a writer closes; the caller may reopen it.
        self.closed = receipt.complete
            || self
                .producer
                .as_ref()
                .is_none_or(|p| p.state() != TransactionState::Ready);
        if self.closed {
            self.producer.take();
        }
        self.state.publication = receipt.clone();
        self.state.publication.revision = receipt
            .revision
            .checked_add(1)
            .ok_or_else(|| error(ErrorKind::Invalid, "revision overflow"))?;
        self.state.publication.recovery.publication_id = Uuid::new_v4().to_string();
        Ok(receipt)
    }
    fn publish(&mut self, complete: bool) -> Result<KafkaPublicationReceipt> {
        self.ready()?;
        if self.state.publication.revision == u64::MAX {
            return Err(error(ErrorKind::Invalid, "revision overflow"));
        }
        self.state.publication.complete = complete;
        let (state, marker) = check_metadata(&self.state, &self.options)?;
        let topic = self.sink.metadata_topic.clone();
        self.send(&topic, vec![record(b"state".to_vec(), state)])?;
        self.send(
            &topic,
            vec![record(
                marker_key(&self.state.publication.recovery).into_bytes(),
                marker,
            )],
        )?;
        match self.producer.as_mut().unwrap().commit() {
            Ok(()) => self.accept(self.state.publication.clone()),
            Err(e) => {
                self.uncertain = true;
                Err(error(
                    ErrorKind::UnknownOutcome,
                    format!("resolve publication before replay: {e}"),
                ))
            }
        }
    }
}
impl DataWriter for KafkaTableWriter {
    type BatchReceipt = KafkaBatchReceipt;
    type PublicationReceipt = KafkaPublicationReceipt;
    type RecoveryToken = KafkaRecoveryToken;
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }
    fn progress_unit(&self) -> &str {
        "rows"
    }
    fn position(&self) -> u64 {
        self.state.publication.progress
    }
    fn recovery_token(&self) -> KafkaRecoveryToken {
        self.state.publication.recovery.clone()
    }
    fn write_batch(
        &mut self,
        expected_position: u64,
        key: &str,
        batch: &RecordBatch,
    ) -> Result<KafkaBatchReceipt> {
        self.ready()?;
        if key.is_empty()
            || key.len() > 1024
            || batch.schema() != self.schema
            || batch.get_array_memory_size() > self.options.transaction.max_batch_bytes
            || batch.num_rows() > self.options.transaction.max_batch_messages
        {
            return Err(error(
                ErrorKind::Invalid,
                "invalid retry key, schema, or batch size",
            ));
        }
        validate_batch(batch)?;
        let messages = crate::write::batch_messages(
            batch,
            &ValueFormat::Json {
                schema: self.schema.clone(),
                flatten: true,
            },
            &MessageColumns::default(),
            Some(0),
        )
        .map_err(fs_error)?;
        let mut hash = Sha256::new();
        let mut size = 0usize;
        for message in &messages {
            let value = message.value.as_ref().unwrap();
            size = size
                .checked_add(value.len())
                .ok_or_else(|| error(ErrorKind::Invalid, "batch size overflow"))?;
            hash.update((value.len() as u64).to_be_bytes());
            hash.update(value);
        }
        if size > self.options.transaction.max_batch_bytes {
            return Err(error(
                ErrorKind::Invalid,
                "encoded batch exceeds max_batch_bytes",
            ));
        }
        let receipt = KafkaBatchReceipt {
            key: key.into(),
            start: expected_position,
            end: expected_position
                .checked_add(batch.num_rows() as u64)
                .ok_or_else(|| error(ErrorKind::Invalid, "position overflow"))?,
            sha256: format!("{:x}", hash.finalize()),
        };
        if let Some(previous) = self.state.batches.get(key) {
            return if previous == &receipt {
                Ok(previous.clone())
            } else {
                Err(error(
                    ErrorKind::Conflict,
                    "retry key was used for a different batch or position",
                ))
            };
        }
        if expected_position != self.position() {
            return Err(error(
                if expected_position > self.position() {
                    ErrorKind::Gap
                } else {
                    ErrorKind::Conflict
                },
                "expected position differs from accepted progress",
            ));
        }
        let mut candidate = self.state.clone();
        candidate.publication.progress = receipt.end;
        candidate.batches.insert(key.into(), receipt.clone());
        check_metadata(&candidate, &self.options)?;
        self.send(&self.sink.topic.clone(), messages)?;
        self.state = candidate;
        Ok(receipt)
    }
    fn flush(&mut self) -> Result<()> {
        self.ready()
    }
    fn commit(&mut self) -> Result<KafkaPublicationReceipt> {
        self.publish(false)
    }
    fn finish(&mut self) -> Result<KafkaPublicationReceipt> {
        self.publish(true)
    }
    fn abort(&mut self) -> Result<()> {
        if self.uncertain {
            return Err(error(
                ErrorKind::UnknownOutcome,
                "resolve publication before closing",
            ));
        }
        self.closed = true;
        if let Some(producer) = &mut self.producer {
            producer.close()?;
        }
        self.producer.take();
        Ok(())
    }
    fn resolve(&mut self, action: RecoveryAction) -> Result<KafkaPublicationReceipt> {
        if !self.uncertain {
            return Err(error(ErrorKind::Invalid, "no unresolved publication"));
        }
        if matches!(action, RecoveryAction::Retry)
            && self
                .producer
                .as_ref()
                .is_some_and(|p| p.state() == TransactionState::CommitPending)
        {
            self.producer.as_mut().unwrap().commit()?;
            return self.accept(self.state.publication.clone());
        }
        let receipt = self.sink.resolve(&self.recovery_token(), &self.options)?;
        if receipt != self.state.publication {
            return Err(error(
                ErrorKind::Corrupt,
                "publication marker differs from pending candidate",
            ));
        }
        self.accept(receipt)
    }
}
fn validate_state(state: &State) -> Result<()> {
    let token = &state.publication.recovery;
    if state.version != 1
        || Uuid::parse_str(&token.table_id).is_err()
        || Uuid::parse_str(&token.publication_id).is_err()
        || state.batches.iter().any(|(key, r)| {
            key != &r.key
                || key.is_empty()
                || key.len() > 1024
                || r.start > r.end
                || r.sha256.len() != 64
                || !r.sha256.bytes().all(|c| c.is_ascii_hexdigit())
        })
    {
        return Err(error(ErrorKind::Corrupt, "invalid sink state"));
    }
    let mut ranges = state.batches.values().collect::<Vec<_>>();
    ranges.sort_by_key(|r| (r.start, r.end));
    let mut end = 0;
    for receipt in ranges {
        if receipt.start != end {
            return Err(error(
                ErrorKind::Corrupt,
                "retry receipts do not cover committed progress",
            ));
        }
        end = receipt.end;
    }
    if end != state.publication.progress {
        return Err(error(
            ErrorKind::Corrupt,
            "retry receipts do not cover committed progress",
        ));
    }
    Ok(())
}
fn validate_options(options: &KafkaSinkOptions) -> Result<()> {
    if options.max_metadata_bytes == 0
        || options.max_metadata_scan_bytes < options.max_metadata_bytes
        || options.transaction.timeout.as_millis() == 0
        || options.transaction.timeout.as_millis() > i32::MAX as u128
        || options.transaction.max_batch_messages == 0
        || options.transaction.max_batch_bytes == 0
    {
        return Err(error(ErrorKind::Invalid, "invalid sink limits"));
    }
    Ok(())
}
fn validate_topic(backend: &RdKafkaBackend, topic: &str, metadata: bool) -> Result<()> {
    if backend.topic(topic).map_err(fs_error)?.partitions.len() != 1 {
        return Err(error(
            ErrorKind::NotSupported,
            "sink topics must have exactly one partition",
        ));
    }
    let config = backend.topic_config(topic).map_err(fs_error)?;
    if config.get("cleanup.policy").map(String::as_str)
        != Some(if metadata { "compact" } else { "delete" })
        || config.get("retention.ms").map(String::as_str) != Some("-1")
        || config.get("retention.bytes").map(String::as_str) != Some("-1")
    {
        return Err(error(ErrorKind::Invalid, "sink topics must disable time/size deletion; metadata must use compact and data must use delete"));
    }
    Ok(())
}
fn validate_schema(schema: &SchemaRef) -> Result<()> {
    let mut names = HashSet::new();
    if schema.fields().is_empty() {
        return Err(error(ErrorKind::Invalid, "schema must have fields"));
    }
    for field in schema.fields() {
        if !names.insert(field.name())
            || field.name().is_empty()
            || !matches!(
                field.data_type(),
                DataType::Boolean
                    | DataType::Int8
                    | DataType::Int16
                    | DataType::Int32
                    | DataType::Int64
                    | DataType::UInt8
                    | DataType::UInt16
                    | DataType::UInt32
                    | DataType::UInt64
                    | DataType::Float32
                    | DataType::Float64
                    | DataType::Utf8
                    | DataType::LargeUtf8
            )
        {
            return Err(error(ErrorKind::NotSupported, "sink fields must have distinct names and scalar boolean, integer, float, or string types"));
        }
    }
    Ok(())
}
fn validate_batch(batch: &RecordBatch) -> Result<()> {
    for (field, array) in batch.schema().fields().iter().zip(batch.columns()) {
        if !field.is_nullable() && array.null_count() != 0 {
            return Err(error(
                ErrorKind::Invalid,
                "nonnullable column contains nulls",
            ));
        }
        let finite = if let Some(a) = array.as_any().downcast_ref::<Float64Array>() {
            a.iter().flatten().all(f64::is_finite)
        } else if let Some(a) = array.as_any().downcast_ref::<Float32Array>() {
            a.iter().flatten().all(f32::is_finite)
        } else {
            true
        };
        if !finite {
            return Err(error(ErrorKind::Invalid, "JSON rows require finite floats"));
        }
    }
    Ok(())
}
fn check_metadata(state: &State, options: &KafkaSinkOptions) -> Result<(Vec<u8>, Vec<u8>)> {
    let encoded = serde_json::to_vec(state).map_err(invalid)?;
    let marker = serde_json::to_vec(&state.publication).map_err(invalid)?;
    if encoded.len() > options.max_metadata_bytes
        || marker.len() > options.max_metadata_bytes
        || encoded.len().saturating_add(5) > options.transaction.max_batch_bytes
        || marker
            .len()
            .saturating_add(marker_key(&state.publication.recovery).len())
            > options.transaction.max_batch_bytes
    {
        return Err(error(
            ErrorKind::Invalid,
            "durable metadata exceeds configured limits",
        ));
    }
    Ok((encoded, marker))
}
fn marker_key(token: &KafkaRecoveryToken) -> String {
    format!("commit/{}", token.publication_id)
}
fn record(key: Vec<u8>, value: Vec<u8>) -> NewMessage {
    NewMessage {
        key: Some(key),
        value: Some(value),
        partition: Some(0),
        ..Default::default()
    }
}
fn decode<T: for<'de> Deserialize<'de>>(value: &[u8]) -> Result<T> {
    serde_json::from_slice(value).map_err(|e| error(ErrorKind::Corrupt, e.to_string()))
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
fn fs_error(e: FsError) -> OperationError {
    error(
        match &e {
            FsError::NotFound(_) => ErrorKind::NotFound,
            FsError::PermissionDenied(_) => ErrorKind::PermissionDenied,
            FsError::InvalidArgument(_) => ErrorKind::Invalid,
            _ => ErrorKind::Unavailable,
        },
        e.to_string(),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::{
        array::{ArrayRef, Int64Array},
        datatypes::{Field, Schema},
    };
    use rdkafka::{
        admin::{AdminClient, AdminOptions, NewTopic, TopicReplication},
        client::DefaultClientContext,
        config::ClientConfig,
    };

    struct Topics {
        sink: KafkaTableSink,
        admin: AdminClient<DefaultClientContext>,
    }
    impl Topics {
        fn create() -> Option<Self> {
            let bootstrap = std::env::var("KAFKA_TEST_BOOTSTRAP").ok()?;
            let config = HashMap::from([("bootstrap.servers".into(), bootstrap.clone())]);
            let topic = format!("sink-data-{}", Uuid::new_v4());
            let metadata = format!("sink-metadata-{}", Uuid::new_v4());
            let admin: AdminClient<DefaultClientContext> = ClientConfig::new()
                .set("bootstrap.servers", bootstrap)
                .create()
                .unwrap();
            let topics = [
                NewTopic::new(&topic, 1, TopicReplication::Fixed(1))
                    .set("cleanup.policy", "delete")
                    .set("retention.ms", "-1")
                    .set("retention.bytes", "-1"),
                NewTopic::new(&metadata, 1, TopicReplication::Fixed(1))
                    .set("cleanup.policy", "compact")
                    .set("retention.ms", "-1")
                    .set("retention.bytes", "-1"),
            ];
            for result in
                futures_executor::block_on(admin.create_topics(&topics, &AdminOptions::new()))
                    .unwrap()
            {
                result.unwrap();
            }
            Some(Self {
                sink: KafkaTableSink::new(config, &topic, &metadata).unwrap(),
                admin,
            })
        }
    }
    impl Drop for Topics {
        fn drop(&mut self) {
            let _ = futures_executor::block_on(self.admin.delete_topics(
                &[&self.sink.topic, &self.sink.metadata_topic],
                &AdminOptions::new(),
            ));
        }
    }
    fn batch() -> RecordBatch {
        RecordBatch::try_from_iter([("id", Arc::new(Int64Array::from(vec![1, 2])) as ArrayRef)])
            .unwrap()
    }
    #[test]
    fn validates_schema_and_limits_before_broker_access() {
        let sink = KafkaTableSink::new(HashMap::new(), "data", "metadata").unwrap();
        assert!(KafkaTableSink::new(HashMap::new(), "same", "same").is_err());
        assert!(KafkaTableSink::new(
            HashMap::from([("transactional.id".into(), "custom".into())]),
            "a",
            "b"
        )
        .is_err());
        assert!(sink
            .open_writer(
                batch().schema(),
                WriteMode::Replace,
                KafkaSinkOptions::default()
            )
            .is_err());
        assert!(sink
            .open_writer(
                Arc::new(Schema::new(vec![Field::new(
                    "binary",
                    DataType::Binary,
                    true
                )])),
                WriteMode::Create,
                KafkaSinkOptions::default()
            )
            .is_err());
        let options = KafkaSinkOptions {
            max_metadata_bytes: 0,
            ..Default::default()
        };
        assert!(sink
            .open_writer(batch().schema(), WriteMode::Create, options)
            .is_err());
    }
    #[test]
    fn rejects_progress_not_backed_by_contiguous_retry_receipts() {
        let token = KafkaRecoveryToken {
            topic: "data".into(),
            metadata_topic: "meta".into(),
            table_id: Uuid::new_v4().to_string(),
            publication_id: Uuid::new_v4().to_string(),
        };
        let mut state = State {
            version: 1,
            schema: serde_json::Value::Null,
            publication: KafkaPublicationReceipt {
                recovery: token,
                revision: 0,
                progress: 2,
                complete: false,
            },
            batches: BTreeMap::from([(
                "batch".into(),
                KafkaBatchReceipt {
                    key: "batch".into(),
                    start: 0,
                    end: 2,
                    sha256: "a".repeat(64),
                },
            )]),
        };
        validate_state(&state).unwrap();
        state.publication.progress = 3;
        assert_eq!(
            validate_state(&state).unwrap_err().kind(),
            ErrorKind::Corrupt
        );
        state.publication.progress = 2;
        state.batches.get_mut("batch").unwrap().start = 1;
        assert_eq!(
            validate_state(&state).unwrap_err().kind(),
            ErrorKind::Corrupt
        );
        state.batches.get_mut("batch").unwrap().start = 0;
        state.batches.get_mut("batch").unwrap().sha256 = "not-a-digest".into();
        assert_eq!(
            validate_state(&state).unwrap_err().kind(),
            ErrorKind::Corrupt
        );
    }
    #[test]
    fn resolves_lost_publication_acknowledgement_without_replaying() {
        let Some(topics) = Topics::create() else {
            return;
        };
        let batch = batch();
        let mut writer = topics
            .sink
            .open_writer(
                batch.schema(),
                WriteMode::Create,
                KafkaSinkOptions::default(),
            )
            .unwrap();
        writer.write_batch(0, "one", &batch).unwrap();
        let token = writer.recovery_token();
        let receipt = writer.commit().unwrap();
        // Model losing the response after the broker has committed the candidate.
        writer.state.publication = receipt.clone();
        writer.uncertain = true;
        assert!(writer.write_batch(2, "two", &batch).is_err());
        assert!(writer.abort().is_err());
        assert_eq!(writer.recovery_token(), token);
        let resolved = writer.resolve(RecoveryAction::Observe).unwrap();
        assert_eq!(resolved, receipt);
        assert_eq!(writer.position(), 2);
        writer.write_batch(2, "two", &batch).unwrap();
        let completed = writer.finish().unwrap();
        assert_eq!(completed.progress, 4);
        assert!(completed.complete);
        assert!(writer.is_closed());
        let backend = topics
            .sink
            .backend(true, &KafkaSinkOptions::default())
            .unwrap();
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            let high = backend.watermarks(&topics.sink.topic, 0).unwrap().high;
            let count = backend
                .read(
                    &topics.sink.topic,
                    vec![PartitionRange {
                        partition: 0,
                        start: 0,
                        end: high,
                    }],
                )
                .unwrap()
                .collect::<std::result::Result<Vec<_>, _>>()
                .unwrap()
                .len();
            if count == 4 {
                break;
            }
            assert!(Instant::now() < deadline, "unexpected row count: {count}");
            std::thread::sleep(Duration::from_millis(25));
        }
        let reopened = topics
            .sink
            .resolve(&token, &KafkaSinkOptions::default())
            .unwrap();
        assert_eq!(reopened, receipt);
    }
    #[test]
    fn metadata_limit_rejects_before_appending_and_scan_limits_fail_closed() {
        let Some(topics) = Topics::create() else {
            return;
        };
        let batch = batch();
        let mut writer = topics
            .sink
            .open_writer(
                batch.schema(),
                WriteMode::Create,
                KafkaSinkOptions::default(),
            )
            .unwrap();
        writer.write_batch(0, "one", &batch).unwrap();
        let receipt = writer.commit().unwrap();
        let current_bytes = serde_json::to_vec(&writer.state).unwrap().len();
        writer.options.max_metadata_bytes = current_bytes;
        assert_eq!(
            writer.write_batch(2, "two", &batch).unwrap_err().kind(),
            ErrorKind::Invalid
        );
        assert_eq!(writer.position(), 2);
        writer.close().unwrap();
        let options = KafkaSinkOptions {
            max_metadata_bytes: 1,
            max_metadata_scan_bytes: 1,
            ..Default::default()
        };
        assert_eq!(
            topics
                .sink
                .resolve(&receipt.recovery, &options)
                .unwrap_err()
                .kind(),
            ErrorKind::Invalid
        );
        let mut writer = topics
            .sink
            .open_writer(
                batch.schema(),
                WriteMode::Append,
                KafkaSinkOptions::default(),
            )
            .unwrap();
        assert_eq!(writer.position(), 2);
        writer.write_batch(0, "one", &batch).unwrap();
        writer.abort().unwrap();
    }
}
