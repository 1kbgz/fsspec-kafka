use super::*;
use crate::{MessageStream, NewMessage, PartitionInfo, PartitionRange, TopicInfo, Watermarks};
use fsspec_rs::{
    FileInfo, FileSystem, FsError, FsFile, FsResult, IoCapabilities, MemoryFs, OpenMode,
    OpenOptions, WriteOptions, WriteResult,
};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Mutex,
};

#[derive(Default)]
struct State {
    messages: Vec<Message>,
    low: i64,
    high: i64,
    fail_poll: bool,
}
#[derive(Clone, Default)]
struct Broker(Arc<Mutex<State>>);
impl Broker {
    fn sample() -> Self {
        Self(Arc::new(Mutex::new(State {
            messages: vec![
                Message {
                    partition: 0,
                    offset: 0,
                    key: Some(vec![0, 255]),
                    value: Some(b"first".to_vec()),
                    timestamp_ms: Some(100),
                    headers: vec![
                        ("x".into(), None),
                        ("x".into(), Some(vec![])),
                        ("x".into(), Some(vec![255])),
                    ],
                },
                Message {
                    partition: 0,
                    offset: 2,
                    value: None,
                    ..Default::default()
                },
                Message {
                    partition: 0,
                    offset: 3,
                    value: Some(vec![]),
                    ..Default::default()
                },
            ],
            high: 4,
            ..Default::default()
        })))
    }
}
struct Live {
    state: Arc<Mutex<State>>,
    next: i64,
    partition: i32,
}
impl LiveMessages for Live {
    fn poll(&mut self, _: Duration) -> FsResult<Option<Message>> {
        let s = self.state.lock().unwrap();
        if s.fail_poll {
            return Err(FsError::Other("broker unavailable".into()));
        }
        let m = s
            .messages
            .iter()
            .find(|m| m.partition == self.partition && m.offset >= self.next && m.offset >= s.low)
            .cloned();
        if let Some(m) = &m {
            self.next = m.offset + 1;
        }
        Ok(m)
    }
}
impl KafkaBackend for Broker {
    fn list_topics(&self) -> FsResult<Vec<TopicInfo>> {
        Ok(vec![self.topic("topic")?])
    }
    fn topic(&self, topic: &str) -> FsResult<TopicInfo> {
        Ok(TopicInfo {
            name: topic.into(),
            partitions: (0..2)
                .map(|id| PartitionInfo {
                    id,
                    leader: 0,
                    replicas: vec![],
                    isr: vec![],
                })
                .collect(),
        })
    }
    fn watermarks(&self, _: &str, _: i32) -> FsResult<Watermarks> {
        let s = self.0.lock().unwrap();
        Ok(Watermarks {
            low: s.low,
            high: s.high,
        })
    }
    fn offset_for_time(&self, _: &str, _: i32, _: i64) -> FsResult<Option<i64>> {
        unreachable!()
    }
    fn topic_config(&self, _: &str) -> FsResult<BTreeMap<String, String>> {
        Ok(Default::default())
    }
    fn read(&self, _: &str, _: Vec<PartitionRange>) -> FsResult<MessageStream> {
        unreachable!()
    }
    fn follow(&self, _: &str, starts: Vec<MessageOffset>) -> FsResult<Box<dyn LiveMessages>> {
        assert_eq!(starts.len(), 1);
        Ok(Box::new(Live {
            state: self.0.clone(),
            next: starts[0].offset,
            partition: starts[0].partition,
        }))
    }
    fn produce(&self, _: &str, _: Vec<NewMessage>) -> FsResult<Vec<MessageOffset>> {
        unreachable!()
    }
    fn create_topic(&self, _: &str, _: i32, _: i32, _: &BTreeMap<String, String>) -> FsResult<()> {
        unreachable!()
    }
    fn delete_topic(&self, _: &str) -> FsResult<()> {
        unreachable!()
    }
}
#[derive(Clone, Copy)]
enum Fault {
    DenyPart,
    DenyCandidate,
    DelayManifest,
    LostAck,
}
#[derive(Default)]
struct FaultFs {
    inner: MemoryFs,
    fault: Mutex<Option<Fault>>,
    delayed: Mutex<Vec<(String, Vec<u8>)>>,
    probed_segments: Mutex<BTreeSet<String>>,
}
impl FaultFs {
    fn inject(&self, f: Fault) {
        *self.fault.lock().unwrap() = Some(f);
    }
    fn deliver(&self) -> Vec<Result<WriteResult>> {
        self.delayed
            .lock()
            .unwrap()
            .drain(..)
            .map(|(p, b)| {
                self.inner.write(
                    &p,
                    &b,
                    WriteOptions {
                        condition: Some(fsspec_rs::Condition::Missing),
                    },
                )
            })
            .collect()
    }
}
impl FileSystem for FaultFs {
    fn protocol(&self) -> &[&str] {
        &["fault"]
    }
    fn io_capabilities(&self) -> IoCapabilities {
        self.inner.io_capabilities()
    }
    fn ls(&self, _: &str, _: bool) -> FsResult<Vec<FileInfo>> {
        panic!("ingestion must not list destination directories")
    }
    fn info(&self, p: &str) -> FsResult<FileInfo> {
        self.inner.info(p)
    }
    fn open(&self, p: &str, m: OpenMode, o: Option<OpenOptions>) -> FsResult<Box<dyn FsFile>> {
        if let Some((_, path)) = p.split_once("/segments/") {
            self.probed_segments
                .lock()
                .unwrap()
                .insert(path.split('/').next().unwrap().into());
        }
        self.inner.open(p, m, o)
    }
    fn mkdir(&self, p: &str, b: bool) -> FsResult<()> {
        self.inner.mkdir(p, b)
    }
    fn rmdir(&self, p: &str) -> FsResult<()> {
        self.inner.rmdir(p)
    }
    fn rm_file(&self, p: &str) -> FsResult<()> {
        self.inner.rm_file(p)
    }
    fn cp_file(&self, a: &str, b: &str) -> FsResult<()> {
        self.inner.cp_file(a, b)
    }
    fn write(&self, p: &str, b: &[u8], o: WriteOptions) -> Result<WriteResult> {
        let fault = {
            let mut f = self.fault.lock().unwrap();
            if f.is_some_and(|f| match f {
                Fault::DenyPart => p.ends_with(".parquet"),
                Fault::DenyCandidate => p.ends_with("candidate"),
                _ => p.ends_with("manifest.json"),
            }) {
                f.take()
            } else {
                None
            }
        };
        match fault {
            Some(Fault::DenyPart | Fault::DenyCandidate) => {
                Err(error(ErrorKind::PermissionDenied, "injected"))
            }
            Some(Fault::DelayManifest) => {
                self.delayed.lock().unwrap().push((p.into(), b.into()));
                Err(error(ErrorKind::Timeout, "delayed"))
            }
            Some(Fault::LostAck) => {
                self.inner.write(p, b, o)?;
                Err(error(ErrorKind::Timeout, "lost acknowledgement"))
            }
            None => self.inner.write(p, b, o),
        }
    }
}
fn options() -> IngestOptions {
    let mut o = IngestOptions::new("cluster/topic-incarnation", "topic", 0);
    o.batch_size = 2;
    o
}
fn open(b: &Broker, fs: Arc<FaultFs>) -> PartitionIngestor {
    PartitionIngestor::open(Arc::new(b.clone()), fs, "/table", options()).unwrap()
}
fn snapshot(fs: Arc<FaultFs>) -> Snapshot {
    ManifestReader::new(fs, "/table", Default::default())
        .unwrap()
        .read(Selection::Latest)
        .unwrap()
}
fn rows(fs: Arc<FaultFs>) -> RecordBatch {
    let s = snapshot(fs);
    let mut batches = vec![];
    for n in 0..s.manifest().parts.len() {
        batches.extend(
            DEFAULT_REGISTRY
                .get("parquet")
                .unwrap()
                .decode(&s.read_part(n).unwrap(), None)
                .unwrap()
                .batches,
        );
    }
    arrow::compute::concat_batches(&Arc::new(s.manifest().schema.clone()), batches.iter()).unwrap()
}
fn offsets(batch: &RecordBatch) -> Vec<i64> {
    batch
        .column_by_name("offset")
        .unwrap()
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap()
        .values()
        .to_vec()
}
fn assert_kind<T>(r: Result<T>, kind: ErrorKind) {
    match r {
        Err(e) => assert_eq!(e.kind(), kind, "{e}"),
        Ok(_) => panic!("expected {kind:?}"),
    }
}

#[test]
fn archive_and_restart_preserve_envelope_without_duplicate_rows() {
    let broker = Broker::sample();
    let fs = Arc::new(FaultFs::default());
    let mut first = open(&broker, fs.clone());
    let receipt = first.poll(Duration::ZERO).unwrap().unwrap();
    assert_eq!((receipt.next_offset, receipt.publication.progress), (3, 2));
    first.close().unwrap();
    assert!(!snapshot(fs.clone()).manifest().complete);
    let mut next = open(&broker, fs.clone());
    assert_eq!(next.next_offset(), 3);
    assert_eq!(next.poll(Duration::ZERO).unwrap().unwrap().next_offset, 4);
    assert!(next.poll(Duration::ZERO).unwrap().is_none());
    assert_eq!(snapshot(fs.clone()).manifest().generation, 2);
    let b = rows(fs.clone());
    assert_eq!(offsets(&b), vec![0, 2, 3]);
    let values = b
        .column_by_name("value")
        .unwrap()
        .as_any()
        .downcast_ref::<BinaryArray>()
        .unwrap();
    assert_eq!(values.value(0), b"first");
    assert!(values.is_null(1));
    assert_eq!(values.value(2), b"");
    assert!(!values.is_null(2));
    let headers = b
        .column_by_name("headers_json")
        .unwrap()
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    let decoded: Vec<(String, Option<Vec<u8>>)> = serde_json::from_str(headers.value(0)).unwrap();
    assert_eq!(decoded, broker.0.lock().unwrap().messages[0].headers);
    next.finish().unwrap();
    assert!(next.is_closed());
    assert!(snapshot(fs.clone()).manifest().complete);
    assert_kind(
        PartitionIngestor::open(Arc::new(broker), fs, "/table", options()),
        ErrorKind::Conflict,
    );
}
#[test]
fn crashes_before_parts_or_manifest_do_not_advance_progress() {
    for fault in [Fault::DenyPart, Fault::DenyCandidate] {
        let broker = Broker::sample();
        let fs = Arc::new(FaultFs::default());
        let mut worker = open(&broker, fs.clone());
        fs.inject(fault);
        assert!(worker.poll(Duration::ZERO).is_err());
        assert_eq!(worker.next_offset(), 0);
        drop(worker);
        let mut worker = open(&broker, fs.clone());
        worker.poll(Duration::ZERO).unwrap();
        worker.poll(Duration::ZERO).unwrap();
        assert_eq!(offsets(&rows(fs)), vec![0, 2, 3]);
    }
}
#[test]
fn lost_acknowledgement_and_crash_after_publication_resume_committed_offset() {
    let broker = Broker::sample();
    let fs = Arc::new(FaultFs::default());
    let mut worker = open(&broker, fs.clone());
    fs.inject(Fault::LostAck);
    assert_eq!(worker.poll(Duration::ZERO).unwrap().unwrap().next_offset, 3);
    drop(worker);
    let mut worker = open(&broker, fs.clone());
    assert_eq!(worker.next_offset(), 3);
    worker.poll(Duration::ZERO).unwrap();
    assert_eq!(offsets(&rows(fs)), vec![0, 2, 3]);
}
#[test]
fn unknown_publication_blocks_reads_and_resolves_only_the_original_attempt() {
    for retry in [false, true] {
        let broker = Broker::sample();
        let fs = Arc::new(FaultFs::default());
        let mut worker = open(&broker, fs.clone());
        fs.inject(Fault::DelayManifest);
        let token = worker.recovery_token();
        assert_kind(worker.poll(Duration::ZERO), ErrorKind::UnknownOutcome);
        assert_eq!(worker.next_offset(), 0);
        assert_eq!(worker.recovery_token(), token);
        assert_kind(worker.poll(Duration::ZERO), ErrorKind::UnknownOutcome);
        assert_kind(
            worker.resolve(RecoveryAction::Observe),
            ErrorKind::UnknownOutcome,
        );
        if !retry {
            assert!(fs.deliver().remove(0).is_ok());
        }
        assert_eq!(
            worker
                .resolve(if retry {
                    RecoveryAction::Retry
                } else {
                    RecoveryAction::Observe
                })
                .unwrap()
                .next_offset,
            3
        );
        worker.poll(Duration::ZERO).unwrap();
        assert_eq!(offsets(&rows(fs.clone())), vec![0, 2, 3]);
        if retry {
            assert!(fs.deliver().remove(0).is_err());
        }
    }
}
#[test]
fn delayed_writer_and_competing_restart_cannot_publish_duplicate_rows() {
    for old_wins in [false, true] {
        let broker = Broker::sample();
        let fs = Arc::new(FaultFs::default());
        let mut old = open(&broker, fs.clone());
        fs.inject(Fault::DelayManifest);
        assert!(old.poll(Duration::ZERO).is_err());
        drop(old);
        let mut restarted = open(&broker, fs.clone());
        if old_wins {
            assert!(fs.deliver().remove(0).is_ok());
            assert_kind(restarted.poll(Duration::ZERO), ErrorKind::Conflict);
            restarted = open(&broker, fs.clone());
        } else {
            restarted.poll(Duration::ZERO).unwrap();
            assert!(fs.deliver().remove(0).is_err());
        }
        restarted.poll(Duration::ZERO).unwrap();
        assert_eq!(offsets(&rows(fs)), vec![0, 2, 3]);
    }
}
#[test]
fn retention_identity_and_checkpoint_corruption_fail_closed() {
    let broker = Broker::sample();
    let fs = Arc::new(FaultFs::default());
    let mut worker = open(&broker, fs.clone());
    worker.poll(Duration::ZERO).unwrap();
    broker.0.lock().unwrap().low = 4;
    assert_kind(worker.poll(Duration::ZERO), ErrorKind::Gap);
    assert_kind(
        PartitionIngestor::open(Arc::new(broker.clone()), fs.clone(), "/table", options()),
        ErrorKind::Gap,
    );
    broker.0.lock().unwrap().low = 0;
    broker.0.lock().unwrap().high = 2;
    assert_kind(
        PartitionIngestor::open(Arc::new(broker.clone()), fs.clone(), "/table", options()),
        ErrorKind::Conflict,
    );
    broker.0.lock().unwrap().high = 4;
    for changed in [0, 1, 2, 3] {
        let mut o = options();
        match changed {
            0 => o.source_id = "other".into(),
            1 => o.topic = "other".into(),
            2 => o.partition = 1,
            _ => o.start_offset = Some(2),
        };
        assert_kind(
            PartitionIngestor::open(Arc::new(broker.clone()), fs.clone(), "/table", o),
            ErrorKind::Conflict,
        );
    }
    let part = snapshot(fs.clone())
        .manifest()
        .parts
        .last()
        .unwrap()
        .key
        .clone();
    fs.inner
        .pipe_file(&format!("/table/{part}"), b"corrupt")
        .unwrap();
    assert_kind(
        PartitionIngestor::open(Arc::new(broker), fs, "/table", options()),
        ErrorKind::Corrupt,
    );
}
#[test]
fn byte_limits_keep_consumed_lookahead_for_next_commit_or_restart() {
    let broker = Broker::sample();
    let fs = Arc::new(FaultFs::default());
    let mut o = options();
    o.max_batch_bytes = 100;
    let mut worker =
        PartitionIngestor::open(Arc::new(broker.clone()), fs.clone(), "/table", o).unwrap();
    assert_eq!(worker.poll(Duration::ZERO).unwrap().unwrap().next_offset, 1);
    assert_eq!(worker.poll(Duration::ZERO).unwrap().unwrap().next_offset, 3);
    drop(worker);
    let mut worker = open(&broker, fs.clone());
    worker.poll(Duration::ZERO).unwrap();
    assert_eq!(offsets(&rows(fs)), vec![0, 2, 3]);
    let fs = Arc::new(FaultFs::default());
    let mut o = options();
    o.max_batch_bytes = 1;
    let mut worker = PartitionIngestor::open(Arc::new(broker), fs, "/table", o).unwrap();
    assert_kind(worker.poll(Duration::ZERO), ErrorKind::Invalid);
    assert_eq!(worker.next_offset(), 0);
}
#[test]
fn idle_finish_and_broker_failures_keep_completion_explicit() {
    let broker = Broker::default();
    let fs = Arc::new(FaultFs::default());
    let mut worker = open(&broker, fs.clone());
    assert!(worker.poll(Duration::ZERO).unwrap().is_none());
    let done = worker.finish().unwrap();
    assert_eq!((done.next_offset, done.publication.num_rows), (0, 0));
    assert!(done.publication.complete);
    let broker = Broker::sample();
    broker.0.lock().unwrap().fail_poll = true;
    let mut worker = open(&broker, Arc::new(FaultFs::default()));
    assert!(worker.poll(Duration::ZERO).is_err());
    assert_eq!(worker.next_offset(), 0);
    assert!(worker.poll(Duration::ZERO).is_err());
    worker.close().unwrap();
    assert!(worker.is_closed());
}

#[test]
fn opening_persists_initial_offset_before_consumption() {
    let broker = Broker::sample();
    let fs = Arc::new(FaultFs::default());
    let worker = open(&broker, fs.clone());
    assert_eq!(snapshot(fs.clone()).manifest().num_rows, 0);
    drop(worker);
    broker.0.lock().unwrap().low = 2;
    assert_kind(
        PartitionIngestor::open(Arc::new(broker), fs, "/table", options()),
        ErrorKind::Gap,
    );
}

#[test]
fn external_replacement_cannot_reset_an_ingestion_checkpoint() {
    let broker = Broker::sample();
    let fs = Arc::new(FaultFs::default());
    let mut worker = open(&broker, fs.clone());
    worker.poll(Duration::ZERO).unwrap();
    drop(worker);
    let mut sink = options().sink;
    sink.partition_values = snapshot(fs.clone()).manifest().partition_values.clone();
    let mut replacement =
        FileDataSink::open(fs.clone(), "/table", WriteMode::Replace, schema(), sink).unwrap();
    replacement.commit().unwrap();
    assert_kind(
        PartitionIngestor::open(Arc::new(broker), fs, "/table", options()),
        ErrorKind::Conflict,
    );
}

#[test]
fn rollover_preserves_a_checkpoint_after_an_uncertain_last_batch() {
    let broker = Broker::sample();
    let fs = Arc::new(FaultFs::default());
    let mut opts = options();
    opts.batch_size = 1;
    opts.batches_per_segment = Some(1);
    let mut worker =
        PartitionIngestor::open(Arc::new(broker.clone()), fs.clone(), "/table", opts).unwrap();
    fs.inject(Fault::DelayManifest);
    assert!(worker.poll(Duration::ZERO).is_err());
    assert_eq!(worker.next_offset(), 0);
    assert!(fs.deliver()[0].is_ok());
    let sealed = worker.resolve(RecoveryAction::Observe).unwrap();
    assert_eq!((sealed.segment, sealed.next_offset), (Some(0), 1));
    assert!(sealed.publication.complete);
    assert!(!worker.is_closed());

    let mut changed = options();
    changed
        .sink
        .partition_values
        .insert("site".into(), "another".into());
    assert_kind(
        PartitionIngestor::open(Arc::new(broker.clone()), fs.clone(), "/table", changed),
        ErrorKind::Conflict,
    );
    let mut reopen = options();
    reopen.batch_size = 1;
    let mut rival =
        PartitionIngestor::open(Arc::new(broker.clone()), fs.clone(), "/table", reopen).unwrap();
    fs.inject(Fault::DelayManifest);
    assert!(worker.poll(Duration::ZERO).is_err());
    let next = rival.poll(Duration::ZERO).unwrap().unwrap();
    assert_eq!((next.segment, next.next_offset), (Some(1), 3));
    assert!(fs.deliver()[0].is_err());
    assert_kind(worker.resolve(RecoveryAction::Observe), ErrorKind::Conflict);
    drop(rival);
    let mut resumed = open(&broker, fs.clone());
    assert_eq!(resumed.next_offset(), 3);
    assert_eq!(
        resumed.poll(Duration::ZERO).unwrap().unwrap().segment,
        Some(2)
    );
    let end = resumed.finish().unwrap();
    assert_eq!(
        (end.segment, end.next_offset, end.publication.progress),
        (Some(3), 4, 0)
    );
    assert_kind(
        PartitionIngestor::open(Arc::new(broker), fs, "/table", options()),
        ErrorKind::Conflict,
    );
}

#[test]
fn receipt_failure_in_one_table_and_bounded_restart_across_many_segments() {
    let broker = Broker::default();
    let count = 70;
    {
        let mut state = broker.0.lock().unwrap();
        state.high = count;
        state.messages = (0..count)
            .map(|offset| Message {
                offset,
                partition: 0,
                ..Default::default()
            })
            .collect();
    }
    let fs = Arc::new(FaultFs::default());
    let mut opts = options();
    opts.batch_size = 1;
    opts.sink.max_history_reads = 12;
    let mut single = PartitionIngestor::open(
        Arc::new(broker.clone()),
        fs.clone(),
        "/legacy",
        opts.clone(),
    )
    .unwrap();
    for _ in 0..12 {
        single.poll(Duration::ZERO).unwrap().unwrap();
    }
    assert_kind(single.poll(Duration::ZERO), ErrorKind::Timeout);
    opts.batches_per_segment = Some(3);
    let mut archive = PartitionIngestor::open(
        Arc::new(broker.clone()),
        fs.clone(),
        "/segmented",
        opts.clone(),
    )
    .unwrap();
    for next in 1..=count {
        if next % 7 == 0 {
            drop(archive);
            archive = PartitionIngestor::open(
                Arc::new(broker.clone()),
                fs.clone(),
                "/segmented",
                opts.clone(),
            )
            .unwrap();
        }
        let receipt = archive.poll(Duration::ZERO).unwrap().unwrap();
        assert_eq!(receipt.next_offset, next);
        assert_eq!(receipt.segment, Some((next as u64 - 1) / 3));
    }
    fs.probed_segments.lock().unwrap().clear();
    let tail = PartitionIngestor::open(
        Arc::new(broker.clone()),
        fs.clone(),
        "/segmented",
        opts.clone(),
    )
    .unwrap();
    assert_eq!(tail.next_offset(), count);
    // 24 retained segments: 1, 2, 4, 8, 16, 32 and a binary search of the last interval.
    let probes = fs.probed_segments.lock().unwrap().len();
    assert!((1..=10).contains(&probes), "{probes} segment paths opened");
    opts.batches_per_segment = Some(4);
    assert_kind(
        PartitionIngestor::open(Arc::new(broker), fs, "/segmented", opts),
        ErrorKind::Conflict,
    );
}

#[test]
fn decoded_archive_resumes_from_message_offsets_after_a_lost_ack() {
    use crate::{ValueCodecOptions, DEFAULT_VALUE_FORMATS};
    use arrow::array::UInt64Array;

    let broker = Broker::sample();
    let fs = Arc::new(FaultFs::default());
    let value_schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    let settings = ValueCodecOptions {
        schema: Some(value_schema.clone()),
        ..Default::default()
    };
    let format = DEFAULT_VALUE_FORMATS.configure("arrow", &settings).unwrap();
    let records =
        RecordBatch::try_new(value_schema, vec![Arc::new(Int64Array::from(vec![5, 8]))]).unwrap();
    let encoded = format.codec().encode(&records, 1024 * 1024).unwrap();
    assert_eq!(encoded.len(), 1);
    broker.0.lock().unwrap().messages[0]
        .value
        .clone_from(&encoded[0].value);
    let mut limited = options();
    limited.value_format = Some(format.clone());
    limited.sink.parts.target_part_bytes = 32 * 1024;
    limited.sink.parts.memory_limit = 64 * 1024;
    broker.0.lock().unwrap().messages[0]
        .headers
        .push(("large".into(), Some(vec![1; 40 * 1024])));
    let mut limited =
        PartitionIngestor::open(Arc::new(broker.clone()), fs.clone(), "/limited", limited).unwrap();
    let err = limited.poll(Duration::ZERO).unwrap_err();
    assert!(err.to_string().contains("repeated Kafka headers"), "{err}");
    assert_eq!(limited.next_offset(), 0);
    broker.0.lock().unwrap().messages[0].headers.pop();
    let start = |format| {
        let mut options = options();
        options.batch_size = 1;
        options.value_format = format;
        PartitionIngestor::open(Arc::new(broker.clone()), fs.clone(), "/table", options)
    };
    let mut first = start(Some(format.clone())).unwrap();
    fs.inject(Fault::DelayManifest);
    assert_kind(first.poll(Duration::ZERO), ErrorKind::UnknownOutcome);
    drop(first);
    fs.deliver().remove(0).unwrap();
    assert_kind(start(None), ErrorKind::Conflict);
    let mut changed = settings.clone();
    changed
        .options
        .insert("max_rows_per_message".into(), 512.into());
    assert_kind(
        start(Some(
            DEFAULT_VALUE_FORMATS.configure("arrow", &changed).unwrap(),
        )),
        ErrorKind::Conflict,
    );

    let mut resumed = start(Some(
        DEFAULT_VALUE_FORMATS.configure("arrow", &settings).unwrap(),
    ))
    .unwrap();
    assert_eq!(resumed.next_offset(), 1);
    let receipt = resumed.poll(Duration::ZERO).unwrap().unwrap();
    assert_eq!((receipt.next_offset, receipt.publication.num_rows), (3, 3));
    let batch = rows(fs.clone());
    assert_eq!(offsets(&batch), vec![0, 0, 2]);
    let partitions = batch
        .column_by_name("partition")
        .unwrap()
        .as_any()
        .downcast_ref::<Int32Array>()
        .unwrap();
    assert_eq!(partitions.values().as_ref(), &[0, 0, 0]);
    let ordinal = batch
        .column_by_name("value_row")
        .unwrap()
        .as_any()
        .downcast_ref::<UInt64Array>()
        .unwrap();
    assert_eq!(ordinal.iter().collect::<Vec<_>>(), [Some(0), Some(1), None]);
    // The final message is malformed IPC. No checkpoint may cover it.
    assert!(resumed.poll(Duration::ZERO).is_err());
    assert_eq!(start(Some(format)).unwrap().next_offset(), 3);
    assert_eq!(rows(fs).num_rows(), 3);
}
