//! Discovery and reads against a live broker. Set `KAFKA_TEST_BOOTSTRAP` (see `ci/docker-compose.yml`).

use std::collections::{BTreeMap, HashMap};
use std::io::{Read, Write};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use arrow::array::{Array, AsArray, RecordBatch};
use arrow::datatypes::{DataType, Field, Int32Type, Int64Type, Schema, TimestampMillisecondType};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use fsspec_data::DataFormat;
use fsspec_kafka::{
    KafkaBackend, KafkaFs, KafkaFsOptions, KafkaView, MessageColumns, MessageOffset, MessageTail,
    NewMessage, RdKafkaBackend, StreamStart, TimeLevel, ValueFormat,
};
use fsspec_rs::{FileSystem, FsError, OpenMode};
use rdkafka::admin::{AdminClient, AdminOptions, NewTopic, TopicReplication};
use rdkafka::client::DefaultClientContext;
use rdkafka::config::ClientConfig;
use rdkafka::consumer::{BaseConsumer, Consumer};
use rdkafka::message::{Header, OwnedHeaders};
use rdkafka::producer::{BaseProducer, BaseRecord, Producer};
use rdkafka::{Offset, TopicPartitionList};

const TIMEOUT: Duration = Duration::from_secs(10);

struct Topic {
    name: String,
    admin: AdminClient<DefaultClientContext>,
    producer: BaseProducer,
}

impl Topic {
    /// Creates a uniquely named topic and writes `messages` records to partition 0.
    fn create(bootstrap: &str, partitions: i32, messages: usize) -> Self {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let name = format!(
            "fsspec-kafka-test-{nanos}-{}",
            NEXT.fetch_add(1, Ordering::Relaxed)
        );
        let mut config = ClientConfig::new();
        config.set("bootstrap.servers", bootstrap);
        let admin: AdminClient<DefaultClientContext> = config.create().unwrap();
        let created = futures_executor::block_on(admin.create_topics(
            &[NewTopic::new(&name, partitions, TopicReplication::Fixed(1))],
            &AdminOptions::new(),
        ))
        .unwrap();
        created.into_iter().for_each(|result| {
            result.unwrap();
        });
        let topic = Self {
            name,
            admin,
            producer: config.create().unwrap(),
        };
        topic.produce(0, messages);
        topic
    }

    /// Writes `messages` records with key `key`, header `source=test`, and JSON values.
    fn produce(&self, partition: i32, messages: usize) {
        for index in 0..messages {
            let payload = format!("{{\"index\": {index}}}");
            self.producer
                .send(
                    BaseRecord::to(&self.name)
                        .partition(partition)
                        .key("key")
                        .headers(OwnedHeaders::new().insert(Header {
                            key: "source",
                            value: Some("test"),
                        }))
                        .payload(&payload),
                )
                .unwrap();
        }
        self.producer.flush(TIMEOUT).unwrap();
    }
}

impl Drop for Topic {
    fn drop(&mut self) {
        let _ = futures_executor::block_on(
            self.admin
                .delete_topics(&[self.name.as_str()], &AdminOptions::new()),
        );
    }
}

fn bootstrap() -> Option<String> {
    std::env::var("KAFKA_TEST_BOOTSTRAP").ok()
}

fn filesystem(bootstrap: &str) -> KafkaFs<RdKafkaBackend> {
    view_filesystem(bootstrap, KafkaView::Offset)
}

fn view_filesystem(bootstrap: &str, view: KafkaView) -> KafkaFs<RdKafkaBackend> {
    let config = HashMap::from([("bootstrap.servers".to_string(), bootstrap.to_string())]);
    KafkaFs::new(
        RdKafkaBackend::new(&config, TIMEOUT).unwrap(),
        KafkaFsOptions {
            view,
            time_bucket: TimeLevel::Second,
            window_size: 10,
            list_format: DataFormat::Arrow,
            batch_size: 4,
            ..KafkaFsOptions::default()
        },
    )
    .unwrap()
}

fn names(entries: Vec<fsspec_rs::FileInfo>) -> Vec<String> {
    entries.into_iter().map(|entry| entry.name).collect()
}

#[test]
fn lists_topics_partitions_and_windows() {
    let Some(bootstrap) = bootstrap() else { return };
    let topic = Topic::create(&bootstrap, 2, 25);
    let fs = filesystem(&bootstrap);
    let name = &topic.name;

    assert!(names(fs.ls("", true).unwrap()).contains(name));
    assert_eq!(
        names(fs.ls(name, true).unwrap()),
        [format!("{name}/0"), format!("{name}/1")]
    );
    assert_eq!(
        names(fs.ls(&format!("kafka://{name}/0"), true).unwrap()),
        [
            format!("{name}/0/0-9.arrow"),
            format!("{name}/0/10-19.arrow"),
            format!("{name}/0/20-.arrow"),
        ]
    );
    assert!(fs.ls(&format!("{name}/1"), true).unwrap().is_empty());

    let head = fs.info(&format!("{name}/0/20-.parquet")).unwrap();
    assert_eq!(head.extra["end"], "24");
    let partition = fs.info(&format!("{name}/0")).unwrap();
    assert_eq!(partition.extra["high"], "25");
}

#[test]
fn reads_topic_and_partition_metadata() {
    let Some(bootstrap) = bootstrap() else { return };
    let topic = Topic::create(&bootstrap, 1, 3);
    let fs = filesystem(&bootstrap);
    let metadata = fs.metadata(&topic.name).unwrap();

    assert!(metadata["config"]["cleanup.policy"].is_string());
    assert_eq!(metadata["partitions"][0]["high"], 3);
    assert_eq!(
        fs.metadata(&format!("{}/0", topic.name)).unwrap(),
        metadata["partitions"][0]
    );
}

#[test]
fn missing_topics_are_not_found_and_not_created() {
    let Some(bootstrap) = bootstrap() else { return };
    let fs = filesystem(&bootstrap);
    let name = "fsspec-kafka-test-missing";

    assert!(matches!(fs.info(name), Err(FsError::NotFound(_))));
    assert!(matches!(
        fs.ls(&format!("{name}/0"), true),
        Err(FsError::NotFound(_))
    ));
    assert!(!names(fs.ls("", true).unwrap()).contains(&name.to_string()));
}

#[test]
fn finds_offsets_by_time() {
    let Some(bootstrap) = bootstrap() else { return };
    let topic = Topic::create(&bootstrap, 1, 5);
    let fs = filesystem(&bootstrap);
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64;

    let backend = fs.backend();
    assert_eq!(
        backend
            .offset_for_time(&topic.name, 0, now - 3_600_000)
            .unwrap(),
        Some(0)
    );
    assert_eq!(
        backend
            .offset_for_time(&topic.name, 0, now + 3_600_000)
            .unwrap(),
        None
    );
}

#[test]
fn reads_time_buckets() {
    let Some(bootstrap) = bootstrap() else { return };
    let topic = Topic::create(&bootstrap, 1, 0);
    // Start on a minute boundary so all five messages fall in the same minute.
    let start = (SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64
        - 3_600_000)
        / 60_000
        * 60_000;
    for index in 0..5 {
        topic
            .producer
            .send(
                BaseRecord::<(), _>::to(&topic.name)
                    .partition(0)
                    .timestamp(start + index * 1_000)
                    .payload("x"),
            )
            .unwrap();
    }
    topic.producer.flush(TIMEOUT).unwrap();
    let fs = view_filesystem(&bootstrap, KafkaView::Time);
    let path = |ms: i64, pattern: &str| {
        let time = chrono::DateTime::from_timestamp_millis(ms).unwrap();
        format!("{}/{}", topic.name, time.format(pattern))
    };

    assert!(names(fs.ls(&path(start, "%Y/%m/%d/%H/%M"), true).unwrap())
        .contains(&path(start, "%Y/%m/%d/%H/%M/%S.arrow")));
    assert_eq!(
        column_i64(
            &read_parquet(&fs, &path(start + 2_000, "%Y/%m/%d/%H/%M/%S.parquet")),
            "offset"
        ),
        [2]
    );
    assert_eq!(
        column_i64(&read_parquet(&fs, &path(start, "%Y.parquet")), "offset"),
        [0, 1, 2, 3, 4]
    );
    assert!(read_parquet(&fs, &path(start + 60_000, "%Y/%m/%d/%H/%M.parquet")).is_empty());
}

fn read_parquet(fs: &KafkaFs<RdKafkaBackend>, path: &str) -> Vec<RecordBatch> {
    let mut data = Vec::new();
    fs.open(path, OpenMode::Read, None)
        .unwrap()
        .read_to_end(&mut data)
        .unwrap();
    ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(data))
        .unwrap()
        .build()
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap()
}

fn column_i64(batches: &[RecordBatch], name: &str) -> Vec<i64> {
    batches
        .iter()
        .flat_map(|b| {
            b.column_by_name(name)
                .unwrap()
                .as_primitive::<Int64Type>()
                .values()
                .to_vec()
        })
        .collect()
}

#[test]
fn reads_window_messages_as_parquet() {
    let Some(bootstrap) = bootstrap() else { return };
    let topic = Topic::create(&bootstrap, 1, 25);
    let fs = filesystem(&bootstrap);

    let batches = read_parquet(&fs, &format!("{}/0/10-19.parquet", topic.name));

    assert_eq!(column_i64(&batches, "offset"), (10..20).collect::<Vec<_>>());
    let batch = &batches[0];
    assert_eq!(
        batch
            .column_by_name("key")
            .unwrap()
            .as_binary::<i32>()
            .value(0),
        b"key"
    );
    assert_eq!(
        batch
            .column_by_name("value")
            .unwrap()
            .as_binary::<i32>()
            .value(0),
        br#"{"index": 10}"#
    );
    let headers = batch.column_by_name("headers").unwrap().as_map();
    assert_eq!(headers.keys().as_string::<i32>().value(0), "source");
    assert_eq!(headers.values().as_binary::<i32>().value(0), b"test");

    // Reads assign partitions without joining or creating a consumer group.
    let consumer: BaseConsumer = ClientConfig::new()
        .set("bootstrap.servers", &bootstrap)
        .create()
        .unwrap();
    let groups = consumer
        .fetch_group_list(Some("fsspec-kafka"), TIMEOUT)
        .unwrap();
    assert!(groups.groups().is_empty());
}

#[test]
fn topic_snapshot_reads_all_partitions() {
    let Some(bootstrap) = bootstrap() else { return };
    let topic = Topic::create(&bootstrap, 2, 3);
    topic.produce(1, 4);
    let fs = filesystem(&bootstrap);

    let batches = read_parquet(&fs, &format!("{}.parquet", topic.name));

    let mut rows = batches
        .iter()
        .flat_map(|b| {
            let partitions = b
                .column_by_name("partition")
                .unwrap()
                .as_primitive::<arrow::datatypes::Int32Type>();
            let offsets = b
                .column_by_name("offset")
                .unwrap()
                .as_primitive::<Int64Type>();
            (0..b.num_rows())
                .map(|i| (partitions.value(i), offsets.value(i)))
                .collect::<Vec<_>>()
        })
        .collect::<Vec<_>>();
    rows.sort();
    assert_eq!(
        rows,
        [(0, 0), (0, 1), (0, 2), (1, 0), (1, 1), (1, 2), (1, 3)]
    );
}

#[test]
fn messages_produced_after_open_are_excluded() {
    let Some(bootstrap) = bootstrap() else { return };
    let topic = Topic::create(&bootstrap, 1, 5);
    let fs = filesystem(&bootstrap);

    let mut file = fs
        .open(&format!("{}/0.parquet", topic.name), OpenMode::Read, None)
        .unwrap();
    topic.produce(0, 5);
    let mut data = Vec::new();
    file.read_to_end(&mut data).unwrap();
    let batches: Vec<RecordBatch> =
        ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(data))
            .unwrap()
            .build()
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();

    assert_eq!(column_i64(&batches, "offset"), [0, 1, 2, 3, 4]);
    assert_eq!(
        read_parquet(&fs, &format!("{}/0.parquet", topic.name))
            .iter()
            .map(RecordBatch::num_rows)
            .sum::<usize>(),
        10
    );
}

#[test]
fn empty_partition_reads_as_empty_file() {
    let Some(bootstrap) = bootstrap() else { return };
    let topic = Topic::create(&bootstrap, 2, 1);
    let fs = filesystem(&bootstrap);

    assert!(read_parquet(&fs, &format!("{}/1.parquet", topic.name)).is_empty());
}

#[test]
fn windows_below_the_low_watermark_are_hidden() {
    let Some(bootstrap) = bootstrap() else { return };
    let topic = Topic::create(&bootstrap, 1, 25);
    let mut offsets = TopicPartitionList::new();
    offsets
        .add_partition_offset(&topic.name, 0, Offset::Offset(12))
        .unwrap();
    let deleted =
        futures_executor::block_on(topic.admin.delete_records(&offsets, &AdminOptions::new()))
            .unwrap();
    assert_eq!(
        deleted.find_partition(&topic.name, 0).unwrap().offset(),
        Offset::Offset(12)
    );
    let fs = filesystem(&bootstrap);
    let name = &topic.name;

    assert_eq!(
        names(fs.ls(&format!("{name}/0"), true).unwrap()),
        [
            format!("{name}/0/10-19.arrow"),
            format!("{name}/0/20-.arrow")
        ]
    );
    assert_eq!(
        fs.info(&format!("{name}/0/10-19.parquet")).unwrap().extra["start"],
        "12"
    );
    assert!(matches!(
        fs.info(&format!("{name}/0/0-9.parquet")),
        Err(FsError::NotFound(_))
    ));
    assert_eq!(
        column_i64(
            &read_parquet(&fs, &format!("{name}/0/10-19.parquet")),
            "offset"
        ),
        (12..20).collect::<Vec<_>>()
    );
    assert_eq!(
        column_i64(
            &read_parquet(&fs, &format!("{name}/0.parquet?start=0")),
            "offset"
        ),
        (12..25).collect::<Vec<_>>()
    );
}

/// Commit and abort markers take offsets but are never returned, and aborted messages
/// are skipped, so the partition ends with offsets that hold no readable message. Reads
/// meet the same gaps in compacted partitions, where Redpanda's compaction timing is too
/// unpredictable to test against.
#[test]
fn transactional_partitions_skip_markers_and_aborted_messages() {
    let Some(bootstrap) = bootstrap() else { return };
    let topic = Topic::create(&bootstrap, 1, 0);
    let producer: BaseProducer = ClientConfig::new()
        .set("bootstrap.servers", &bootstrap)
        .set("transactional.id", &topic.name)
        .create()
        .unwrap();
    producer.init_transactions(TIMEOUT).unwrap();
    for (payload, commit) in [("kept-1", true), ("dropped", false), ("kept-2", true)] {
        producer.begin_transaction().unwrap();
        producer
            .send(
                BaseRecord::<(), _>::to(&topic.name)
                    .partition(0)
                    .payload(payload),
            )
            .unwrap();
        producer.flush(TIMEOUT).unwrap();
        if commit {
            producer.commit_transaction(TIMEOUT).unwrap();
        } else {
            producer.abort_transaction(TIMEOUT).unwrap();
        }
    }
    let fs = filesystem(&bootstrap);

    // A commit can be acknowledged before its marker is visible to read_committed consumers.
    // Wait for both committed records before fixing the snapshot's end offset.
    let mut tail = fs.stream(&topic.name, StreamStart::Beginning).unwrap();
    poll_messages(&mut tail, 2);
    let batches = read_parquet(&fs, &format!("{}/0.parquet", topic.name));
    let values = batches
        .iter()
        .flat_map(|batch| {
            let values = batch
                .column_by_name("value")
                .unwrap()
                .as_binary::<i32>()
                .clone();
            (0..values.len()).map(move |row| values.value(row).to_vec())
        })
        .collect::<Vec<_>>();
    assert_eq!(values, [b"kept-1".to_vec(), b"kept-2".to_vec()]);
    // Marker offsets vary by broker; Redpanda also writes a fence batch first.
    let offsets = column_i64(&batches, "offset");
    let high = fs.backend().watermarks(&topic.name, 0).unwrap().high;
    assert!(offsets[1] - offsets[0] > 1, "{offsets:?}");
    assert!(offsets[1] + 1 < high, "{offsets:?} high={high}");
}

fn new_message(key: Option<&str>, value: Option<&str>) -> NewMessage {
    NewMessage {
        key: key.map(|key| key.as_bytes().to_vec()),
        value: value.map(|value| value.as_bytes().to_vec()),
        ..NewMessage::default()
    }
}

#[test]
fn produces_messages_and_tombstones_in_order() {
    let Some(bootstrap) = bootstrap() else { return };
    let topic = Topic::create(&bootstrap, 1, 0);
    let fs = filesystem(&bootstrap);

    let offsets = fs
        .backend()
        .produce(
            &topic.name,
            vec![
                new_message(Some("a"), Some("1")),
                new_message(Some("a"), None),
                new_message(None, Some("2")),
            ],
        )
        .unwrap();
    assert_eq!(
        offsets,
        (0..3)
            .map(|offset| MessageOffset {
                partition: 0,
                offset
            })
            .collect::<Vec<_>>()
    );

    let batch = read_parquet(&fs, &format!("{}/0.parquet", topic.name)).remove(0);
    let keys = batch.column_by_name("key").unwrap().as_binary::<i32>();
    let values = batch.column_by_name("value").unwrap().as_binary::<i32>();
    assert_eq!(keys.value(0), b"a");
    assert_eq!(values.value(0), b"1");
    assert!(values.is_null(1));
    assert!(keys.is_null(2));
    assert_eq!(values.value(2), b"2");
}

#[test]
fn appended_rows_set_message_fields() {
    let Some(bootstrap) = bootstrap() else { return };
    let topic = Topic::create(&bootstrap, 2, 0);
    let config = HashMap::from([("bootstrap.servers".to_string(), bootstrap)]);
    let fs = KafkaFs::new(
        RdKafkaBackend::new(&config, TIMEOUT).unwrap(),
        KafkaFsOptions {
            value_format: ValueFormat::Json {
                schema: Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, true)])),
                flatten: true,
            },
            columns: MessageColumns {
                key: Some("k".into()),
                partition: Some("p".into()),
                timestamp: Some("t".into()),
                headers: Some("h".into()),
            },
            ..KafkaFsOptions::default()
        },
    )
    .unwrap();

    let mut file = fs
        .open(&format!("{}.jsonl", topic.name), OpenMode::Append, None)
        .unwrap();
    file.write_all(
        br#"{"k": "a", "p": 1, "t": "2026-11-06T00:00:00Z", "h": {"trace": "x"}, "id": 7}
{"k": "b", "p": 0, "id": 8}
"#,
    )
    .unwrap();
    file.commit().unwrap();

    let batch = read_parquet(&fs, &format!("{}.parquet", topic.name)).remove(0);
    let column = |name| batch.column_by_name(name).unwrap();
    assert_eq!(
        column("partition").as_primitive::<Int32Type>().values(),
        &[0, 1]
    );
    assert_eq!(column("id").as_primitive::<Int64Type>().values(), &[8, 7]);
    let keys = column("key").as_binary::<i32>();
    assert_eq!((keys.value(0), keys.value(1)), (&b"b"[..], &b"a"[..]));
    let timestamps = column("timestamp").as_primitive::<TimestampMillisecondType>();
    assert_eq!(timestamps.value(1), 1_793_923_200_000);
    let headers = column("headers").as_map();
    assert_eq!(headers.value(0).len(), 0);
    let trace = headers.value(1);
    assert_eq!(trace.column(0).as_string::<i32>().value(0), "trace");
    assert_eq!(trace.column(1).as_binary::<i32>().value(0), b"x");
}

#[test]
fn produces_more_messages_than_the_local_queue_holds() {
    let Some(bootstrap) = bootstrap() else { return };
    let topic = Topic::create(&bootstrap, 3, 0);
    let config = HashMap::from([
        ("bootstrap.servers".to_string(), bootstrap.clone()),
        ("queue.buffering.max.messages".to_string(), "10".to_string()),
    ]);
    let backend = RdKafkaBackend::new(&config, TIMEOUT).unwrap();

    let messages = (0..100)
        .map(|index| new_message(Some(&format!("key-{}", index % 7)), Some("x")))
        .collect::<Vec<_>>();
    let offsets = backend.produce(&topic.name, messages).unwrap();

    assert_eq!(offsets.len(), 100);
    let mut partitions_by_key = HashMap::new();
    for (index, offset) in offsets.iter().enumerate() {
        let partition = *partitions_by_key
            .entry(index % 7)
            .or_insert(offset.partition);
        assert_eq!(offset.partition, partition, "keys stay on one partition");
    }
    let total: i64 = (0..3)
        .map(|partition| backend.watermarks(&topic.name, partition).unwrap().high)
        .sum();
    assert_eq!(total, 100);
}

#[test]
fn producing_to_a_missing_topic_fails_without_creating_it() {
    let Some(bootstrap) = bootstrap() else { return };
    let fs = filesystem(&bootstrap);
    let name = "fsspec-kafka-test-missing-produce";

    assert!(matches!(
        fs.backend()
            .produce(name, vec![new_message(None, Some("x"))]),
        Err(FsError::NotFound(_))
    ));
    assert!(matches!(
        fs.backend().topic(name),
        Err(FsError::NotFound(_))
    ));
}

fn unique_topic_name() -> String {
    static NEXT: AtomicUsize = AtomicUsize::new(0);
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    format!(
        "fsspec-kafka-admin-{nanos}-{}",
        NEXT.fetch_add(1, Ordering::Relaxed)
    )
}

fn admin_filesystem(bootstrap: &str, options: KafkaFsOptions) -> KafkaFs<RdKafkaBackend> {
    let config = HashMap::from([("bootstrap.servers".to_string(), bootstrap.to_string())]);
    KafkaFs::new(
        RdKafkaBackend::new(&config, TIMEOUT).unwrap(),
        KafkaFsOptions {
            allow_admin: true,
            ..options
        },
    )
    .unwrap()
}

#[test]
fn mkdir_creates_and_rmdir_deletes_topics() {
    let Some(bootstrap) = bootstrap() else { return };
    let fs = admin_filesystem(
        &bootstrap,
        KafkaFsOptions {
            partitions: 2,
            topic_config: BTreeMap::from([("retention.ms".to_string(), "3600000".to_string())]),
            ..KafkaFsOptions::default()
        },
    );
    let name = unique_topic_name();

    fs.mkdir(&format!("kafka://{name}"), false).unwrap();
    assert_eq!(fs.backend().topic(&name).unwrap().partitions.len(), 2);
    assert_eq!(
        fs.backend().topic_config(&name).unwrap()["retention.ms"],
        "3600000"
    );
    assert!(matches!(
        fs.mkdir(&name, false),
        Err(FsError::AlreadyExists(_))
    ));
    fs.makedirs(&name, true).unwrap();

    fs.rmdir(&name).unwrap();
    assert!(matches!(
        fs.backend().topic(&name),
        Err(FsError::NotFound(_))
    ));
    assert!(matches!(fs.rmdir(&name), Err(FsError::NotFound(_))));
}

#[test]
fn mkdir_uses_broker_defaults() {
    let Some(bootstrap) = bootstrap() else { return };
    let fs = admin_filesystem(&bootstrap, KafkaFsOptions::default());
    let name = unique_topic_name();

    fs.mkdir(&name, false).unwrap();
    let partitions = fs.backend().topic(&name).unwrap().partitions.len();
    fs.rmdir(&name).unwrap();
    assert!(partitions >= 1);
}

#[test]
fn records_round_trip_on_a_compacted_topic() {
    let Some(bootstrap) = bootstrap() else { return };
    let fs = admin_filesystem(
        &bootstrap,
        KafkaFsOptions {
            view: KafkaView::Records,
            partitions: 3,
            ..KafkaFsOptions::default()
        },
    );
    let name = unique_topic_name();
    fs.makedirs(&format!("kafka+records://{name}"), false)
        .unwrap();
    assert_eq!(
        fs.backend().topic_config(&name).unwrap()["cleanup.policy"],
        "compact"
    );
    // Topic creation can finish before all partition leaders serve offset requests.
    let deadline = std::time::Instant::now() + TIMEOUT;
    for partition in 0..3 {
        loop {
            match fs.backend().watermarks(&name, partition) {
                Ok(_) => break,
                Err(error) => {
                    assert!(std::time::Instant::now() < deadline, "{error}");
                    std::thread::sleep(Duration::from_millis(50));
                }
            }
        }
    }
    let root = name.clone();
    let binary = (0..=255).collect::<Vec<u8>>();

    fs.pipe_file(&format!("{root}/ns/binary"), &binary).unwrap();
    fs.pipe_file(&format!("{root}/ns/empty"), b"").unwrap();
    for index in 0..20 {
        fs.pipe_file(&format!("{root}/many/key-{index:02}"), b"v1")
            .unwrap();
    }
    fs.pipe_file(&format!("{root}/many/key-00"), b"v2").unwrap();
    fs.rm_file(&format!("{root}/many/key-01")).unwrap();

    // A second filesystem replays the topic from the start.
    let reader = view_filesystem(&bootstrap, KafkaView::Records);
    assert_eq!(
        reader
            .cat_file(&format!("{root}/ns/binary"), None, None)
            .unwrap(),
        binary
    );
    assert_eq!(
        reader
            .cat_file(&format!("{root}/ns/empty"), None, None)
            .unwrap(),
        b""
    );
    assert_eq!(
        reader
            .cat_file(&format!("{root}/many/key-00"), None, None)
            .unwrap(),
        b"v2"
    );
    assert!(!reader.exists(&format!("{root}/many/key-01")).unwrap());
    assert_eq!(
        names(reader.ls(&root, true).unwrap()),
        [format!("{root}/many"), format!("{root}/ns")]
    );
    assert_eq!(
        reader
            .find(&format!("{root}/many"), None, false)
            .unwrap()
            .len(),
        19
    );

    fs.rmdir(&name).unwrap();
}

#[test]
fn records_refuse_topics_with_time_retention() {
    let Some(bootstrap) = bootstrap() else { return };
    let topic = Topic::create(&bootstrap, 1, 0);
    let fs = view_filesystem(&bootstrap, KafkaView::Records);

    assert!(matches!(
        fs.pipe_file(&format!("{}/key", topic.name), b"x"),
        Err(FsError::NotSupported(_))
    ));
    assert_eq!(fs.backend().watermarks(&topic.name, 0).unwrap().high, 0);
}

/// Polls until `count` messages arrive, returning their (partition, offset) pairs.
fn poll_messages(tail: &mut MessageTail, count: usize) -> Vec<(i32, i64)> {
    let mut messages = Vec::new();
    let deadline = std::time::Instant::now() + TIMEOUT;
    while messages.len() < count {
        assert!(std::time::Instant::now() < deadline, "got {messages:?}");
        if let Some(batch) = tail.poll(Duration::from_millis(100)).unwrap() {
            let partitions = batch.column_by_name("partition").unwrap();
            let offsets = batch.column_by_name("offset").unwrap();
            messages.extend(
                partitions
                    .as_primitive::<arrow::datatypes::Int32Type>()
                    .values()
                    .iter()
                    .copied()
                    .zip(offsets.as_primitive::<Int64Type>().values().iter().copied()),
            );
        }
    }
    messages
}

#[test]
fn streams_follow_new_messages_and_resume() {
    let Some(bootstrap) = bootstrap() else { return };
    let topic = Topic::create(&bootstrap, 2, 0);
    topic.produce(0, 3);
    let fs = filesystem(&bootstrap);

    let mut tail = fs.stream(&topic.name, StreamStart::End).unwrap();
    assert_eq!(tail.positions(), &BTreeMap::from([(0, 3), (1, 0)]));
    assert!(tail.poll(Duration::from_millis(500)).unwrap().is_none());
    topic.produce(1, 2);
    topic.produce(0, 1);
    let mut messages = poll_messages(&mut tail, 3);
    messages.sort();
    assert_eq!(messages, vec![(0, 3), (1, 0), (1, 1)]);
    assert_eq!(tail.positions(), &BTreeMap::from([(0, 4), (1, 2)]));

    // A new stream from the saved positions starts after the last message seen.
    let positions = tail.positions().clone();
    drop(tail);
    topic.produce(1, 1);
    let mut resumed = fs
        .stream(&topic.name, StreamStart::Offsets(positions))
        .unwrap();
    assert_eq!(poll_messages(&mut resumed, 1), vec![(1, 2)]);

    let mut from_start = fs
        .stream(&format!("{}/0", topic.name), StreamStart::Beginning)
        .unwrap();
    assert_eq!(
        poll_messages(&mut from_start, 4),
        (0..4).map(|offset| (0, offset)).collect::<Vec<_>>()
    );
}

#[test]
fn transactional_publication_abort_and_fencing() {
    let Ok(bootstrap) = std::env::var("KAFKA_TEST_BOOTSTRAP") else {
        return;
    };
    use fsspec_kafka::{
        PartitionRange, TransactionOptions, TransactionState, TransactionalProducer,
    };
    let data = Topic::create(&bootstrap, 1, 0);
    let markers = Topic::create(&bootstrap, 1, 0);
    let config = HashMap::from([("bootstrap.servers".into(), bootstrap)]);
    let backend = RdKafkaBackend::new(&config, TIMEOUT).unwrap();
    let raw = RdKafkaBackend::new(
        &HashMap::from_iter(
            config
                .clone()
                .into_iter()
                .chain([("isolation.level".into(), "read_uncommitted".into())]),
        ),
        TIMEOUT,
    )
    .unwrap();
    let read = |backend: &RdKafkaBackend, topic: &str| {
        let high = backend.watermarks(topic, 0).unwrap().high;
        backend
            .read(
                topic,
                vec![PartitionRange {
                    partition: 0,
                    start: 0,
                    end: high,
                }],
            )
            .unwrap()
            .map(|r| r.unwrap().value.unwrap())
            .collect::<Vec<_>>()
    };
    let assert_visible = |topic: &str, expected: Vec<Vec<u8>>| {
        let deadline = std::time::Instant::now() + TIMEOUT;
        loop {
            let seen = read(&backend, topic);
            if seen == expected {
                break;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "committed visibility: {seen:?}, expected {expected:?}"
            );
            std::thread::sleep(Duration::from_millis(50));
        }
    };
    let msg = |v: &str| {
        vec![NewMessage {
            partition: Some(0),
            value: Some(v.as_bytes().to_vec()),
            ..Default::default()
        }]
    };
    let id = format!("{}-producer", data.name);
    let mut first =
        TransactionalProducer::new(&config, &id, TransactionOptions::default()).unwrap();
    first.begin().unwrap();
    first.produce(&data.name, msg("pending")).unwrap();
    assert_eq!(read(&raw, &data.name), vec![b"pending".to_vec()]);
    assert!(read(&backend, &data.name).is_empty());
    first.abort().unwrap();
    assert!(read(&backend, &data.name).is_empty());
    first.begin().unwrap();
    first.produce(&data.name, msg("committed")).unwrap();
    first.produce(&markers.name, msg("receipt")).unwrap();
    first.commit().unwrap();
    assert_visible(&data.name, vec![b"committed".to_vec()]);
    assert_visible(&markers.name, vec![b"receipt".to_vec()]);
    first.begin().unwrap();
    first.produce(&data.name, msg("old epoch")).unwrap();
    let mut replacement =
        TransactionalProducer::new(&config, &id, TransactionOptions::default()).unwrap();
    assert!(first.commit().is_err());
    assert_eq!(first.state(), TransactionState::Failed);
    replacement.begin().unwrap();
    replacement.produce(&data.name, msg("new epoch")).unwrap();
    replacement.commit().unwrap();
    replacement.close().unwrap();
    assert_visible(
        &data.name,
        vec![b"committed".to_vec(), b"new epoch".to_vec()],
    );
    let mut unfinished =
        TransactionalProducer::new(&config, &id, TransactionOptions::default()).unwrap();
    unfinished.begin().unwrap();
    unfinished.produce(&data.name, msg("dropped")).unwrap();
    drop(unfinished);
    assert_eq!(read(&backend, &data.name).len(), 2);
}
