use std::{
    collections::{BTreeMap, VecDeque},
    sync::Arc,
    time::Duration,
};

use arrow::{
    array::{
        Array, ArrayRef, BinaryBuilder, Int64Array, MapBuilder, RecordBatch, StringArray,
        StringBuilder, TimestampMillisecondArray, UInt64Array,
    },
    datatypes::SchemaRef,
    ipc::writer::StreamWriter,
};
use fsspec_data::DataFormat;
use fsspec_rs::{FsError, FsResult};

use crate::{read::message_batch, write::batch_messages, *};

fn batch() -> RecordBatch {
    RecordBatch::try_from_iter([(
        "id",
        Arc::new(Int64Array::from(vec![1, 2, 3, 4, 5, 6])) as ArrayRef,
    )])
    .unwrap()
}
fn options(schema: SchemaRef, rows: usize, bytes: usize) -> ValueCodecOptions {
    ValueCodecOptions {
        schema: Some(schema),
        options: BTreeMap::from([
            ("max_rows_per_message".into(), rows.into()),
            ("max_message_bytes".into(), bytes.into()),
        ]),
        ..Default::default()
    }
}
fn format(batch: &RecordBatch, rows: usize, bytes: usize, flatten: bool) -> ValueFormat {
    ValueFormat::from_name("arrow", &options(batch.schema(), rows, bytes), flatten).unwrap()
}
fn messages(encoded: Vec<NewMessage>) -> Vec<Message> {
    encoded
        .into_iter()
        .enumerate()
        .map(|(offset, m)| Message {
            partition: m.partition.unwrap_or(0),
            offset: offset as i64,
            key: m.key,
            timestamp_ms: m.timestamp_ms,
            headers: m.headers,
            value: m.value,
        })
        .collect()
}

#[test]
fn arrow_batches_preserve_message_offsets_and_tombstones() {
    let input = batch();
    for flatten in [false, true] {
        let value = format(&input, 2, 1_000_000, flatten);
        let mut messages =
            messages(batch_messages(&input, &value, &MessageColumns::default(), Some(3)).unwrap());
        assert_eq!(messages.len(), 3);
        messages.push(Message {
            partition: 3,
            offset: 3,
            ..Default::default()
        });
        let output = message_batch(
            "orders",
            &message_schema(DataFormat::Arrow, &value),
            &value,
            &messages,
        )
        .unwrap();
        assert_eq!(output.num_rows(), 7);
        assert_eq!(
            output
                .column_by_name("offset")
                .unwrap()
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .values(),
            &[0, 0, 1, 1, 2, 2, 3]
        );
        let rows = output
            .column_by_name("value_row")
            .unwrap()
            .as_any()
            .downcast_ref::<UInt64Array>()
            .unwrap();
        assert_eq!(
            rows.iter().collect::<Vec<_>>(),
            vec![Some(0), Some(1), Some(0), Some(1), Some(0), Some(1), None]
        );
        let values = if flatten {
            output.column_by_name("id").unwrap()
        } else {
            let values = output
                .column_by_name("value")
                .unwrap()
                .as_any()
                .downcast_ref::<arrow::array::StructArray>()
                .unwrap();
            assert!(values.is_null(6));
            values.column_by_name("id").unwrap()
        };
        assert_eq!(
            values
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .iter()
                .collect::<Vec<_>>(),
            vec![Some(1), Some(2), Some(3), Some(4), Some(5), Some(6), None]
        );
        assert_eq!(
            message_batch("orders", &output.schema(), &value, &[])
                .unwrap()
                .num_rows(),
            0
        );
    }
}

#[test]
fn batching_splits_at_each_envelope_change() {
    let values = batch();
    let mut headers = MapBuilder::new(None, StringBuilder::new(), BinaryBuilder::new());
    for index in 0..6 {
        headers.keys().append_value("trace");
        headers
            .values()
            .append_value(if index < 5 { b"a" } else { b"b" });
        headers.append(true).unwrap();
    }
    let input = RecordBatch::try_from_iter([
        ("id", values.column(0).clone()),
        (
            "k",
            Arc::new(StringArray::from(vec!["a", "a", "b", "b", "b", "b"])) as ArrayRef,
        ),
        ("p", Arc::new(Int64Array::from(vec![0, 0, 0, 1, 1, 1]))),
        (
            "t",
            Arc::new(TimestampMillisecondArray::from(vec![1, 1, 1, 1, 2, 2])),
        ),
        ("h", Arc::new(headers.finish())),
    ])
    .unwrap();
    let value = format(&values, 100, 1_000_000, true);
    let encoded = batch_messages(
        &input,
        &value,
        &MessageColumns {
            key: Some("k".into()),
            partition: Some("p".into()),
            timestamp: Some("t".into()),
            headers: Some("h".into()),
        },
        None,
    )
    .unwrap();
    assert_eq!(encoded.len(), 5);
    assert_eq!(
        encoded
            .iter()
            .map(|m| m.partition.unwrap())
            .collect::<Vec<_>>(),
        [0, 0, 1, 1, 1]
    );
    assert_eq!(
        encoded
            .iter()
            .map(|m| m.timestamp_ms.unwrap())
            .collect::<Vec<_>>(),
        [1, 1, 1, 2, 2]
    );
    let decoded = value
        .codec()
        .decode(
            &encoded
                .iter()
                .map(|m| m.value.as_deref())
                .collect::<Vec<_>>(),
        )
        .unwrap();
    assert_eq!(decoded.rows_per_message, [2, 1, 1, 1, 1]);
    assert_eq!(
        decoded
            .values
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .values(),
        &[1, 2, 3, 4, 5, 6]
    );
}

fn ipc(batch: &RecordBatch, count: usize) -> Vec<u8> {
    let mut bytes = Vec::new();
    let mut writer = StreamWriter::try_new(&mut bytes, &batch.schema()).unwrap();
    for _ in 0..count {
        writer.write(batch).unwrap();
    }
    writer.finish().unwrap();
    drop(writer);
    bytes
}

#[test]
fn arrow_rejects_malformed_values_and_enforces_limits() {
    let input = batch();
    let value = format(&input, 2, 1_000_000, false);
    let codec = value.codec();
    for bytes in [
        vec![],
        vec![1, 2, 3],
        ipc(&input.slice(0, 1), 0),
        ipc(&input.slice(0, 1), 2),
        ipc(&input, 1),
        ipc(&input.slice(0, 0), 1),
    ] {
        assert!(codec.decode(&[Some(&bytes)]).is_err());
    }
    let mut extra = ipc(&input.slice(0, 1), 1);
    extra.push(42);
    assert!(codec.decode(&[Some(&extra)]).is_err());
    let wrong = RecordBatch::try_from_iter([("other", input.column(0).clone())]).unwrap();
    assert!(codec.decode(&[Some(&ipc(&wrong, 1))]).is_err());
    assert!(codec.encode(&wrong, usize::MAX).is_err());
    assert!(codec.encode(&input, 1).is_err());
    let large = RecordBatch::try_from_iter([(
        "text",
        Arc::new(StringArray::from(vec!["x".repeat(400); 4])) as ArrayRef,
    )])
    .unwrap();
    let single_size = ipc(&large.slice(0, 1), 1).len();
    let bounded = format(&large, 100, single_size + 128, false);
    let encoded = batch_messages(&large, &bounded, &MessageColumns::default(), None).unwrap();
    assert_eq!(encoded.len(), 4);
    assert!(encoded
        .iter()
        .all(|m| m.value.as_ref().unwrap().len() <= single_size));
    let too_small = format(&large, 100, single_size + 127, false);
    assert!(batch_messages(&large, &too_small, &MessageColumns::default(), None).is_err());
    for (key, number) in [
        ("max_rows_per_message", 0),
        ("max_message_bytes", 0),
        ("typo", 1),
    ] {
        let mut options = options(input.schema(), 2, 1000);
        options.options.insert(key.into(), number.into());
        assert!(ValueFormat::from_name("arrow", &options, false).is_err());
    }
}

#[test]
fn registry_replacement_keeps_existing_codecs_and_calls_discovery_without_lock() {
    let registry = Arc::new(ValueFormatRegistry::new());
    let weak = Arc::downgrade(&registry);
    registry.set_discovery(Arc::new(move |name| {
        if name == "custom" {
            weak.upgrade().unwrap().register(
                name,
                |options: &ValueCodecOptions| DEFAULT_VALUE_FORMATS.get("arrow", options),
                false,
            )?;
        }
        Ok(())
    }));
    let input = batch();
    let opts = options(input.schema(), 2, 1_000_000);
    let old = registry.get(" CUSTOM ", &opts).unwrap();
    assert!(old.batched());
    assert!(registry
        .register(
            "custom",
            |o: &ValueCodecOptions| DEFAULT_VALUE_FORMATS.get("json", o),
            false
        )
        .is_err());
    registry
        .register(
            "custom",
            |o: &ValueCodecOptions| DEFAULT_VALUE_FORMATS.get("json", o),
            true,
        )
        .unwrap();
    let json_opts = ValueCodecOptions {
        schema: Some(input.schema()),
        ..Default::default()
    };
    assert!(!registry.get("custom", &json_opts).unwrap().batched());
    assert_eq!(old.encode(&input, usize::MAX).unwrap().len(), 3);
    assert!(registry.get("missing", &opts).is_err());
    assert!(registry.get("bad/name", &opts).is_err());
}

struct BrokenCodec {
    schema: SchemaRef,
    counts: Vec<usize>,
}
impl ValueCodec for BrokenCodec {
    fn schema(&self) -> Option<&SchemaRef> {
        Some(&self.schema)
    }
    fn decode(&self, _: &[Option<&[u8]>]) -> FsResult<DecodedValues> {
        Ok(DecodedValues {
            values: arrow::array::StructArray::new_null(
                crate::read::nullable_fields(&self.schema),
                1,
            ),
            rows_per_message: self.counts.clone(),
        })
    }
    fn encode(&self, _: &RecordBatch, _: usize) -> FsResult<Vec<EncodedValue>> {
        Ok(self
            .counts
            .iter()
            .map(|rows| EncodedValue {
                rows: *rows,
                value: Some(vec![1]),
            })
            .collect())
    }
}
#[test]
fn plugin_cardinality_errors_are_rejected() {
    for counts in [vec![], vec![0], vec![2], vec![usize::MAX]] {
        let value = ValueFormat::registered(
            Arc::new(BrokenCodec {
                schema: batch().schema(),
                counts,
            }),
            false,
        )
        .unwrap();
        assert!(batch_messages(&batch(), &value, &MessageColumns::default(), None).is_err());
        assert!(message_batch(
            "orders",
            &message_schema(DataFormat::Arrow, &value),
            &value,
            &[Message {
                value: Some(vec![1]),
                ..Default::default()
            }]
        )
        .is_err());
    }
}

struct Queue(VecDeque<Message>);
impl LiveMessages for Queue {
    fn poll(&mut self, _: Duration) -> FsResult<Option<Message>> {
        Ok(self.0.pop_front())
    }
}
#[test]
fn stream_positions_advance_by_messages_only_after_successful_decode() {
    let input = batch();
    let value = format(&input, 2, 1_000_000, false);
    let messages =
        messages(batch_messages(&input, &value, &MessageColumns::default(), None).unwrap());
    let mut tail = MessageTail::new(
        "orders".into(),
        Box::new(Queue(messages.into())),
        value.clone(),
        2,
        BTreeMap::from([(0, 0)]),
    );
    assert_eq!(tail.poll(Duration::ZERO).unwrap().unwrap().num_rows(), 4);
    assert_eq!(tail.positions()[&0], 2);
    assert_eq!(tail.poll(Duration::ZERO).unwrap().unwrap().num_rows(), 2);
    assert_eq!(tail.positions()[&0], 3);
    let mut tail = MessageTail::new(
        "orders".into(),
        Box::new(Queue(VecDeque::from([
            Message {
                value: Some(vec![1]),
                ..Default::default()
            },
            Message::default(),
        ]))),
        value,
        1,
        BTreeMap::from([(0, 0)]),
    );
    assert!(tail.poll(Duration::ZERO).is_err());
    assert_eq!(tail.positions()[&0], 0);
    assert!(matches!(tail.poll(Duration::ZERO), Err(FsError::Other(_))));
    assert_eq!(tail.positions()[&0], 0);
}

#[test]
fn stream_poll_error_does_not_skip_already_consumed_messages() {
    struct FailingQueue(bool);
    impl LiveMessages for FailingQueue {
        fn poll(&mut self, _: Duration) -> FsResult<Option<Message>> {
            if std::mem::replace(&mut self.0, true) {
                Err(FsError::Other("broker failure".into()))
            } else {
                Ok(Some(Message {
                    value: Some(b"x".to_vec()),
                    ..Default::default()
                }))
            }
        }
    }
    let mut tail = MessageTail::new(
        "orders".into(),
        Box::new(FailingQueue(false)),
        ValueFormat::Binary,
        2,
        BTreeMap::from([(0, 0)]),
    );
    assert!(tail.poll(Duration::ZERO).is_err());
    assert_eq!(tail.positions()[&0], 0);
    assert!(tail
        .poll(Duration::ZERO)
        .unwrap_err()
        .to_string()
        .contains("reopen"));
}

#[test]
fn native_factory_accepts_arrow_schema_and_value_options() {
    use fsspec_rs::{FilesystemFactory, FsOptions};
    let options: FsOptions = [
        ("bootstrap.servers".into(), "localhost:1".into()),
        ("value_format".into(), "arrow".into()),
        (
            "value_schema".into(),
            serde_json::to_string(batch().schema().as_ref()).unwrap(),
        ),
        (
            "value_options".into(),
            r#"{"max_rows_per_message":2}"#.into(),
        ),
    ]
    .into();
    assert!(KafkaFsFactory(KafkaView::Offset)
        .create("orders", &options)
        .is_ok());
}
