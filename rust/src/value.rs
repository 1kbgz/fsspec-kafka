//! Message-value codecs and factories. File encodings use fsspec-data separately.
use std::collections::BTreeMap;
use std::sync::{Arc, LazyLock, RwLock};

use arrow::array::{Array, RecordBatch, StructArray};
use arrow::datatypes::SchemaRef;
use fsspec_data::AvroFraming;
use fsspec_rs::{FsError, FsResult};
use serde_json::Value;
use sha2::{Digest, Sha256};

use crate::read::{nullable_fields, ValueFormat};

/// Decoded rows, in message order. Tombstones produce one null struct row.
pub struct DecodedValues {
    pub values: StructArray,
    pub rows_per_message: Vec<usize>,
}
/// One encoded message containing the next `rows` input rows.
#[derive(Clone, Debug)]
pub struct EncodedValue {
    pub rows: usize,
    pub value: Option<Vec<u8>>,
}
/// A configured, thread-safe message format with a stable schema.
pub trait ValueCodec: Send + Sync {
    /// None denotes raw binary values; otherwise values become a struct or flattened fields.
    fn schema(&self) -> Option<&SchemaRef>;
    fn batched(&self) -> bool {
        false
    }
    /// Application message budget, including envelope allowance; None preserves broker-only limits.
    fn max_message_bytes(&self) -> Option<usize> {
        None
    }
    fn decode(&self, values: &[Option<&[u8]>]) -> FsResult<DecodedValues>;
    fn encode(&self, batch: &RecordBatch, max_value_bytes: usize) -> FsResult<Vec<EncodedValue>>;
}
#[derive(Clone, Default, serde::Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ValueCodecOptions {
    #[serde(skip)]
    pub schema: Option<SchemaRef>,
    pub avro_schema: Option<String>,
    pub avro_writers: Vec<(u32, String)>,
    pub schema_id: Option<u32>,
    pub options: BTreeMap<String, Value>,
}
pub trait ValueCodecFactory: Send + Sync {
    fn create(&self, options: &ValueCodecOptions) -> FsResult<Arc<dyn ValueCodec>>;
}
impl<F> ValueCodecFactory for F
where
    F: Fn(&ValueCodecOptions) -> FsResult<Arc<dyn ValueCodec>> + Send + Sync,
{
    fn create(&self, options: &ValueCodecOptions) -> FsResult<Arc<dyn ValueCodec>> {
        self(options)
    }
}
pub type ValueFormatDiscovery = dyn Fn(&str) -> FsResult<()> + Send + Sync;
type Factories = BTreeMap<String, Arc<dyn ValueCodecFactory>>;

pub struct ValueFormatRegistry {
    entries: RwLock<Factories>,
    builtins: Factories,
    discovery: RwLock<Option<Arc<ValueFormatDiscovery>>>,
}
impl Default for ValueFormatRegistry {
    fn default() -> Self {
        let builtins = ["binary", "json", "confluent", "avro", "arrow"]
            .into_iter()
            .map(|name| {
                (
                    name.into(),
                    Arc::new(move |options: &ValueCodecOptions| builtin(name, options))
                        as Arc<dyn ValueCodecFactory>,
                )
            })
            .collect();
        Self {
            entries: RwLock::default(),
            builtins,
            discovery: RwLock::default(),
        }
    }
}
impl ValueFormatRegistry {
    pub fn new() -> Self {
        Self::default()
    }
    pub fn register<F: ValueCodecFactory + 'static>(
        &self,
        name: &str,
        factory: F,
        replace: bool,
    ) -> FsResult<()> {
        let name = normalize(name)?;
        let old = {
            let mut entries = self.entries.write().unwrap_or_else(|e| e.into_inner());
            if entries.contains_key(&name) && !replace {
                return Err(invalid("value format is already registered"));
            }
            entries.insert(name, Arc::new(factory))
        };
        drop(old);
        Ok(())
    }
    pub fn registered(&self, name: &str) -> FsResult<bool> {
        Ok(self
            .entries
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .contains_key(&normalize(name)?))
    }
    pub fn set_discovery(&self, discovery: Arc<ValueFormatDiscovery>) {
        let old = self
            .discovery
            .write()
            .unwrap_or_else(|e| e.into_inner())
            .replace(discovery);
        drop(old);
    }
    pub fn get(&self, name: &str, options: &ValueCodecOptions) -> FsResult<Arc<dyn ValueCodec>> {
        let name = normalize(name)?;
        let find = || {
            self.entries
                .read()
                .unwrap_or_else(|e| e.into_inner())
                .get(&name)
                .cloned()
        };
        let mut factory = find();
        if factory.is_none() {
            let discovery = self
                .discovery
                .read()
                .unwrap_or_else(|e| e.into_inner())
                .clone();
            if let Some(discovery) = discovery {
                discovery(&name)?;
            }
            factory = find();
        }
        factory
            .or_else(|| self.builtins.get(&name).cloned())
            .ok_or_else(|| invalid(format!("unknown value format: {name}")))?
            .create(options)
    }
    /// Retain the selected codec and its configuration for resumable archives.
    pub fn configure(
        &self,
        name: &str,
        options: &ValueCodecOptions,
    ) -> FsResult<ConfiguredValueCodec> {
        let name = normalize(name)?;
        let codec = self.get(&name, options)?;
        // Compare settings across processes without putting codec options into a manifest.
        let mut settings = serde_json::json!([
            options.schema.as_deref(),
            options.avro_schema,
            options.avro_writers,
            options.schema_id,
            options.options,
            codec.schema().map(AsRef::as_ref),
        ]);
        settings.sort_all_objects();
        let fingerprint = Sha256::digest(settings.to_string().as_bytes());
        Ok(ConfiguredValueCodec {
            identity: format!("{name}:{fingerprint:x}"),
            value: ValueFormat::registered(codec, false)?,
        })
    }
    /// Installed names without importing entry points.
    pub fn names(&self) -> Vec<String> {
        let mut names: std::collections::BTreeSet<_> = self.builtins.keys().cloned().collect();
        names.extend(
            self.entries
                .read()
                .unwrap_or_else(|e| e.into_inner())
                .keys()
                .cloned(),
        );
        names.into_iter().collect()
    }
}
pub static DEFAULT_VALUE_FORMATS: LazyLock<ValueFormatRegistry> =
    LazyLock::new(ValueFormatRegistry::new);
pub fn register_value_format<F: ValueCodecFactory + 'static>(
    name: &str,
    factory: F,
    replace: bool,
) -> FsResult<()> {
    DEFAULT_VALUE_FORMATS.register(name, factory, replace)
}
pub(crate) fn normalize(name: &str) -> FsResult<String> {
    let name = name.trim().to_ascii_lowercase();
    if name.is_empty()
        || !name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
    {
        return Err(invalid("invalid value format name"));
    }
    Ok(name)
}
pub(crate) fn invalid(message: impl Into<String>) -> FsError {
    FsError::InvalidArgument(message.into())
}

/// Codec resolved once from a registry, with the identity used to resume an archive.
#[derive(Clone, Debug)]
pub struct ConfiguredValueCodec {
    pub(crate) identity: String,
    pub(crate) value: ValueFormat,
}

impl ConfiguredValueCodec {
    pub fn codec(&self) -> Arc<dyn ValueCodec> {
        self.value.codec()
    }
}

#[derive(Clone)]
pub struct RegisteredValue {
    pub(crate) codec: Arc<dyn ValueCodec>,
    pub(crate) flatten: bool,
}
impl std::fmt::Debug for RegisteredValue {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RegisteredValue")
            .field("schema", &self.codec.schema())
            .field("flatten", &self.flatten)
            .finish()
    }
}
impl PartialEq for RegisteredValue {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.codec, &other.codec) && self.flatten == other.flatten
    }
}
pub(crate) struct BuiltinCodec(pub ValueFormat);
impl ValueCodec for BuiltinCodec {
    fn schema(&self) -> Option<&SchemaRef> {
        self.0.decoded().map(|(schema, _)| schema)
    }
    fn decode(&self, values: &[Option<&[u8]>]) -> FsResult<DecodedValues> {
        Ok(DecodedValues {
            values: crate::read::decode_builtin(&self.0, values)?,
            rows_per_message: vec![1; values.len()],
        })
    }
    fn encode(&self, batch: &RecordBatch, _: usize) -> FsResult<Vec<EncodedValue>> {
        Ok(crate::write::encode_values(batch, &self.0)?
            .into_iter()
            .map(|value| EncodedValue { rows: 1, value })
            .collect())
    }
}
fn builtin(name: &str, options: &ValueCodecOptions) -> FsResult<Arc<dyn ValueCodec>> {
    if name == "arrow" {
        return Ok(Arc::new(crate::arrow_value::ArrowValueCodec::new(options)?));
    }
    if !options.options.is_empty() {
        return Err(invalid(
            "built-in value format does not accept value_options",
        ));
    }
    let format = match (name, &options.schema, &options.avro_schema) {
        ("binary", None, None) => ValueFormat::Binary,
        ("json", Some(schema), None) => ValueFormat::Json {
            schema: schema.clone(),
            flatten: false,
        },
        ("confluent", Some(schema), None) => ValueFormat::ConfluentJson {
            schema: schema.clone(),
            flatten: false,
            schema_id: options.schema_id,
        },
        ("avro", None, Some(schema)) => {
            ValueFormat::avro(schema.clone(), AvroFraming::Unframed, None, false)?
        }
        ("confluent", None, Some(schema)) => ValueFormat::avro(
            schema.clone(),
            AvroFraming::Confluent(options.avro_writers.clone()),
            options.schema_id,
            false,
        )?,
        _ => {
            return Err(invalid(
                "value_format requires a compatible value_schema; binary requires no schema",
            ))
        }
    };
    Ok(Arc::new(BuiltinCodec(format)))
}

pub(crate) fn validate_decoded(
    codec: &dyn ValueCodec,
    inputs: &[Option<&[u8]>],
    decoded: &DecodedValues,
) -> FsResult<()> {
    let counts = &decoded.rows_per_message;
    if counts.len() != inputs.len()
        || counts.iter().try_fold(0usize, |n, c| n.checked_add(*c)) != Some(decoded.values.len())
    {
        return Err(invalid("value decoder returned inconsistent row counts"));
    }
    let fields = codec
        .schema()
        .map(|s| nullable_fields(s))
        .unwrap_or_else(|| {
            vec![arrow::datatypes::Field::new(
                "value",
                arrow::datatypes::DataType::Binary,
                true,
            )]
            .into()
        });
    if decoded.values.fields() != &fields {
        return Err(invalid("value decoder returned a different schema"));
    }
    let mut row = 0;
    for (input, count) in inputs.iter().zip(counts) {
        if *count == 0
            || (!codec.batched() && *count != 1)
            || (input.is_none() && (*count != 1 || !decoded.values.is_null(row)))
        {
            return Err(invalid(
                "value decoder changed message or tombstone cardinality",
            ));
        }
        if input.is_some() && (row..row + count).any(|i| decoded.values.is_null(i)) {
            return Err(invalid("non-null message decoded to a tombstone"));
        }
        row += count;
    }
    Ok(())
}
