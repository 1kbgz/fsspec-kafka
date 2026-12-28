use std::collections::HashMap;
use std::str::FromStr;
use std::sync::Arc;
use std::time::Duration;

use fsspec_data::DataFormat;
use fsspec_rs::{
    FilesystemFactory, FilesystemRegistry, FsError, FsOptions, FsResult, SharedFileSystem,
};

use crate::{KafkaFs, KafkaFsOptions, KafkaView, RdKafkaBackend, TimeLevel};

/// Builds [`KafkaFs`] over librdkafka from string options, like the Python storage options.
///
/// The factory's view sets [`KafkaFsOptions::view`]. `timeout` (seconds), `time_bucket`,
/// `window_size`, `list_format`, `batch_size`, `allow_admin`, `partitions`, `replication`,
/// `key_column`, `partition_column`, `timestamp_column`, and `headers_column` set
/// [`KafkaFsOptions`]. Keys starting with `topic_config.` set the
/// configuration of created topics. `value_format` selects a registered codec;
/// `value_schema` accepts Arrow schema JSON and `value_options` a JSON object.
/// `avro_schema`, `avro_writers` and `value_schema_id` configure Avro/Confluent values.
/// Every other key is a
/// librdkafka property, such as `bootstrap.servers`.
pub struct KafkaFsFactory(pub KafkaView);

impl KafkaFsFactory {
    /// Describes the string options accepted by all Kafka views.
    pub fn storage_options_schema(&self) -> &'static str {
        include_str!("../schemas/kafka.json")
    }
}

impl FilesystemFactory for KafkaFsFactory {
    fn create(&self, _path: &str, options: &FsOptions) -> FsResult<SharedFileSystem> {
        let mut config = HashMap::new();
        let mut timeout = Duration::from_secs(10);
        let mut fs_options = KafkaFsOptions {
            view: self.0,
            ..KafkaFsOptions::default()
        };
        let mut value_name = "binary";
        let mut value_options = crate::ValueCodecOptions::default();
        let mut flatten = false;
        for (key, value) in options {
            match key.as_str() {
                "timeout" => {
                    timeout = Duration::try_from_secs_f64(parse(key, value)?).map_err(|_| {
                        FsError::InvalidArgument("timeout must be a non-negative number".into())
                    })?
                }
                "time_bucket" => fs_options.time_bucket = TimeLevel::parse(value)?,
                "window_size" => fs_options.window_size = parse(key, value)?,
                "list_format" => {
                    fs_options.list_format = DataFormat::parse(value)
                        .map_err(|e| FsError::InvalidArgument(e.to_string()))?
                }
                "batch_size" => fs_options.batch_size = parse(key, value)?,
                "allow_admin" => fs_options.allow_admin = parse(key, value)?,
                "partitions" => fs_options.partitions = parse(key, value)?,
                "replication" => fs_options.replication = parse(key, value)?,
                "key_column" => fs_options.columns.key = Some(value.clone()),
                "partition_column" => fs_options.columns.partition = Some(value.clone()),
                "timestamp_column" => fs_options.columns.timestamp = Some(value.clone()),
                "headers_column" => fs_options.columns.headers = Some(value.clone()),
                "value_format" => value_name = value,
                "value_schema" => {
                    value_options.schema =
                        Some(Arc::new(serde_json::from_str(value).map_err(|e| {
                            FsError::InvalidArgument(format!(
                                "invalid Arrow value_schema JSON: {e}"
                            ))
                        })?))
                }
                "avro_schema" => value_options.avro_schema = Some(value.clone()),
                "avro_writers" => {
                    value_options.avro_writers = serde_json::from_str(value).map_err(|e| {
                        FsError::InvalidArgument(format!("invalid avro_writers: {e}"))
                    })?
                }
                "value_schema_id" => value_options.schema_id = Some(parse(key, value)?),
                "flatten_value" => flatten = parse(key, value)?,
                "value_options" => {
                    value_options.options = serde_json::from_str(value).map_err(|e| {
                        FsError::InvalidArgument(format!("invalid value_options: {e}"))
                    })?
                }
                _ => match key.strip_prefix("topic_config.") {
                    Some(name) => {
                        fs_options
                            .topic_config
                            .insert(name.to_string(), value.clone());
                    }
                    None => {
                        config.insert(key.clone(), value.clone());
                    }
                },
            }
        }
        fs_options.value_format =
            crate::ValueFormat::from_name(value_name, &value_options, flatten)?;
        Ok(Arc::new(KafkaFs::new(
            RdKafkaBackend::new(&config, timeout)?,
            fs_options,
        )?))
    }
}

/// Every Kafka protocol and the view it opens. `kafka` is `kafka+offset`.
pub const PROTOCOLS: [(&str, KafkaView); 5] = [
    ("kafka", KafkaView::Offset),
    ("kafka+offset", KafkaView::Offset),
    ("kafka+time", KafkaView::Time),
    ("kafka+records", KafkaView::Records),
    ("kafka+history", KafkaView::History),
];

/// Registers [`KafkaFsFactory`] for every Kafka protocol.
pub fn register(registry: &mut FilesystemRegistry) {
    for (protocol, view) in PROTOCOLS {
        registry.register(protocol, KafkaFsFactory(view));
    }
}

fn parse<T: FromStr>(key: &str, value: &str) -> FsResult<T> {
    value
        .parse()
        .map_err(|_| FsError::InvalidArgument(format!("invalid {key}: {value:?}")))
}

#[cfg(test)]
mod tests {
    #[test]
    fn storage_options_schema_preserves_the_native_string_option_contract() {
        let raw = KafkaFsFactory(KafkaView::Offset).storage_options_schema();
        for (_, view) in PROTOCOLS {
            assert_eq!(KafkaFsFactory(view).storage_options_schema(), raw);
        }
        let schema: serde_json::Value = serde_json::from_str(raw).unwrap();
        assert_eq!(schema["properties"]["window_size"]["type"], "string");
        assert_eq!(schema["properties"]["sasl.password"]["writeOnly"], true);
        assert_eq!(
            schema["patternProperties"]["^topic_config\\."]["type"],
            "string"
        );
        assert_eq!(schema["additionalProperties"]["type"], "string");
    }

    use super::*;

    fn options(pairs: &[(&str, &str)]) -> FsOptions {
        pairs
            .iter()
            .map(|(key, value)| (key.to_string(), value.to_string()))
            .collect()
    }

    fn error(pairs: &[(&str, &str)]) -> String {
        match KafkaFsFactory(KafkaView::Offset).create("", &options(pairs)) {
            Err(error) => error.to_string(),
            Ok(_) => panic!("expected an error"),
        }
    }

    #[test]
    fn registry_resolves_kafka_urls() {
        let mut registry = FilesystemRegistry::empty();
        register(&mut registry);
        let settings = options(&[
            ("bootstrap.servers", "localhost:1"),
            ("window_size", "100"),
            ("allow_admin", "true"),
            ("topic_config.retention.ms", "1000"),
        ]);

        let (fs, path) = registry.url_to_fs("kafka://orders/0", &settings).unwrap();
        let (same, _) = registry.url_to_fs("kafka://events", &settings).unwrap();

        assert_eq!(path, "orders/0");
        assert_eq!(fs.protocol(), ["kafka", "kafka+offset"]);
        assert!(Arc::ptr_eq(&fs, &same));
        for (protocol, view) in PROTOCOLS {
            let (fs, path) = registry
                .url_to_fs(&format!("{protocol}://orders/2026"), &settings)
                .unwrap();
            assert_eq!(path, "orders/2026");
            assert_eq!(fs.protocol(), view.protocols());
        }
    }

    #[test]
    fn rejects_invalid_options() {
        assert_eq!(
            error(&[("window_size", "big")]),
            "invalid argument: invalid window_size: \"big\""
        );
        assert_eq!(
            error(&[("window_size", "0")]),
            "invalid argument: window_size and batch_size must be positive"
        );
        assert_eq!(
            error(&[("timeout", "-1")]),
            "invalid argument: timeout must be a non-negative number"
        );
        assert!(error(&[("list_format", "xlsx")]).starts_with("invalid argument: "));
        assert!(error(&[("time_bucket", "week")]).starts_with("invalid argument: time_bucket"));
        assert!(error(&[("value_format", "json")])
            .starts_with("invalid argument: value_format requires a compatible value_schema"));
        assert!(!error(&[("no.such.property", "1")]).is_empty());
    }
}
