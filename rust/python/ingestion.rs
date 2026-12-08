use crate::transaction::py_error;
use fsspec_data::{parts::PartLimits, sink::RecoveryAction};
use fsspec_kafka::{IngestOptions, PartitionIngestor, RdKafkaBackend};
use fsspec_rs::{url_to_fs, FsOptions};
use pyo3::{
    exceptions::{PyOSError, PyValueError},
    prelude::*,
};
use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
    time::Duration,
};

type Identity = (String, String, i32, Option<i64>);
type Limits = (usize, usize, usize, usize, usize, usize);
fn duration(timeout: f64) -> PyResult<Duration> {
    Duration::try_from_secs_f64(timeout)
        .map_err(|_| PyValueError::new_err("timeout must be finite and nonnegative"))
}
#[pyclass(name = "RustKafkaIngestor")]
pub struct PyIngestor {
    inner: Mutex<PartitionIngestor>,
}
#[pymethods]
impl PyIngestor {
    #[new]
    #[pyo3(signature=(config, destination, storage_options, identity, limits, timeout, batches_per_segment=None, value_format=None))]
    #[allow(clippy::too_many_arguments)]
    fn new(
        py: Python<'_>,
        config: HashMap<String, String>,
        destination: &str,
        storage_options: FsOptions,
        identity: Identity,
        limits: Limits,
        timeout: f64,
        batches_per_segment: Option<u64>,
        value_format: Option<&crate::value::NativeValueCodec>,
    ) -> PyResult<Self> {
        let value_format = value_format.map(|codec| codec.0.clone());
        let timeout = duration(timeout)?;
        py.detach(|| {
            let backend =
                Arc::new(RdKafkaBackend::new(&config, timeout).map_err(|e| py_error(e.into()))?);
            let (fs, root) =
                url_to_fs(destination, &storage_options).map_err(|e| py_error(e.into()))?;
            let mut options = IngestOptions::new(identity.0, identity.1, identity.2);
            options.start_offset = identity.3;
            options.batches_per_segment = batches_per_segment;
            options.value_format = value_format;
            options.batch_size = limits.0;
            options.max_batch_bytes = limits.1;
            options.sink.parts = PartLimits {
                target_part_bytes: limits.2,
                memory_limit: limits.3,
            };
            options.sink.max_manifest_bytes = limits.4;
            options.sink.max_history_reads = limits.5;
            Ok(Self {
                inner: Mutex::new(
                    PartitionIngestor::open(backend, fs, root, options).map_err(py_error)?,
                ),
            })
        })
    }
    fn poll(&self, py: Python<'_>, timeout: f64) -> PyResult<Option<String>> {
        let timeout = duration(timeout)?;
        self.with(py, |i| {
            i.poll(timeout)
                .map_err(py_error)?
                .map(|r| {
                    serde_json::to_string(&r).map_err(|e| PyValueError::new_err(e.to_string()))
                })
                .transpose()
        })
    }
    fn resolve(&self, py: Python<'_>, retry: bool) -> PyResult<String> {
        self.with(py, |i| {
            serde_json::to_string(
                &i.resolve(if retry {
                    RecoveryAction::Retry
                } else {
                    RecoveryAction::Observe
                })
                .map_err(py_error)?,
            )
            .map_err(|e| PyValueError::new_err(e.to_string()))
        })
    }
    fn finish(&self, py: Python<'_>) -> PyResult<String> {
        self.with(py, |i| {
            serde_json::to_string(&i.finish().map_err(py_error)?)
                .map_err(|e| PyValueError::new_err(e.to_string()))
        })
    }
    fn close(&self, py: Python<'_>) -> PyResult<()> {
        self.with(py, |i| i.close().map_err(py_error))
    }
    #[getter]
    fn next_offset(&self, py: Python<'_>) -> PyResult<i64> {
        self.with(py, |i| Ok(i.next_offset()))
    }
    #[getter]
    fn closed(&self, py: Python<'_>) -> PyResult<bool> {
        self.with(py, |i| Ok(i.is_closed()))
    }
    #[getter]
    fn recovery_token(&self, py: Python<'_>) -> PyResult<String> {
        self.with(py, |i| {
            serde_json::to_string(&i.recovery_token())
                .map_err(|e| PyValueError::new_err(e.to_string()))
        })
    }
}
impl PyIngestor {
    fn with<T: Send>(
        &self,
        py: Python<'_>,
        f: impl FnOnce(&mut PartitionIngestor) -> PyResult<T> + Send,
    ) -> PyResult<T> {
        py.detach(|| {
            f(&mut *self
                .inner
                .lock()
                .map_err(|_| PyOSError::new_err("ingestor lock poisoned"))?)
        })
    }
}
