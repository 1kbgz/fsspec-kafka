use crate::transaction::py_error;
use arrow::ipc::reader::StreamReader;
use fsspec_data::sink::{DataSink, DataWriter, RecoveryAction, WriteMode};
use fsspec_kafka::{KafkaSinkOptions, KafkaTableSink, KafkaTableWriter, TransactionOptions};
use pyo3::{
    exceptions::{PyOSError, PyValueError},
    prelude::*,
};
use std::{collections::HashMap, io::Cursor, sync::Mutex, time::Duration};

type Limits = (usize, usize, usize, usize);
fn options(timeout: f64, limits: Limits) -> PyResult<KafkaSinkOptions> {
    Ok(KafkaSinkOptions {
        transaction: TransactionOptions {
            timeout: Duration::try_from_secs_f64(timeout)
                .map_err(|_| PyValueError::new_err("invalid timeout"))?,
            max_batch_bytes: limits.0,
            max_batch_messages: limits.1,
        },
        max_metadata_bytes: limits.2,
        max_metadata_scan_bytes: limits.3,
    })
}
fn invalid(e: impl std::fmt::Display) -> PyErr {
    PyValueError::new_err(e.to_string())
}
#[pyclass(name = "RustKafkaSink")]
pub struct PyKafkaSink {
    inner: KafkaTableSink,
}
#[pymethods]
impl PyKafkaSink {
    #[new]
    fn new(config: HashMap<String, String>, topic: &str, metadata_topic: &str) -> PyResult<Self> {
        Ok(Self {
            inner: KafkaTableSink::new(config, topic, metadata_topic).map_err(py_error)?,
        })
    }
    fn open_writer(
        &self,
        py: Python<'_>,
        schema: Vec<u8>,
        mode: &str,
        timeout: f64,
        limits: Limits,
    ) -> PyResult<PyKafkaWriter> {
        let mode = match mode {
            "create" => WriteMode::Create,
            "append" => WriteMode::Append,
            "replace" => WriteMode::Replace,
            _ => {
                return Err(PyValueError::new_err(
                    "mode must be create, append, or replace",
                ))
            }
        };
        let options = options(timeout, limits)?;
        py.detach(|| {
            let reader = StreamReader::try_new(Cursor::new(schema), None).map_err(invalid)?;
            let max_batch_bytes = options.transaction.max_batch_bytes;
            Ok(PyKafkaWriter {
                inner: Mutex::new(
                    self.inner
                        .open_writer(reader.schema(), mode, options)
                        .map_err(py_error)?,
                ),
                max_batch_bytes,
            })
        })
    }
    fn resolve(
        &self,
        py: Python<'_>,
        token: &str,
        timeout: f64,
        limits: Limits,
    ) -> PyResult<String> {
        let token = serde_json::from_str(token).map_err(invalid)?;
        let options = options(timeout, limits)?;
        py.detach(|| {
            serde_json::to_string(&self.inner.resolve(&token, &options).map_err(py_error)?)
                .map_err(invalid)
        })
    }
}
#[pyclass(name = "RustKafkaWriter")]
pub struct PyKafkaWriter {
    inner: Mutex<KafkaTableWriter>,
    max_batch_bytes: usize,
}
impl PyKafkaWriter {
    fn with<T: Send>(
        &self,
        py: Python<'_>,
        f: impl FnOnce(&mut KafkaTableWriter) -> PyResult<T> + Send,
    ) -> PyResult<T> {
        py.detach(|| {
            let mut guard = self
                .inner
                .lock()
                .map_err(|_| PyOSError::new_err("writer lock poisoned"))?;
            f(&mut guard)
        })
    }
}
#[pymethods]
impl PyKafkaWriter {
    #[getter]
    fn closed(&self, py: Python<'_>) -> PyResult<bool> {
        self.with(py, |w| Ok(w.is_closed()))
    }
    #[getter]
    fn position(&self, py: Python<'_>) -> PyResult<u64> {
        self.with(py, |w| Ok(w.position()))
    }
    #[getter]
    fn recovery_token(&self, py: Python<'_>) -> PyResult<String> {
        self.with(py, |w| {
            serde_json::to_string(&w.recovery_token()).map_err(invalid)
        })
    }
    fn write_batch(
        &self,
        py: Python<'_>,
        data: Vec<u8>,
        expected_position: u64,
        key: &str,
    ) -> PyResult<String> {
        if data.len() > self.max_batch_bytes {
            return Err(PyValueError::new_err("IPC batch exceeds max_batch_bytes"));
        }
        self.with(py, |w| {
            let mut reader = StreamReader::try_new(Cursor::new(data), None).map_err(invalid)?;
            let batch = reader
                .next()
                .ok_or_else(|| PyValueError::new_err("expected one batch"))?
                .map_err(invalid)?;
            if reader.next().is_some() {
                return Err(PyValueError::new_err("expected one batch"));
            }
            serde_json::to_string(
                &w.write_batch(expected_position, key, &batch)
                    .map_err(py_error)?,
            )
            .map_err(invalid)
        })
    }
    fn flush(&self, py: Python<'_>) -> PyResult<()> {
        self.with(py, |w| w.flush().map_err(py_error))
    }
    fn commit(&self, py: Python<'_>) -> PyResult<String> {
        self.with(py, |w| {
            serde_json::to_string(&w.commit().map_err(py_error)?).map_err(invalid)
        })
    }
    fn finish(&self, py: Python<'_>) -> PyResult<String> {
        self.with(py, |w| {
            serde_json::to_string(&w.finish().map_err(py_error)?).map_err(invalid)
        })
    }
    fn abort(&self, py: Python<'_>) -> PyResult<()> {
        self.with(py, |w| w.abort().map_err(py_error))
    }
    fn resolve(&self, py: Python<'_>, retry: bool) -> PyResult<String> {
        self.with(py, |w| {
            serde_json::to_string(
                &w.resolve(if retry {
                    RecoveryAction::Retry
                } else {
                    RecoveryAction::Observe
                })
                .map_err(py_error)?,
            )
            .map_err(invalid)
        })
    }
}
