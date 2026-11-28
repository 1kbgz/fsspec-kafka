use std::{collections::HashMap, sync::Mutex, time::Duration};

use fsspec_kafka::{NewMessage, TransactionOptions, TransactionalProducer};
use fsspec_rs::{ErrorKind, OperationError};
use pyo3::{
    exceptions::{
        PyFileExistsError, PyFileNotFoundError, PyNotImplementedError, PyOSError,
        PyPermissionError, PyValueError,
    },
    prelude::*,
};

type InputMessage = (
    Option<Vec<u8>>,
    Option<Vec<u8>>,
    Option<i32>,
    Option<i64>,
    Vec<(String, Option<Vec<u8>>)>,
);

pub(crate) fn py_error(error: OperationError) -> PyErr {
    let exception = match error.kind() {
        ErrorKind::AlreadyExists => PyFileExistsError::new_err(error.to_string()),
        ErrorKind::NotSupported => PyNotImplementedError::new_err(error.to_string()),
        ErrorKind::Invalid => PyValueError::new_err(error.to_string()),
        ErrorKind::NotFound => PyFileNotFoundError::new_err(error.to_string()),
        ErrorKind::PermissionDenied => PyPermissionError::new_err(error.to_string()),
        _ => PyOSError::new_err(error.to_string()),
    };
    Python::attach(|py| {
        let _ = exception.value(py).setattr("kind", error.kind().as_str());
        let _ = exception
            .value(py)
            .setattr("retry_safe", error.retry_safe());
    });
    exception
}

#[pyclass(name = "RustTransactionalProducer")]
pub struct PyTransactionalProducer {
    inner: Mutex<TransactionalProducer>,
}
impl PyTransactionalProducer {
    fn with<T: Send>(
        &self,
        py: Python<'_>,
        f: impl FnOnce(&mut TransactionalProducer) -> PyResult<T> + Send,
    ) -> PyResult<T> {
        py.detach(|| {
            let mut writer = self
                .inner
                .lock()
                .map_err(|_| PyOSError::new_err("producer lock poisoned"))?;
            f(&mut writer)
        })
    }
}
#[pymethods]
impl PyTransactionalProducer {
    #[new]
    fn new(
        py: Python<'_>,
        config: HashMap<String, String>,
        transactional_id: &str,
        timeout: f64,
        max_batch_bytes: usize,
        max_batch_messages: usize,
    ) -> PyResult<Self> {
        let timeout = Duration::try_from_secs_f64(timeout)
            .map_err(|_| PyValueError::new_err("invalid timeout"))?;
        py.detach(|| {
            Ok(Self {
                inner: Mutex::new(
                    TransactionalProducer::new(
                        &config,
                        transactional_id,
                        TransactionOptions {
                            timeout,
                            max_batch_bytes,
                            max_batch_messages,
                        },
                    )
                    .map_err(py_error)?,
                ),
            })
        })
    }
    #[getter]
    fn state(&self, py: Python<'_>) -> PyResult<&'static str> {
        self.with(py, |w| Ok(w.state().as_str()))
    }
    fn begin(&self, py: Python<'_>) -> PyResult<()> {
        self.with(py, |w| w.begin().map_err(py_error))
    }
    fn produce(
        &self,
        py: Python<'_>,
        topic: &str,
        messages: Vec<InputMessage>,
    ) -> PyResult<Vec<(i32, i64)>> {
        let messages = messages
            .into_iter()
            .map(
                |(value, key, partition, timestamp_ms, headers)| NewMessage {
                    value,
                    key,
                    partition,
                    timestamp_ms,
                    headers,
                },
            )
            .collect();
        self.with(py, |w| {
            Ok(w.produce(topic, messages)
                .map_err(py_error)?
                .into_iter()
                .map(|o| (o.partition, o.offset))
                .collect())
        })
    }
    fn commit(&self, py: Python<'_>) -> PyResult<()> {
        self.with(py, |w| w.commit().map_err(py_error))
    }
    fn abort(&self, py: Python<'_>) -> PyResult<()> {
        self.with(py, |w| w.abort().map_err(py_error))
    }
    fn close(&self, py: Python<'_>) -> PyResult<()> {
        self.with(py, |w| w.close().map_err(py_error))
    }
}
