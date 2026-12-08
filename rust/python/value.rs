use std::sync::Arc;

use arrow::{
    array::{Array, RecordBatch, StructArray},
    datatypes::SchemaRef,
};
use fsspec_kafka::{
    ConfiguredValueCodec, DecodedValues, EncodedValue, ValueCodec, ValueCodecOptions,
    ValueFormatRegistry, DEFAULT_VALUE_FORMATS,
};
use fsspec_rs::{FsError, FsResult};
use pyo3::{
    prelude::*,
    types::{PyBytes, PyCapsule, PyDict, PyList},
};

use super::fs::fs_error;
fn error(e: PyErr) -> FsError {
    FsError::Other(format!("value format callback failed: {e}"))
}
fn options_dict<'py>(py: Python<'py>, options: &ValueCodecOptions) -> PyResult<Bound<'py, PyDict>> {
    let args = PyDict::new(py);
    args.set_item(
        "schema",
        options
            .schema
            .as_ref()
            .map(|s| export_schema(py, s))
            .transpose()?,
    )?;
    args.set_item("avro_schema", &options.avro_schema)?;
    args.set_item("avro_writers", &options.avro_writers)?;
    args.set_item("schema_id", options.schema_id)?;
    args.set_item(
        "options",
        py.import("json")?
            .call_method1("loads", (serde_json::to_string(&options.options).unwrap(),))?,
    )?;
    Ok(args)
}
struct PythonCodec {
    implementation: Py<PyAny>,
    schema: SchemaRef,
    batched: bool,
    max_bytes: Option<usize>,
}
impl ValueCodec for PythonCodec {
    fn schema(&self) -> Option<&SchemaRef> {
        Some(&self.schema)
    }
    fn batched(&self) -> bool {
        self.batched
    }
    fn max_message_bytes(&self) -> Option<usize> {
        self.max_bytes
    }
    fn decode(&self, inputs: &[Option<&[u8]>]) -> FsResult<DecodedValues> {
        let batches = Python::attach(|py| {
            let values = PyList::empty(py);
            for value in inputs {
                values.append(value.map(|v| PyBytes::new(py, v)))?;
            }
            let result = self
                .implementation
                .bind(py)
                .call_method1("decode", (values,))?;
            let batches = result
                .try_iter()?
                .map(|b| {
                    let b = b?;
                    if b.is_none() {
                        Ok(None)
                    } else {
                        import_batch(&b).map(Some)
                    }
                })
                .collect::<PyResult<Vec<_>>>()?;
            Ok::<_, PyErr>(batches)
        })
        .map_err(error)?;
        if batches.len() != inputs.len()
            || batches
                .iter()
                .zip(inputs)
                .any(|(b, input)| b.is_none() != input.is_none())
        {
            return Err(FsError::InvalidArgument(
                "decoder must return one batch per value and None only for tombstones".into(),
            ));
        }
        let fields = self
            .schema
            .fields()
            .iter()
            .map(|f| Arc::new(f.as_ref().clone().with_nullable(true)))
            .collect::<arrow::datatypes::Fields>();
        let arrays = batches
            .iter()
            .map(|batch| match batch {
                None => Ok(StructArray::new_null(fields.clone(), 1)),
                Some(batch) => {
                    if batch.num_rows() == 0 || (!self.batched && batch.num_rows() != 1) {
                        return Err(FsError::InvalidArgument(
                            "decoder changed message cardinality".into(),
                        ));
                    }
                    if batch.schema().fields() != self.schema.fields() {
                        return Err(FsError::InvalidArgument(
                            "decoder schema differs from declared schema".into(),
                        ));
                    }
                    if fields.is_empty() {
                        return Ok(StructArray::new_empty_fields(batch.num_rows(), None));
                    }
                    StructArray::try_new(fields.clone(), batch.columns().to_vec(), None)
                        .map_err(|e| FsError::Other(e.to_string()))
                }
            })
            .collect::<FsResult<Vec<_>>>()?;
        let values = if arrays.is_empty() {
            StructArray::new_null(fields, 0)
        } else {
            arrow::compute::concat(&arrays.iter().map(|a| a as &dyn Array).collect::<Vec<_>>())
                .map_err(|e| FsError::Other(e.to_string()))?
                .as_any()
                .downcast_ref::<StructArray>()
                .unwrap()
                .clone()
        };
        Ok(DecodedValues {
            values,
            rows_per_message: batches
                .iter()
                .map(|b| b.as_ref().map_or(1, RecordBatch::num_rows))
                .collect(),
        })
    }
    fn encode(&self, batch: &RecordBatch, max_value_bytes: usize) -> FsResult<Vec<EncodedValue>> {
        Python::attach(|py| {
            let result = self
                .implementation
                .bind(py)
                .call_method1("encode", (export_batch(py, batch)?, max_value_bytes))?;
            result
                .try_iter()?
                .map(|item| {
                    let item = item?;
                    let (rows, value): (usize, Option<Vec<u8>>) = item.extract()?;
                    Ok(EncodedValue { rows, value })
                })
                .collect::<PyResult<Vec<_>>>()
        })
        .map_err(error)
    }
}
#[pyclass]
struct NativeValueFormatRegistry(Option<ValueFormatRegistry>);
impl NativeValueFormatRegistry {
    fn registry(&self) -> &ValueFormatRegistry {
        self.0.as_ref().unwrap_or(&DEFAULT_VALUE_FORMATS)
    }
}
#[pymethods]
impl NativeValueFormatRegistry {
    #[new]
    fn new(shared: bool) -> Self {
        Self((!shared).then(ValueFormatRegistry::new))
    }
    fn register(&self, name: &str, factory: Py<PyAny>, replace: bool) -> PyResult<()> {
        self.registry()
            .register(
                name,
                move |options: &ValueCodecOptions| {
                    Python::attach(|py| {
                        let implementation = factory
                            .bind(py)
                            .call((), Some(&options_dict(py, options)?))?;
                        let schema = import_schema(&implementation.getattr("schema")?)?;
                        let batched = implementation.getattr("batched")?.extract()?;
                        let max_bytes: Option<usize> =
                            implementation.getattr("max_message_bytes")?.extract()?;
                        if max_bytes == Some(0) {
                            return Err(pyo3::exceptions::PyValueError::new_err(
                                "max_message_bytes must be positive",
                            ));
                        }
                        Ok(Arc::new(PythonCodec {
                            implementation: implementation.unbind(),
                            schema,
                            batched,
                            max_bytes,
                        }) as Arc<dyn ValueCodec>)
                    })
                    .map_err(error)
                },
                replace,
            )
            .map_err(fs_error)
    }
    fn registered(&self, name: &str) -> PyResult<bool> {
        self.registry().registered(name).map_err(fs_error)
    }
    fn names(&self) -> Vec<String> {
        self.registry().names()
    }
    fn get(
        &self,
        name: &str,
        options: &str,
        schema: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<NativeValueCodec> {
        let mut options: ValueCodecOptions = serde_json::from_str(options)
            .map_err(|e| pyo3::exceptions::PyValueError::new_err(e.to_string()))?;
        options.schema = schema.map(import_schema).transpose()?;
        self.registry()
            .configure(name, &options)
            .map(NativeValueCodec)
            .map_err(fs_error)
    }
}
#[pyclass]
pub(crate) struct NativeValueCodec(pub(crate) ConfiguredValueCodec);
#[pymethods]
impl NativeValueCodec {
    fn encode<'py>(
        &self,
        py: Python<'py>,
        batch: &Bound<'_, PyAny>,
        max_value_bytes: usize,
    ) -> PyResult<Vec<(usize, Option<Bound<'py, PyBytes>>)>> {
        let batch = import_batch(batch)?;
        let codec = self.0.codec();
        let budget = codec
            .max_message_bytes()
            .unwrap_or(usize::MAX)
            .min(max_value_bytes);
        let values = codec.encode(&batch, budget).map_err(fs_error)?;
        let mut remaining = batch.num_rows();
        for value in &values {
            if value.rows == 0
                || value.rows > remaining
                || (!codec.batched() && value.rows != 1)
                || (value.value.is_none() && value.rows != 1)
            {
                return Err(pyo3::exceptions::PyValueError::new_err(
                    "value encoder returned inconsistent row counts",
                ));
            }
            if value.value.as_ref().is_some_and(|v| v.len() > budget) {
                return Err(pyo3::exceptions::PyValueError::new_err(
                    "encoded value exceeds byte budget",
                ));
            }
            remaining -= value.rows;
        }
        if remaining != 0 {
            return Err(pyo3::exceptions::PyValueError::new_err(
                "value encoder omitted input rows",
            ));
        }
        Ok(values
            .into_iter()
            .map(|v| (v.rows, v.value.map(|b| PyBytes::new(py, &b))))
            .collect())
    }
    fn decode(
        &self,
        py: Python<'_>,
        inputs: Vec<Option<Vec<u8>>>,
    ) -> PyResult<(Py<PyAny>, Vec<usize>)> {
        self.0
            .codec()
            .decode(&inputs.iter().map(|v| v.as_deref()).collect::<Vec<_>>())
            .map_err(fs_error)
            .and_then(|v| {
                Ok((
                    export_array(py, v.values.to_data(), "Array", None)?,
                    v.rows_per_message,
                ))
            })
    }
}
pub(super) fn register(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_class::<NativeValueFormatRegistry>()?;
    DEFAULT_VALUE_FORMATS.set_discovery(Arc::new(|name| {
        Python::attach(|py| {
            py.import("fsspec_kafka.value_formats")?
                .getattr("DEFAULT_VALUE_FORMATS")?
                .call_method1("_discover", (name,))
                .map(|_| ())
        })
        .map_err(error)
    }));
    Ok(())
}

fn import_schema(value: &Bound<'_, PyAny>) -> PyResult<SchemaRef> {
    let capsule = value.call_method0("__arrow_c_schema__")?;
    let pointer = capsule
        .cast::<PyCapsule>()?
        .pointer_checked(Some(c"arrow_schema"))?;
    // The capsule remains alive while Arrow copies its schema.
    let schema = unsafe {
        arrow::datatypes::Schema::try_from(pointer.cast::<arrow::ffi::FFI_ArrowSchema>().as_ref())
    };
    schema
        .map(Arc::new)
        .map_err(|e| pyo3::exceptions::PyValueError::new_err(e.to_string()))
}
fn import_batch(value: &Bound<'_, PyAny>) -> PyResult<RecordBatch> {
    let capsules = value.call_method0("__arrow_c_array__")?;
    let schema = capsules.get_item(0)?;
    let array = capsules.get_item(1)?;
    let schema = schema
        .cast::<PyCapsule>()?
        .pointer_checked(Some(c"arrow_schema"))?;
    let array = array
        .cast::<PyCapsule>()?
        .pointer_checked(Some(c"arrow_array"))?;
    // Move ownership out of both capsules, leaving their release callbacks empty.
    let (data, batch_schema) = unsafe {
        let schema = arrow::ffi::FFI_ArrowSchema::from_raw(schema.cast().as_ptr());
        let array = arrow::ffi::FFI_ArrowArray::from_raw(array.cast().as_ptr());
        let batch_schema = arrow::datatypes::Schema::try_from(&schema)
            .map_err(|e| pyo3::exceptions::PyValueError::new_err(e.to_string()))?;
        let data = arrow::ffi::from_ffi(array, &schema)
            .map_err(|e| pyo3::exceptions::PyValueError::new_err(e.to_string()))?;
        (data, batch_schema)
    };
    if !matches!(data.data_type(), arrow::datatypes::DataType::Struct(_)) {
        return Err(pyo3::exceptions::PyTypeError::new_err(
            "expected a record batch",
        ));
    }
    let values = StructArray::from(data);
    if values.null_count() != 0 {
        return Err(pyo3::exceptions::PyValueError::new_err(
            "record batch has null rows",
        ));
    }
    RecordBatch::try_new_with_options(
        Arc::new(batch_schema),
        values.columns().to_vec(),
        &arrow::array::RecordBatchOptions::new().with_row_count(Some(values.len())),
    )
    .map_err(|e| pyo3::exceptions::PyValueError::new_err(e.to_string()))
}
fn export_schema(py: Python<'_>, schema: &SchemaRef) -> PyResult<Py<PyAny>> {
    let ffi = arrow::ffi::FFI_ArrowSchema::try_from(schema.as_ref())
        .map_err(|e| pyo3::exceptions::PyValueError::new_err(e.to_string()))?;
    let capsule = PyCapsule::new_with_value(py, ffi, c"arrow_schema")?;
    py.import("pyarrow")?
        .getattr("Schema")?
        .call_method1("_import_from_c_capsule", (capsule,))
        .map(Bound::unbind)
}
fn export_array(
    py: Python<'_>,
    data: arrow::array::ArrayData,
    class: &str,
    batch_schema: Option<&arrow::datatypes::Schema>,
) -> PyResult<Py<PyAny>> {
    let (array, mut schema) = arrow::ffi::to_ffi(&data)
        .map_err(|e| pyo3::exceptions::PyValueError::new_err(e.to_string()))?;
    if let Some(batch_schema) = batch_schema {
        schema = arrow::ffi::FFI_ArrowSchema::try_from(batch_schema)
            .map_err(|e| pyo3::exceptions::PyValueError::new_err(e.to_string()))?;
    }
    let schema = PyCapsule::new_with_value(py, schema, c"arrow_schema")?;
    let array = PyCapsule::new_with_value(py, array, c"arrow_array")?;
    py.import("pyarrow")?
        .getattr(class)?
        .call_method1("_import_from_c_capsule", (schema, array))
        .map(Bound::unbind)
}
fn export_batch(py: Python<'_>, batch: &RecordBatch) -> PyResult<Py<PyAny>> {
    export_array(
        py,
        StructArray::from(batch.clone()).to_data(),
        "RecordBatch",
        Some(batch.schema().as_ref()),
    )
}
