use std::io::Cursor;

use arrow::array::{Array, RecordBatch, StructArray};
use arrow::compute::concat;
use arrow::datatypes::SchemaRef;
use arrow::ipc::{reader::StreamReader, writer::StreamWriter};
use fsspec_rs::FsResult;

use crate::read::{arrow_error, nullable_fields};
use crate::value::{invalid, DecodedValues, EncodedValue, ValueCodec, ValueCodecOptions};

pub(crate) struct ArrowValueCodec {
    schema: SchemaRef,
    max_rows: usize,
    max_bytes: usize,
}
impl ArrowValueCodec {
    pub(crate) fn new(options: &ValueCodecOptions) -> FsResult<Self> {
        if options.avro_schema.is_some()
            || options.schema_id.is_some()
            || !options.avro_writers.is_empty()
        {
            return Err(invalid("Arrow values do not use Avro or Confluent framing"));
        }
        if options
            .options
            .keys()
            .any(|k| k != "max_rows_per_message" && k != "max_message_bytes")
        {
            return Err(invalid("unknown Arrow value option"));
        }
        let positive = |name: &str, default| -> FsResult<usize> {
            match options.options.get(name) {
                None => Ok(default),
                Some(value) => value
                    .as_u64()
                    .and_then(|v| usize::try_from(v).ok())
                    .filter(|v| *v > 0)
                    .ok_or_else(|| invalid(format!("{name} must be a positive integer"))),
            }
        };
        Ok(Self {
            schema: options
                .schema
                .clone()
                .ok_or_else(|| invalid("Arrow values require value_schema"))?,
            max_rows: positive("max_rows_per_message", 1024)?,
            max_bytes: positive("max_message_bytes", 1_000_000)?,
        })
    }
    fn encode_part(
        &self,
        batch: RecordBatch,
        budget: usize,
        output: &mut Vec<EncodedValue>,
    ) -> FsResult<()> {
        let mut bytes = Vec::new();
        let mut writer = StreamWriter::try_new(&mut bytes, &self.schema).map_err(arrow_error)?;
        writer.write(&batch).map_err(arrow_error)?;
        writer.finish().map_err(arrow_error)?;
        drop(writer);
        if bytes.len() <= budget {
            output.push(EncodedValue {
                rows: batch.num_rows(),
                value: Some(bytes),
            });
        } else if batch.num_rows() > 1 {
            let mid = batch.num_rows() / 2;
            drop(bytes);
            self.encode_part(batch.slice(0, mid), budget, output)?;
            self.encode_part(batch.slice(mid, batch.num_rows() - mid), budget, output)?;
        } else {
            return Err(invalid(
                "one Arrow row exceeds max_message_bytes including its schema and envelope",
            ));
        }
        Ok(())
    }
}
impl ValueCodec for ArrowValueCodec {
    fn schema(&self) -> Option<&SchemaRef> {
        Some(&self.schema)
    }
    fn batched(&self) -> bool {
        true
    }
    fn max_message_bytes(&self) -> Option<usize> {
        Some(self.max_bytes)
    }
    fn decode(&self, values: &[Option<&[u8]>]) -> FsResult<DecodedValues> {
        let batches = values
            .iter()
            .map(|value| {
                let Some(bytes) = value else {
                    return Ok(None);
                };
                if bytes.len() > self.max_bytes {
                    return Err(invalid("Arrow value exceeds max_message_bytes"));
                }
                let mut reader =
                    StreamReader::try_new(Cursor::new(*bytes), None).map_err(arrow_error)?;
                if reader.schema() != self.schema {
                    return Err(invalid("Arrow value schema differs from value_schema"));
                }
                let batch = reader
                    .next()
                    .ok_or_else(|| invalid("Arrow value must contain one record batch"))?
                    .map_err(arrow_error)?;
                if batch.num_rows() == 0 || batch.num_rows() > self.max_rows {
                    return Err(invalid(
                        "Arrow value row count is outside max_rows_per_message",
                    ));
                }
                if reader.next().transpose().map_err(arrow_error)?.is_some()
                    || reader.get_ref().position() != bytes.len() as u64
                {
                    return Err(invalid(
                        "Arrow value must contain exactly one record batch and no trailing data",
                    ));
                }
                Ok(Some(batch))
            })
            .collect::<FsResult<Vec<_>>>()?;
        combine(&self.schema, &batches)
    }
    fn encode(&self, batch: &RecordBatch, max_value_bytes: usize) -> FsResult<Vec<EncodedValue>> {
        if batch.schema() != self.schema {
            return Err(invalid("Arrow input schema differs from value_schema"));
        }
        let mut output = Vec::new();
        for start in (0..batch.num_rows()).step_by(self.max_rows) {
            self.encode_part(
                batch.slice(start, self.max_rows.min(batch.num_rows() - start)),
                max_value_bytes.min(self.max_bytes),
                &mut output,
            )?;
        }
        Ok(output)
    }
}

pub(crate) fn combine(
    schema: &SchemaRef,
    batches: &[Option<RecordBatch>],
) -> FsResult<DecodedValues> {
    let fields = nullable_fields(schema);
    let arrays = batches
        .iter()
        .map(|batch| match batch {
            None => Ok(StructArray::new_null(fields.clone(), 1)),
            Some(batch) => {
                if batch.schema().fields() != schema.fields() {
                    return Err(invalid("value decoder returned a different schema"));
                }
                if fields.is_empty() {
                    return Ok(StructArray::new_empty_fields(batch.num_rows(), None));
                }
                StructArray::try_new(fields.clone(), batch.columns().to_vec(), None)
                    .map_err(arrow_error)
            }
        })
        .collect::<FsResult<Vec<_>>>()?;
    let values = if arrays.is_empty() {
        StructArray::new_null(fields, 0)
    } else {
        concat(&arrays.iter().map(|a| a as &dyn Array).collect::<Vec<_>>())
            .map_err(arrow_error)?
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
