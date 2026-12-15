//! Graph value adapters for relational operators whose Arrow representation
//! does not have Cypher equality or ordering semantics.
use crate::context::{provider_error, GraphExecutionContext};
use datafusion::{
    arrow::{
        array::{Array, ArrayRef, BinaryArray, BooleanArray, ListArray, StringArray, StructArray, UInt64Array},
        compute::{concat_batches, filter_record_batch, take},
        datatypes::DataType,
        record_batch::RecordBatch,
    },
    common::{DataFusionError, Result},
    execution::SendableRecordBatchStream,
    physical_plan::stream::RecordBatchStreamAdapter,
};
use futures::{stream, TryStreamExt};
use hydradb_graph_provider::{MissingEntityPolicy, NodeFetchKey, NodeFetchRequest, PropertyProjection};
use hydradb_graph_types::{canonical_value_data_type, cypher_order_cmp, CypherValue, NodeId};
use std::{cmp::Ordering, sync::Arc};

fn error(error: impl std::fmt::Display) -> DataFusionError {
    DataFusionError::Execution(error.to_string())
}

use crate::value_decoding::decode_array_value;

pub(crate) fn sort(
    mut input: SendableRecordBatchStream,
    keys: Vec<(String, bool, bool)>,
    context: Arc<GraphExecutionContext>,
) -> Result<SendableRecordBatchStream> {
    let schema = input.schema();
    let output_schema = Arc::clone(&schema);
    let output = stream::once(async move {
        let mut batches = Vec::new();
        let mut input_bytes = 0_u64;
        while let Some(batch) = input.try_next().await? {
            context.check_query()?;
            if batch.num_rows() == 0 {
                continue;
            }
            input_bytes = input_bytes.saturating_add(batch.get_array_memory_size() as u64);
            context.consume_retained_bytes(batch.get_array_memory_size() as u64)?;
            if batches.len() == batches.capacity() {
                let capacity = batches.capacity().max(1).saturating_mul(2);
                context.consume_retained_bytes(capacity.saturating_mul(std::mem::size_of::<RecordBatch>()) as u64)?;
                batches.reserve_exact(capacity - batches.len());
            }
            batches.push(batch);
        }
        if batches.is_empty() {
            return Ok(None);
        }
        context.consume_retained_bytes(input_bytes)?;
        let batch = concat_batches(&schema, &batches)?;
        drop(batches);
        context.consume_retained_bytes(keys.len().saturating_mul(std::mem::size_of::<(Vec<CypherValue>, bool, bool)>()) as u64)?;
        let keys = keys
            .into_iter()
            .map(|(name, ascending, nulls_first)| {
                let array = batch.column(batch.schema().index_of(&name)?);
                context.consume_retained_bytes(decoded_value_bytes(array))?;
                let values = (0..batch.num_rows())
                    .map(|row| decode_array_value(array, row))
                    .collect::<Result<Vec<_>>>()?;
                Ok((values, ascending, nulls_first))
            })
            .collect::<Result<Vec<_>>>()?;
        context.consume_retained_bytes(batch.num_rows().saturating_mul(std::mem::size_of::<u64>()) as u64)?;
        let mut indices: Vec<u64> = (0..batch.num_rows() as u64).collect();
        indices.sort_unstable_by(|a, b| {
            for (values, ascending, nulls_first) in &keys {
                let left = &values[*a as usize];
                let right = &values[*b as usize];
                let null = |v: &CypherValue| matches!(v, CypherValue::Null | CypherValue::Missing);
                let ordering = match (null(left), null(right)) {
                    (true, true) => Ordering::Equal,
                    (true, false) => {
                        if *nulls_first {
                            Ordering::Less
                        } else {
                            Ordering::Greater
                        }
                    }
                    (false, true) => {
                        if *nulls_first {
                            Ordering::Greater
                        } else {
                            Ordering::Less
                        }
                    }
                    _ => {
                        let c = cypher_order_cmp(left, right);
                        if *ascending {
                            c
                        } else {
                            c.reverse()
                        }
                    }
                };
                if ordering != Ordering::Equal {
                    return ordering;
                }
            }
            a.cmp(b)
        });
        drop(keys);
        context.check_query()?;
        context.consume_retained_bytes(
            input_bytes.saturating_add(batch.num_columns().saturating_mul(std::mem::size_of::<ArrayRef>()) as u64),
        )?;
        let indices = UInt64Array::from(indices);
        RecordBatch::try_new(
            Arc::clone(&schema),
            batch
                .columns()
                .iter()
                .map(|array| take(array.as_ref(), &indices, None).map_err(Into::into))
                .collect::<Result<Vec<_>>>()?,
        )
        .map(Some)
        .map_err(DataFusionError::from)
    })
    .try_filter_map(|batch| futures::future::ready(Ok(batch)));
    Ok(Box::pin(RecordBatchStreamAdapter::new(output_schema, output)))
}

fn decoded_value_bytes(array: &ArrayRef) -> u64 {
    let value_size = std::mem::size_of::<CypherValue>() as u64;
    let inline = (array.len() as u64).saturating_mul(value_size);
    let heap = if array.data_type() == &canonical_value_data_type() {
        let values = array.as_any().downcast_ref::<StructArray>().expect("canonical value struct");
        let strings = values
            .column(4)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("canonical string child");
        let payloads = values
            .column(5)
            .as_any()
            .downcast_ref::<BinaryArray>()
            .expect("canonical payload child");
        // Each nested value requires a codec tag. Reserve two value slots per
        // payload byte to cover decoded containers, map nodes and their slack
        // before the codec allocates them. Primitive fields avoid this bound.
        (strings.values().len() as u64)
            .saturating_mul(2)
            .saturating_add((payloads.values().len() as u64).saturating_mul(value_size.saturating_mul(2)))
    } else {
        match array.data_type() {
            DataType::Null
            | DataType::Boolean
            | DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64
            | DataType::Float16
            | DataType::Float32
            | DataType::Float64 => 0,
            DataType::Decimal32(_, scale) => (array.len() as u64).saturating_mul(11 + u64::from(scale.unsigned_abs()) + 3),
            DataType::Decimal64(_, scale) => (array.len() as u64).saturating_mul(20 + u64::from(scale.unsigned_abs()) + 3),
            DataType::Decimal128(_, scale) => (array.len() as u64).saturating_mul(40 + u64::from(scale.unsigned_abs()) + 3),
            DataType::Decimal256(_, scale) => (array.len() as u64).saturating_mul(78 + u64::from(scale.unsigned_abs()) + 3),
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View | DataType::Binary | DataType::LargeBinary | DataType::BinaryView => {
                (array.get_array_memory_size() as u64).saturating_mul(2)
            }
            _ => (array.get_array_memory_size() as u64).saturating_mul(value_size.saturating_mul(2)),
        }
    };
    inline.saturating_add(heap)
}

pub(crate) fn labels(
    input: SendableRecordBatchStream,
    binding: String,
    labels: Vec<String>,
    context: Arc<GraphExecutionContext>,
) -> Result<SendableRecordBatchStream> {
    let schema = input.schema();
    let output = stream::try_unfold(input, move |mut input| {
        let binding = binding.clone();
        let labels = labels.clone();
        let context = Arc::clone(&context);
        async move {
            while let Some(batch) = input.try_next().await? {
                context.check_query()?;
                let ids = batch
                    .column(batch.schema().index_of(&binding)?)
                    .as_any()
                    .downcast_ref::<UInt64Array>()
                    .ok_or_else(|| error("label filter needs node IDs"))?;
                let entities = (0..ids.len())
                    .filter(|row| !ids.is_null(*row))
                    .map(|row| NodeFetchKey {
                        input_ordinal: row as u64,
                        node_id: NodeId(ids.value(row)),
                    })
                    .collect();
                let mut matches = vec![false; batch.num_rows()];
                let mut fetched = context
                    .input_read_view()
                    .fetch_nodes(NodeFetchRequest {
                        entities,
                        projection: PropertyProjection {
                            properties: hydradb_graph_provider::PropertySelection::None,
                            include_labels: true,
                        },
                        missing: MissingEntityPolicy::Preserve,
                    })
                    .map_err(provider_error)?;
                while let Some(nodes) = fetched.try_next().await.map_err(provider_error)? {
                    let ordinals = nodes
                        .column(0)
                        .as_any()
                        .downcast_ref::<UInt64Array>()
                        .ok_or_else(|| error("invalid node ordinals"))?;
                    let exists = nodes
                        .column(2)
                        .as_any()
                        .downcast_ref::<BooleanArray>()
                        .ok_or_else(|| error("invalid node existence"))?;
                    let actual = nodes
                        .column(3)
                        .as_any()
                        .downcast_ref::<ListArray>()
                        .ok_or_else(|| error("invalid node labels"))?;
                    for row in 0..nodes.num_rows() {
                        let ordinal = usize::try_from(ordinals.value(row)).map_err(error)?;
                        let slot = matches.get_mut(ordinal).ok_or_else(|| error("invalid fetched node ordinal"))?;
                        if !exists.is_null(row) && exists.value(row) && !actual.is_null(row) {
                            let list = actual.value(row);
                            let list = list
                                .as_any()
                                .downcast_ref::<StringArray>()
                                .ok_or_else(|| error("invalid label values"))?;
                            *slot = labels.iter().all(|label| list.iter().flatten().any(|actual| actual == label));
                        }
                    }
                }
                let output = filter_record_batch(&batch, &BooleanArray::from(matches))?;
                if output.num_rows() > 0 {
                    return Ok(Some((output, input)));
                }
            }
            Ok(None)
        }
    });
    Ok(Box::pin(RecordBatchStreamAdapter::new(schema, output)))
}
