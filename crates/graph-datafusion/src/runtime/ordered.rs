//! Preserve semantic index ordering as primitive ordinals that DataFusion can
//! compare without interpreting the canonical Cypher value struct layout.

use hydradb_graph_provider::OrderedRelationshipScanRequest;
use hydradb_graph_types::cypher_order_cmp;

use super::*;

pub const ORDER_VALUE: &str = "__graph_order_value";
pub const ORDER_PAIR: &str = "__graph_order_pair";
pub const ORDER_RID: &str = "__graph_order_rid";

pub(super) fn execute(
    node: Arc<GraphLogicalNode>,
    inputs: &[Arc<dyn ExecutionPlan>],
    partition: usize,
    task: Arc<TaskContext>,
    schema: SchemaRef,
    context: Arc<GraphExecutionContext>,
) -> Result<SendableRecordBatchStream> {
    let GraphOperator::OrderedRelationships {
        source,
        target,
        relationship,
        relationship_type,
        property,
        descending,
        lower_expression,
        upper_expression,
        lower_inclusive,
        upper_inclusive,
        ..
    } = &node.operator
    else {
        return Err(DataFusionError::Internal(
            "ordered relationship runtime received another operator".into(),
        ));
    };
    let bound = |index: u32| {
        literal_value(
            node.expressions
                .get(index as usize)
                .ok_or_else(|| DataFusionError::Plan("ordered relationship scan is missing a bound expression".into()))?,
        )
    };
    let request = OrderedRelationshipScanRequest {
        relationship_type: Arc::from(relationship_type.as_str()),
        property: Arc::from(property.as_str()),
        descending: *descending,
        lower: bound(*lower_expression)?,
        upper: bound(*upper_expression)?,
        lower_inclusive: *lower_inclusive,
        upper_inclusive: *upper_inclusive,
    };
    request.validate().map_err(provider_error)?;
    let ordered = context
        .capabilities()
        .relationship_scan
        .then(|| context.input_read_view().scan_relationships_ordered(request));
    let (input, provider_format) = match ordered {
        Some(Ok(provider)) => {
            let schema = hydradb_graph_types::canonical_relationship_binding_schema();
            (
                Box::pin(RecordBatchStreamAdapter::new(schema, provider.map_err(provider_error))) as SendableRecordBatchStream,
                true,
            )
        }
        None | Some(Err(GraphProviderError::UnsupportedCapability { .. })) => {
            let fallback = one_input(inputs, partition, task)?;
            let keys = vec![
                (format!("{relationship}.{property}"), !*descending, *descending),
                (source.clone(), !*descending, false),
                (target.clone(), !*descending, false),
            ];
            (crate::semantic_rows::sort(fallback, keys, Arc::clone(&context))?, false)
        }
        Some(Err(error)) => return Err(provider_error(error)),
    };
    let state = State {
        input,
        provider_format,
        schema: Arc::clone(&schema),
        context,
        source: source.clone(),
        target: target.clone(),
        relationship: relationship.clone(),
        property: property.clone(),
        descending: *descending,
        previous: None,
        value_ordinal: 0,
        pair_ordinal: 0,
    };
    let mapped = stream::try_unfold(state, |mut state| async move {
        state.context.check_query()?;
        let Some(batch) = state.input.try_next().await? else {
            return Ok(None);
        };
        let relationship_column = if state.provider_format {
            0
        } else {
            batch.schema().index_of(&state.relationship)?
        };
        let relationships = batch
            .column(relationship_column)
            .as_any()
            .downcast_ref::<StructArray>()
            .ok_or_else(|| DataFusionError::Execution("ordered provider returned non-struct relationships".into()))?;
        let index = |name: &str| {
            field_index(relationships.fields(), name)
                .ok_or_else(|| DataFusionError::Execution(format!("ordered relationship is missing {name}")))
        };
        let src_index = index("source")?;
        let dst_index = index("destination")?;
        let rid_index = index("record_id")?;
        let props_index = index("properties")?;
        let mut values = Vec::with_capacity(batch.num_rows());
        let mut value_ordinals = Vec::with_capacity(batch.num_rows());
        let mut pair_ordinals = Vec::with_capacity(batch.num_rows());
        let mut relationship_ids = Vec::with_capacity(batch.num_rows());
        for row in 0..batch.num_rows() {
            let source = array_optional_u64(relationships.column(src_index), row)?
                .ok_or_else(|| DataFusionError::Execution("ordered relationship has no source".into()))?;
            let destination = array_optional_u64(relationships.column(dst_index), row)?
                .ok_or_else(|| DataFusionError::Execution("ordered relationship has no destination".into()))?;
            let value = if state.provider_format {
                property_map_value(relationships.column(props_index), row, &state.property)?
                    .filter(|value| !matches!(value, CypherValue::Null | CypherValue::Missing))
                    .ok_or_else(|| DataFusionError::Execution("ordered relationship has no walked property".into()))?
            } else {
                let property_index = batch.schema().index_of(&format!("{}.{}", state.relationship, state.property))?;
                value_from_array(batch.column(property_index).as_ref(), row)
                    .map_err(|error| DataFusionError::Execution(error.to_string()))?
            };
            if let Some((previous_value, previous_source, previous_destination)) = &state.previous {
                let value_order = cypher_order_cmp(previous_value, &value);
                let pair_order = value_order.then_with(|| (*previous_source, *previous_destination).cmp(&(source, destination)));
                if if state.descending { pair_order.is_lt() } else { pair_order.is_gt() } {
                    return Err(DataFusionError::Execution(
                        "ordered relationship provider violated its ordering guarantee".into(),
                    ));
                }
                if !value_order.is_eq() {
                    state.value_ordinal = state
                        .value_ordinal
                        .checked_add(1)
                        .ok_or_else(|| DataFusionError::Execution("ordered value ordinal overflow".into()))?;
                }
                if !pair_order.is_eq() {
                    state.pair_ordinal = state
                        .pair_ordinal
                        .checked_add(1)
                        .ok_or_else(|| DataFusionError::Execution("ordered pair ordinal overflow".into()))?;
                }
            }
            state.previous = Some((value.clone(), source, destination));
            values.push(value);
            value_ordinals.push(state.value_ordinal);
            pair_ordinals.push(state.pair_ordinal);
            relationship_ids.push(array_optional_u64(relationships.column(rid_index), row)?.unwrap_or_default());
        }
        let properties = Arc::new(value_array(&values).map_err(|error| DataFusionError::Execution(error.to_string()))?) as ArrayRef;
        let value_ordinals = Arc::new(UInt64Array::from(value_ordinals)) as ArrayRef;
        let pair_ordinals = Arc::new(UInt64Array::from(pair_ordinals)) as ArrayRef;
        let relationship_ids = Arc::new(UInt64Array::from(relationship_ids)) as ArrayRef;
        let property_name = format!("{}.{}", state.relationship, state.property);
        let columns = state
            .schema
            .fields()
            .iter()
            .map(|field| {
                Ok(match field.name().as_str() {
                    name if name == state.source => Arc::clone(relationships.column(src_index)),
                    name if name == state.target => Arc::clone(relationships.column(dst_index)),
                    name if name == state.relationship => Arc::clone(batch.column(relationship_column)),
                    name if name == property_name => Arc::clone(&properties),
                    ORDER_VALUE => Arc::clone(&value_ordinals),
                    ORDER_PAIR => Arc::clone(&pair_ordinals),
                    ORDER_RID => Arc::clone(&relationship_ids),
                    other => {
                        return Err(DataFusionError::Plan(format!(
                            "ordered relationship output has unsupported column {other}"
                        )))
                    }
                })
            })
            .collect::<Result<Vec<_>>>()?;
        let output = RecordBatch::try_new(Arc::clone(&state.schema), columns)?;
        Ok(Some((output, state)))
    });
    Ok(Box::pin(RecordBatchStreamAdapter::new(schema, mapped)))
}

struct State {
    input: SendableRecordBatchStream,
    provider_format: bool,
    schema: SchemaRef,
    context: Arc<GraphExecutionContext>,
    source: String,
    target: String,
    relationship: String,
    property: String,
    descending: bool,
    previous: Option<(CypherValue, u64, u64)>,
    value_ordinal: u64,
    pair_ordinal: u64,
}
