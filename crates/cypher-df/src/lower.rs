use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::common::{Column, DFSchema, DFSchemaRef, ScalarValue as DfScalarValue};
use datafusion::functions::core::expr_fn::get_field;
use datafusion::logical_expr::{col, lit, BinaryExpr, Expr, ExprSchemable, LogicalPlan, LogicalPlanBuilder, Operator, SortExpr};
use hydradb_graph_datafusion::cypher_aggregate::{aggregate_expr, cypher_aggregate, CypherAggregateKind};
use hydradb_graph_datafusion::cypher_arithmetic::{cypher_arithmetic_expr, cypher_negate_expr, ArithmeticOperator};
use hydradb_graph_datafusion::logical::{
    graph_extension, graph_mutation_program, Direction as DfDirection, GraphOperator, MutationAtomicity,
    RelationshipUniqueness as DfUniqueness,
};
use hydradb_graph_datafusion::sort_key::CypherKey;
use hydradb_graph_plan::{
    BoundSymbol, Direction, EntityKind, GraphBinaryOperator, GraphExpression, GraphIr, GraphIrKind, GraphSeekPredicate, MutationPolicy,
    Projection, RelationshipUniqueness, ScalarValue, SortKey, Symbol,
};
use hydradb_graph_types::{canonical_value_data_type, value_array, CypherValue as GraphValue, CypherValueTag, DateValue};

use crate::error::{unsupported, DfError, DfResult};

/// Execution-specific inputs to graph IR lowering. It must be constructed for
/// each invocation and is never retained by [`crate::PreparedTemplate`].
pub struct LoweringState<'a> {
    pub parameters: &'a BTreeMap<String, GraphValue>,
    pub batch_size: usize,
    pub mutation_policy: MutationPolicy,
    pub id_properties: bool,
}

/// Lower a bound graph plan to DataFusion logical operators and graph
/// extension nodes. The resulting tree is per execution because parameter
/// values are materialized here; the reusable template remains parameter-free.
pub fn lower_graph_ir(ir: &GraphIr, state: &LoweringState<'_>) -> DfResult<LogicalPlan> {
    if state.batch_size == 0 {
        return Err(DfError::Invalid("graph batch size must be positive".into()));
    }
    let mut existence_hops = HashSet::new();
    find_existence_hops(ir, false, &HashSet::new(), &mut existence_hops);
    lower(ir, state, &existence_hops)
}

fn lower(ir: &GraphIr, state: &LoweringState<'_>, existence_hops: &HashSet<BoundSymbol>) -> DfResult<LogicalPlan> {
    lower_with_scan(ir, state, existence_hops, None)
}

fn lower_with_scan(
    ir: &GraphIr,
    state: &LoweringState<'_>,
    existence_hops: &HashSet<BoundSymbol>,
    ordered: Option<&OrderedInput>,
) -> DfResult<LogicalPlan> {
    match &ir.kind {
        GraphIrKind::SingleRow => Ok(LogicalPlanBuilder::empty(true).build()?),
        GraphIrKind::NodeScan {
            input: None,
            binding,
            labels,
        } => graph_extension(
            GraphOperator::GraphScan {
                binding: binding.symbol.as_str().to_owned(),
                labels: labels.iter().map(|label| label.as_str().to_owned()).collect(),
                batch_size: state.batch_size,
            },
            Vec::new(),
            Vec::new(),
            schema_for_bindings([binding])?,
        )
        .map_err(Into::into),
        GraphIrKind::NodeScan {
            input: Some(input),
            binding,
            labels,
        } => {
            let left = lower_with_scan(input, state, existence_hops, ordered)?;
            if input.scope.bindings.contains(binding) {
                let schema = Arc::clone(left.schema());
                return graph_extension(
                    GraphOperator::NodeLabelFilter {
                        binding: binding.symbol.to_string(),
                        labels: labels.iter().map(ToString::to_string).collect(),
                    },
                    vec![left],
                    Vec::new(),
                    schema,
                )
                .map_err(Into::into);
            }
            let right = graph_extension(
                GraphOperator::GraphScan {
                    binding: binding.symbol.as_str().to_owned(),
                    labels: labels.iter().map(|label| label.as_str().to_owned()).collect(),
                    batch_size: state.batch_size,
                },
                Vec::new(),
                Vec::new(),
                schema_for_bindings([binding])?,
            )?;
            Ok(LogicalPlanBuilder::from(left).cross_join(right)?.build()?)
        }
        GraphIrKind::GraphSeek { input, binding, predicate } => {
            if let (
                Some(input),
                GraphSeekPredicate::PropertyEquals {
                    label,
                    property,
                    value: value @ (GraphExpression::Binding(_) | GraphExpression::Property { .. }),
                },
            ) = (input, predicate)
            {
                let input = lower_with_scan(input, state, existence_hops, ordered)?;
                let expression = to_expr(value, input.schema(), state)?;
                let schema = schema_with_bindings(input.schema(), [binding])?;
                return graph_extension(
                    GraphOperator::GraphSeekCorrelated {
                        label: label.as_ref().map(|label| label.as_str().to_owned()),
                        property: property.as_str().to_owned(),
                        batch_size: state.batch_size,
                    },
                    vec![input],
                    vec![expression],
                    schema,
                )
                .map_err(Into::into);
            }
            let seek = lower_static_seek(binding, predicate, state)?;
            match input {
                Some(input) => Ok(LogicalPlanBuilder::from(lower_with_scan(input, state, existence_hops, ordered)?)
                    .cross_join(seek)?
                    .build()?),
                None => Ok(seek),
            }
        }
        GraphIrKind::Expand {
            input,
            from,
            relationship,
            to,
            types,
            direction,
            mode,
            uniqueness,
            excluded_relationships,
        } => {
            let relationship_types: Vec<_> = types.iter().map(|ty| ty.as_str().to_owned()).collect();
            if let Some(scan) = ordered.filter(|scan| scan.relationship == *relationship) {
                let fallback = lower_with_scan(ir, state, existence_hops, None)?;
                return ordered_relationship_plan(scan, state, fallback);
            }
            let source = lower_with_scan(input, state, existence_hops, ordered)?;
            let schema = schema_with_bindings(source.schema(), [relationship, to])?;
            let operator = match mode {
                hydradb_graph_plan::ExpansionMode::Expand => GraphOperator::Expand {
                    source: from.symbol.as_str().to_owned(),
                    target: to.symbol.as_str().to_owned(),
                    relationship: relationship.symbol.as_str().to_owned(),
                    relationship_types,
                    direction: df_direction(*direction),
                    uniqueness: df_uniqueness(*uniqueness)?,
                    excluded_relationships: excluded_relationship_names(*uniqueness, excluded_relationships),
                    existence_only: existence_hops.contains(relationship),
                    batch_size: state.batch_size,
                },
                hydradb_graph_plan::ExpansionMode::Into => GraphOperator::ExpandInto {
                    source: from.symbol.as_str().to_owned(),
                    target: to.symbol.as_str().to_owned(),
                    relationship: relationship.symbol.as_str().to_owned(),
                    relationship_types,
                    direction: df_direction(*direction),
                    uniqueness: df_uniqueness(*uniqueness)?,
                    excluded_relationships: excluded_relationship_names(*uniqueness, excluded_relationships),
                    batch_size: state.batch_size,
                },
            };
            graph_extension(operator, vec![source], Vec::new(), schema).map_err(Into::into)
        }
        GraphIrKind::VariableExpand {
            input,
            from,
            relationship,
            to,
            path: _,
            types,
            direction,
            bounds,
            uniqueness,
            excluded_relationships,
        } => {
            let relationship_type = exactly_one_type(types)?;
            let max_hops = bounds
                .maximum_hops
                .ok_or_else(|| DfError::Unsupported("unbounded variable-length expansion is not implemented".into()))?;
            let relationship = relationship
                .as_ref()
                .ok_or_else(|| DfError::Invalid("variable expansion has no relationship binding".into()))?;
            let source = lower_with_scan(input, state, existence_hops, ordered)?;
            let schema = schema_with_bindings(source.schema(), [relationship, to])?;
            graph_extension(
                GraphOperator::VariableExpand {
                    source: from.symbol.as_str().to_owned(),
                    target: to.symbol.as_str().to_owned(),
                    relationship: relationship.symbol.as_str().to_owned(),
                    relationship_type,
                    direction: df_direction(*direction),
                    min_hops: bounds.minimum_hops,
                    max_hops,
                    uniqueness: df_uniqueness(*uniqueness)?,
                    excluded_relationships: excluded_relationship_names(*uniqueness, excluded_relationships),
                    batch_size: state.batch_size,
                },
                vec![source],
                Vec::new(),
                schema,
            )
            .map_err(Into::into)
        }
        GraphIrKind::GraphHydrate { input, entity, properties } => {
            let input = lower_with_scan(input, state, existence_hops, ordered)?;
            let mut fields: Vec<Field> = input.schema().fields().iter().map(|field| field.as_ref().clone()).collect();
            for property in properties {
                let name = property_column(entity, property);
                if fields.iter().all(|field| field.name() != &name) {
                    fields.push(Field::new(name, canonical_value_data_type(), true));
                }
            }
            let schema = df_schema(fields)?;
            graph_extension(
                GraphOperator::GraphHydrate {
                    binding: entity.symbol.as_str().to_owned(),
                    properties: properties.iter().map(|property| property.as_str().to_owned()).collect(),
                    batch_size: state.batch_size,
                },
                vec![input],
                Vec::new(),
                schema,
            )
            .map_err(Into::into)
        }
        GraphIrKind::Filter { input, predicate } => {
            let input = lower_with_scan(input, state, existence_hops, ordered)?;
            let predicate = to_expr(predicate, input.schema(), state)?;
            Ok(LogicalPlanBuilder::from(input).filter(predicate)?.build()?)
        }
        GraphIrKind::Project { input, items } => {
            let input = lower_with_scan(input, state, existence_hops, ordered)?;
            let expressions = projections(items, input.schema(), state)?;
            Ok(LogicalPlanBuilder::from(input).project(expressions)?.build()?)
        }
        GraphIrKind::MutationProgram { input, program } => {
            hydradb_graph_datafusion::mutation_runtime::validate_mutation_program_with_id_properties(program, state.id_properties)?;
            if program.policy != state.mutation_policy {
                return Err(DfError::Invalid(
                    "execution mutation policy differs from the prepared template".into(),
                ));
            }
            let input = lower_with_scan(input, state, existence_hops, ordered)?;
            let schema = schema_for_projections(&program.returning, state)?;
            graph_mutation_program(
                input,
                program.clone(),
                match state.mutation_policy {
                    MutationPolicy::Statement => MutationAtomicity::Statement,
                    MutationPolicy::LegacyChunked => MutationAtomicity::LegacyChunked,
                },
                Vec::new(),
                schema,
            )
            .map_err(Into::into)
        }
        GraphIrKind::RelationshipScan {
            input: None,
            binding,
            types,
            include_properties,
        } => graph_extension(
            GraphOperator::GraphRelationshipScan {
                binding: binding.symbol.as_str().to_owned(),
                types: types.iter().map(|ty| ty.as_str().to_owned()).collect(),
                include_properties: *include_properties,
            },
            Vec::new(),
            Vec::new(),
            schema_for_bindings([binding])?,
        )
        .map_err(Into::into),
        GraphIrKind::RelationshipScan { input: Some(_), .. } => unsupported("correlated relationship scans are not implemented"),
        GraphIrKind::Exists { .. } => unsupported("EXISTS subquery lowering is not implemented"),
        GraphIrKind::OptionalApply { .. } => unsupported("optional apply lowering is not implemented"),
        GraphIrKind::CorrelatedApply { .. } => unsupported("correlated apply lowering is not implemented"),
        GraphIrKind::Unwind {
            input,
            expression,
            binding,
        } => {
            let input = lower_with_scan(input, state, existence_hops, ordered)?;
            let schema = schema_with_bindings(input.schema(), [binding])?;
            let (parameter, expressions) = match expression {
                GraphExpression::Parameter(name) => (Some(name.as_str().to_owned()), Vec::new()),
                expression => (None, vec![to_expr(expression, input.schema(), state)?]),
            };
            graph_extension(
                GraphOperator::Unwind {
                    parameter,
                    batch_size: state.batch_size,
                },
                vec![input],
                expressions,
                schema,
            )
            .map_err(Into::into)
        }
        GraphIrKind::Union { .. } => unsupported("UNION lowering is not implemented"),
        GraphIrKind::Aggregation {
            input,
            group_by,
            aggregates,
        } => {
            let source = input;
            let input = lower_with_scan(source, state, existence_hops, ordered)?;
            let schema = Arc::clone(input.schema());
            let mut groups = Vec::with_capacity(group_by.len());
            let mut outputs = Vec::with_capacity(group_by.len() + aggregates.len());
            for group in group_by {
                let name = group
                    .alias
                    .as_ref()
                    .ok_or_else(|| DfError::Invalid("a grouping key has no output name".into()))?
                    .symbol
                    .as_str();
                let expression = to_expr(&group.expression, &schema, state)?;
                if has_native_cypher_order(&expression.get_type(schema.as_ref())?) {
                    groups.push(expression.alias(name));
                } else {
                    // Carry a representative value beside the binary grouping key.
                    groups.push(
                        grouping_key(&group.expression, source)
                            .expression(expression.clone())
                            .alias(format!("{name}.key")),
                    );
                    let representative = if matches!(&group.expression, GraphExpression::Binding(binding) if binding.kind == EntityKind::Relationship)
                    {
                        datafusion::functions_aggregate::expr_fn::first_value(expression, Vec::new())
                    } else {
                        cypher_aggregate(CypherAggregateKind::First, false, expression)
                    };
                    outputs.push(representative.alias(name));
                }
            }
            for call in aggregates {
                let kind = CypherAggregateKind::for_call(call.function, call.argument.is_some());
                let argument = match &call.argument {
                    Some(argument) => to_expr(argument, &schema, state)?,
                    None if kind == CypherAggregateKind::CountRows => lit(true),
                    None => return Err(DfError::Invalid("only count(*) takes no argument".into())),
                };
                let distinct = call
                    .argument
                    .as_ref()
                    .filter(|_| call.distinct)
                    .map(|expr| grouping_key(expr, source));
                outputs.push(aggregate_expr(kind, distinct, argument).alias(call.output.symbol.as_str()));
            }
            Ok(LogicalPlanBuilder::from(input).aggregate(groups, outputs)?.build()?)
        }
        GraphIrKind::Sort { input, keys } => {
            if let Some(scan) = ordered_input(input, keys, state) {
                return lower_ordered_sort(input, &scan, None, state, existence_hops);
            }
            let tie = relationship_tie(input, keys);
            let input = lower(input, state, existence_hops)?;
            let mut keys = keys
                .iter()
                .map(|key| sort_expression(key, input.schema(), state))
                .collect::<DfResult<Vec<_>>>()?;
            if let Some((relationship, ascending)) = tie {
                keys.extend(
                    ["source", "destination", "record_id"]
                        .map(|field| get_field(Expr::Column(Column::new_unqualified(relationship)), field).sort(ascending, !ascending)),
                );
            }
            Ok(LogicalPlanBuilder::from(input).sort(keys)?.build()?)
        }
        GraphIrKind::Window { .. } => unsupported("window lowering is not implemented"),
        GraphIrKind::ResultWindow { input, skip, limit } => {
            let skip = skip.as_ref().map(|skip| page_count(skip, "SKIP", state)).transpose()?.unwrap_or(0);
            let fetch = limit.as_ref().map(|limit| page_count(limit, "LIMIT", state)).transpose()?;
            let bounded = fetch.and_then(|fetch| ordered_projection(input, state).map(|plan| (fetch, plan)));
            let input = match bounded {
                Some((fetch, (sort_input, items, scan))) => {
                    let sorted = lower_ordered_sort(sort_input, &scan, Some(skip.saturating_add(fetch)), state, existence_hops)?;
                    let expressions = projections(items, sorted.schema(), state)?;
                    LogicalPlanBuilder::from(sorted).project(expressions)?.build()?
                }
                None => lower_with_scan(input, state, existence_hops, ordered)?,
            };
            Ok(LogicalPlanBuilder::from(input).limit(skip, fetch)?.build()?)
        }
        GraphIrKind::GraphProcedure { .. } => unsupported("procedure execution is not implemented"),
    }
}

fn ordered_projection<'a>(ir: &'a GraphIr, state: &LoweringState<'_>) -> Option<(&'a GraphIr, &'a [Projection], OrderedInput)> {
    let GraphIrKind::Project { input, items } = &ir.kind else {
        return None;
    };
    let GraphIrKind::Sort { input, keys } = &input.kind else {
        return None;
    };
    ordered_input(input, keys, state).map(|scan| (input.as_ref(), items.as_slice(), scan))
}

fn lower_ordered_sort(
    input: &GraphIr,
    scan: &OrderedInput,
    fetch: Option<usize>,
    state: &LoweringState<'_>,
    existence_hops: &HashSet<BoundSymbol>,
) -> DfResult<LogicalPlan> {
    use hydradb_graph_datafusion::runtime::ordered::{ORDER_PAIR, ORDER_RID};
    let input = lower_with_scan(input, state, existence_hops, Some(scan))?;
    // The public projection can drop the private ordering columns. Put the
    // fetch on the sort so it can stop at the pair containing the last row.
    Ok(LogicalPlanBuilder::from(input)
        .sort_with_limit(
            vec![col(ORDER_PAIR).sort(true, false), col(ORDER_RID).sort(!scan.descending, false)],
            fetch,
        )?
        .build()?)
}

// A literal or parameter is constant for the statement. An independent second
// MATCH can therefore probe its own index before joining the bound endpoints.
fn lower_static_seek(binding: &BoundSymbol, predicate: &GraphSeekPredicate, state: &LoweringState<'_>) -> DfResult<LogicalPlan> {
    let internal_id = matches!(predicate, GraphSeekPredicate::Id(_));
    let (label, property, value) = match predicate {
        GraphSeekPredicate::Id(value) => (None, "id", value),
        GraphSeekPredicate::PropertyEquals { label, property, value } => (label.as_ref().map(Symbol::as_str), property.as_str(), value),
        GraphSeekPredicate::PropertyIn { .. } => return unsupported("IN index seeks are not implemented"),
        GraphSeekPredicate::Composite(_) => return unsupported("composite index seeks are not implemented"),
    };
    if !internal_id && expression_resolves_to_unindexed_property(value, state)? {
        let scan = graph_extension(
            GraphOperator::GraphScan {
                binding: binding.symbol.as_str().to_owned(),
                labels: label.into_iter().map(str::to_owned).collect(),
                batch_size: state.batch_size,
            },
            Vec::new(),
            Vec::new(),
            schema_for_bindings([binding])?,
        )?;
        let property_name = property_column(binding, &hydradb_graph_plan::Symbol::from(property));
        let mut fields: Vec<Field> = scan.schema().fields().iter().map(|field| field.as_ref().clone()).collect();
        fields.push(Field::new(property_name.clone(), canonical_value_data_type(), true));
        let hydrated = graph_extension(
            GraphOperator::GraphHydrate {
                binding: binding.symbol.as_str().to_owned(),
                properties: vec![property.to_owned()],
                batch_size: state.batch_size,
            },
            vec![scan],
            Vec::new(),
            df_schema(fields)?,
        )?;
        let predicate = hydradb_graph_datafusion::semantic_comparison::semantic_comparison(
            GraphBinaryOperator::Equal,
            Expr::Column(Column::new_unqualified(property_name)),
            to_expr(value, &DFSchema::empty(), state)?,
        )
        .ok_or_else(|| DfError::Invalid("property equality must support semantic comparison".into()))?;
        return Ok(LogicalPlanBuilder::from(hydrated).filter(predicate)?.build()?);
    }
    let value_index = 0_u32;
    let expression = to_expr(value, &DFSchema::empty(), state)?;
    graph_extension(
        GraphOperator::GraphSeek {
            binding: binding.symbol.as_str().to_owned(),
            label: label.map(str::to_owned),
            property: property.to_owned(),
            internal_id,
            value_expression: value_index,
            batch_size: state.batch_size,
        },
        Vec::new(),
        vec![expression],
        schema_for_bindings([binding])?,
    )
    .map_err(Into::into)
}

/// A scalar parameter projected under an alias still denotes one shared value.
fn grouping_key(expr: &GraphExpression, input: &GraphIr) -> CypherKey {
    use std::ops::ControlFlow;
    match expr {
        GraphExpression::List(items) => {
            let keys = items.iter().map(|item| grouping_key(item, input)).collect::<Vec<_>>();
            return if keys.iter().all(|key| *key == CypherKey::Order) {
                CypherKey::Order
            } else {
                CypherKey::List(keys)
            };
        }
        GraphExpression::Binding(binding) => return binding_grouping_key(binding, input),
        _ => {}
    }
    let variable = expr.visit(&mut |part| match part {
        GraphExpression::Property { .. } => ControlFlow::Break(()),
        GraphExpression::Binding(binding) if binding_grouping_key(binding, input) != CypherKey::Order => ControlFlow::Break(()),
        _ => ControlFlow::Continue(()),
    });
    if variable.is_break() {
        CypherKey::RowGroup
    } else {
        CypherKey::Order
    }
}

fn binding_grouping_key(binding: &BoundSymbol, mut ir: &GraphIr) -> CypherKey {
    loop {
        match &ir.kind {
            GraphIrKind::Project { input, items }
            | GraphIrKind::Aggregation {
                input, group_by: items, ..
            } => {
                return items
                    .iter()
                    .find(|item| item.alias.as_ref() == Some(binding))
                    .map_or(CypherKey::RowGroup, |item| grouping_key(&item.expression, input));
            }
            GraphIrKind::Filter { input, .. }
            | GraphIrKind::Sort { input, .. }
            | GraphIrKind::ResultWindow { input, .. }
            | GraphIrKind::GraphHydrate { input, .. }
            | GraphIrKind::Expand { input, .. }
            | GraphIrKind::VariableExpand { input, .. }
            | GraphIrKind::Unwind { input, .. }
            | GraphIrKind::NodeScan { input: Some(input), .. }
            | GraphIrKind::GraphSeek { input: Some(input), .. } => ir = input,
            _ => return CypherKey::RowGroup,
        }
    }
}

/// One ORDER BY key as a DataFusion sort expression.
///
/// A column of a single native type whose Arrow order is already Cypher's
/// sorts directly, which keeps DataFusion's typed comparators and TopK. Null
/// placement then comes from `nulls_first`: Cypher null is the greatest
/// value. Every other column sorts by `cypher_sort_key`, whose binary order
/// is Cypher orderability across types and whose null key is already last.
/// Float64 is not native here: Arrow's total order puts negative NaN first
/// and -0.0 before 0.0, where Cypher has every NaN last and the zeros equal.
fn sort_expression(key: &SortKey, input: &DFSchemaRef, state: &LoweringState<'_>) -> DfResult<SortExpr> {
    let expression = to_expr(&key.expression, input, state)?;
    let expression = if has_native_cypher_order(&expression.get_type(input.as_ref())?) {
        expression
    } else {
        hydradb_graph_datafusion::sort_key::cypher_sort_key(expression)
    };
    Ok(expression.sort(key.ascending, key.nulls_first.unwrap_or(!key.ascending)))
}

/// Arrow types whose own order and equality are Cypher's for a column of
/// that one type: node ids, strings, booleans and integers. Sorting and
/// grouping use them directly; every other type goes through the order key.
fn has_native_cypher_order(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::UInt64 | DataType::Utf8 | DataType::Boolean | DataType::Decimal128(_, 0)
    )
}

fn page_count(expression: &GraphExpression, clause: &str, state: &LoweringState<'_>) -> DfResult<usize> {
    match static_expression_value(expression, state)? {
        GraphValue::Integer(value) if value >= 0 => i64::try_from(value)
            .ok()
            .and_then(|value| usize::try_from(value).ok())
            .ok_or_else(|| DfError::Invalid(format!("{clause} value {value} is out of range"))),
        GraphValue::Integer(value) => Err(DfError::Invalid(format!("{clause} requires a non-negative integer, found {value}"))),
        _ => Err(DfError::Invalid(format!("{clause} requires a non-negative integer"))),
    }
}

fn float_numeric_operand(expression: &GraphExpression, schema: &DFSchema, state: &LoweringState<'_>) -> DfResult<Expr> {
    if matches!(expression, GraphExpression::Binding(binding) if matches!(binding.kind, EntityKind::Node | EntityKind::Relationship | EntityKind::Path))
    {
        return Err(DfError::Invalid("expected a numeric value".into()));
    }
    let value = to_expr(expression, schema, state)?;
    let data_type = value.get_type(schema)?;
    if data_type == DataType::Float64 {
        Ok(value)
    } else if data_type == canonical_value_data_type() {
        Ok(hydradb_graph_datafusion::numeric_value::numeric_value(value))
    } else if data_type.is_numeric() || data_type == DataType::Null {
        Ok(datafusion::logical_expr::cast(value, DataType::Float64))
    } else {
        Err(DfError::Invalid("expected a numeric value".into()))
    }
}

fn expression_resolves_to_unindexed_property(expression: &GraphExpression, state: &LoweringState<'_>) -> DfResult<bool> {
    Ok(matches!(
        static_expression_value(expression, state)?,
        GraphValue::Date(_) | GraphValue::List(_)
    ))
}

fn projections(items: &[Projection], schema: &DFSchema, state: &LoweringState<'_>) -> DfResult<Vec<Expr>> {
    items
        .iter()
        .enumerate()
        .map(|(index, projection)| {
            let expression = to_expr(&projection.expression, schema, state)?;
            Ok(match &projection.alias {
                Some(alias) => expression.alias(alias.symbol.as_str()),
                None if matches!(projection.expression, GraphExpression::Binding(_)) => expression,
                None => expression.alias(format!("__cypher_df_return_{index}")),
            })
        })
        .collect()
}

fn to_expr(expression: &GraphExpression, schema: &DFSchema, state: &LoweringState<'_>) -> DfResult<Expr> {
    Ok(match expression {
        GraphExpression::Binding(binding) => col(binding.symbol.as_str()),
        GraphExpression::Property { entity, property } if matches!(entity.kind, EntityKind::Node | EntityKind::Relationship) => {
            Expr::Column(Column::new_unqualified(property_column(entity, property)))
        }
        GraphExpression::Property { entity, property } => {
            hydradb_graph_datafusion::value_construction::map_field_value(col(entity.symbol.as_str()), property.as_str())
        }
        GraphExpression::Parameter(name) => {
            let value = state
                .parameters
                .get(name.as_str())
                .ok_or_else(|| DfError::MissingParameter(name.as_str().to_owned()))?;
            lit(value_to_df_scalar(value)?)
        }
        GraphExpression::Literal(value) => lit(scalar_to_df(value)?),
        GraphExpression::Binary { left, operator, right } => {
            let left = Box::new(to_expr(left, schema, state)?);
            let right = Box::new(to_expr(right, schema, state)?);
            if let Some(arithmetic) = ArithmeticOperator::from_binary(*operator) {
                // Only the native floating-point operators follow Cypher's IEEE rules.
                // Native decimals would skip Cypher's checked 64-bit integer arithmetic.
                if matches!(arithmetic, ArithmeticOperator::Modulo | ArithmeticOperator::Power)
                    || left.get_type(schema)? != DataType::Float64
                    || right.get_type(schema)? != DataType::Float64
                {
                    return Ok(cypher_arithmetic_expr(arithmetic, *left, *right));
                }
            }
            let compare_canonical_values = hydradb_graph_datafusion::semantic_comparison::is_semantic_comparison_operator(*operator)
                && (left.get_type(schema)? == canonical_value_data_type() || right.get_type(schema)? == canonical_value_data_type());
            match operator {
                GraphBinaryOperator::In => hydradb_graph_datafusion::semantic_comparison::semantic_membership(*left, *right),
                GraphBinaryOperator::StartsWith => return unsupported("STARTS WITH expression lowering is not implemented"),
                GraphBinaryOperator::EndsWith => return unsupported("ENDS WITH expression lowering is not implemented"),
                GraphBinaryOperator::Contains => return unsupported("CONTAINS expression lowering is not implemented"),
                _ if compare_canonical_values => {
                    match hydradb_graph_datafusion::semantic_comparison::semantic_comparison(*operator, *left, *right) {
                        Some(expression) => expression,
                        None => return unsupported("unsupported canonical graph comparison operator"),
                    }
                }
                _ => Expr::BinaryExpr(BinaryExpr::new(left, df_operator(*operator)?, right)),
            }
        }
        GraphExpression::Unary { operator, expression } => {
            use hydradb_graph_plan::UnaryOperator;

            let expression = Box::new(to_expr(expression, schema, state)?);
            match operator {
                UnaryOperator::Not => Expr::Not(expression),
                UnaryOperator::Negate if expression.get_type(schema)? == DataType::Float64 => Expr::Negative(expression),
                UnaryOperator::Negate => cypher_negate_expr(*expression),
                UnaryOperator::IsNull | UnaryOperator::IsNotNull if expression.get_type(schema)? == canonical_value_data_type() => {
                    // Null and Missing are valid canonical rows with their own tags.
                    let tag = get_field((*expression).clone(), "tag");
                    let is_null = tag
                        .clone()
                        .eq(lit(CypherValueTag::Null as u8))
                        .or(tag.eq(lit(CypherValueTag::Missing as u8)))
                        .or(expression.is_null());
                    if *operator == UnaryOperator::IsNull {
                        is_null
                    } else {
                        Expr::Not(Box::new(is_null))
                    }
                }
                UnaryOperator::IsNull => Expr::IsNull(expression),
                UnaryOperator::IsNotNull => Expr::IsNotNull(expression),
            }
        }
        GraphExpression::Function { name, arguments, distinct } => {
            if *distinct {
                return unsupported("DISTINCT scalar functions are not implemented");
            }
            match name.as_str().to_ascii_lowercase().as_str() {
                "type" => {
                    let [GraphExpression::Binding(binding)] = arguments.as_slice() else {
                        return Err(DfError::Invalid("type expects a relationship".into()));
                    };
                    if binding.kind != EntityKind::Relationship {
                        return Err(DfError::Invalid("type expects a relationship".into()));
                    }
                    get_field(col(binding.symbol.as_str()), "relationship_type")
                }
                "round" => {
                    let [argument] = arguments.as_slice() else {
                        return Err(DfError::Invalid("round expects one argument".into()));
                    };
                    datafusion::functions::math::expr_fn::round(vec![float_numeric_operand(argument, schema, state)?])
                }
                "date" => {
                    let [argument] = arguments.as_slice() else {
                        return Err(DfError::Invalid("date requires one argument".into()));
                    };
                    hydradb_graph_datafusion::value_construction::date_value(to_expr(argument, schema, state)?)
                }
                hydradb_graph_datafusion::value_construction::LIST_ELEMENT_FUNCTION => {
                    let [list, index] = arguments.as_slice() else {
                        return Err(DfError::Invalid("list element access takes a list and an index".into()));
                    };
                    hydradb_graph_datafusion::value_construction::list_element_value(
                        to_expr(list, schema, state)?,
                        to_expr(index, schema, state)?,
                    )
                }
                "tointeger" | "toint" => {
                    let [argument] = arguments.as_slice() else {
                        return unsupported("toInteger expects one argument");
                    };
                    hydradb_graph_datafusion::to_integer::to_integer(to_expr(argument, schema, state)?)
                }
                _ => return unsupported("function lowering is not implemented"),
            }
        }
        GraphExpression::List(values) if values.is_empty() => lit(graph_value_to_df_scalar(&GraphValue::List(Vec::new()))?),
        GraphExpression::List(values) => hydradb_graph_datafusion::value_construction::list_value(
            values
                .iter()
                .map(|value| {
                    if supports_static_value(value) {
                        Ok(lit(graph_value_to_df_scalar(&static_expression_value(value, state)?)?))
                    } else {
                        to_expr(value, schema, state)
                    }
                })
                .collect::<DfResult<Vec<_>>>()?,
        ),
        GraphExpression::Map(_) if supports_static_value(expression) => {
            lit(graph_value_to_df_scalar(&static_expression_value(expression, state)?)?)
        }
        GraphExpression::Map(_) => return unsupported("dynamic map expression lowering is not implemented"),
        GraphExpression::Case { .. } => return unsupported("CASE expression lowering is not implemented"),
    })
}

fn value_to_df_scalar(value: &GraphValue) -> DfResult<DfScalarValue> {
    Ok(match value {
        GraphValue::Null => DfScalarValue::Null,
        GraphValue::Boolean(value) => DfScalarValue::Boolean(Some(*value)),
        GraphValue::Integer(value) => DfScalarValue::Decimal128(Some(*value), 38, 0),
        GraphValue::Float(value) => DfScalarValue::Float64(Some(*value)),
        GraphValue::String(value) => DfScalarValue::Utf8(Some(value.clone())),
        GraphValue::Missing => return unsupported("MISSING is not a scalar query parameter"),
        _ => graph_value_to_df_scalar(value)?,
    })
}

fn scalar_to_df(value: &ScalarValue) -> DfResult<DfScalarValue> {
    Ok(match value {
        ScalarValue::Null => DfScalarValue::Null,
        ScalarValue::Boolean(value) => DfScalarValue::Boolean(Some(*value)),
        ScalarValue::Integer(value) => DfScalarValue::Decimal128(Some(*value), 38, 0),
        ScalarValue::Float(value) => DfScalarValue::Float64(Some(
            value
                .parse()
                .map_err(|_| DfError::Invalid(format!("invalid floating-point literal `{value}`")))?,
        )),
        ScalarValue::String(value) => DfScalarValue::Utf8(Some(value.to_string())),
    })
}

fn df_operator(operator: GraphBinaryOperator) -> DfResult<Operator> {
    Ok(match operator {
        GraphBinaryOperator::Equal => Operator::Eq,
        GraphBinaryOperator::NotEqual => Operator::NotEq,
        GraphBinaryOperator::LessThan => Operator::Lt,
        GraphBinaryOperator::LessThanOrEqual => Operator::LtEq,
        GraphBinaryOperator::GreaterThan => Operator::Gt,
        GraphBinaryOperator::GreaterThanOrEqual => Operator::GtEq,
        GraphBinaryOperator::And => Operator::And,
        GraphBinaryOperator::Or => Operator::Or,
        GraphBinaryOperator::Add => Operator::Plus,
        GraphBinaryOperator::Subtract => Operator::Minus,
        GraphBinaryOperator::Multiply => Operator::Multiply,
        GraphBinaryOperator::Divide => Operator::Divide,
        GraphBinaryOperator::Modulo | GraphBinaryOperator::Power => return unsupported("`%` and `^` lower through Cypher arithmetic"),
        GraphBinaryOperator::In => return unsupported("IN expressions require list-specific lowering"),
        GraphBinaryOperator::StartsWith | GraphBinaryOperator::EndsWith | GraphBinaryOperator::Contains => {
            return unsupported("string predicate lowering is not implemented")
        }
    })
}

fn schema_for_bindings<'a>(bindings: impl IntoIterator<Item = &'a BoundSymbol>) -> DfResult<DFSchemaRef> {
    let fields = bindings
        .into_iter()
        .map(|binding| Field::new(binding.symbol.as_str(), binding_type(binding.kind), binding.nullable))
        .collect();
    df_schema(fields)
}

fn schema_with_bindings<'a>(schema: &DFSchemaRef, bindings: impl IntoIterator<Item = &'a BoundSymbol>) -> DfResult<DFSchemaRef> {
    let mut fields: Vec<_> = schema.fields().iter().map(|field| field.as_ref().clone()).collect();
    for binding in bindings {
        if fields.iter().all(|field| field.name() != binding.symbol.as_str()) {
            fields.push(Field::new(binding.symbol.as_str(), binding_type(binding.kind), binding.nullable));
        }
    }
    df_schema(fields)
}

fn schema_for_projections(projections: &[Projection], state: &LoweringState<'_>) -> DfResult<DFSchemaRef> {
    let fields = projections
        .iter()
        .enumerate()
        .map(|(index, projection)| {
            let name = projection
                .alias
                .as_ref()
                .map_or_else(|| format!("__cypher_df_return_{index}"), |alias| alias.symbol.as_str().to_owned());
            Ok(Field::new(name, expression_type(&projection.expression, state)?, true))
        })
        .collect::<DfResult<Vec<_>>>()?;
    df_schema(fields)
}

fn expression_type(expression: &GraphExpression, state: &LoweringState<'_>) -> DfResult<DataType> {
    Ok(match expression {
        GraphExpression::Binding(binding) => binding_type(binding.kind),
        GraphExpression::Property { .. } => canonical_value_data_type(),
        GraphExpression::Parameter(name) => {
            let value = state
                .parameters
                .get(name.as_str())
                .ok_or_else(|| DfError::MissingParameter(name.as_str().to_owned()))?;
            value_to_df_scalar(value)?.data_type()
        }
        GraphExpression::Literal(value) => scalar_to_df(value)?.data_type(),
        GraphExpression::Binary { left, operator, right } => match operator {
            GraphBinaryOperator::Add | GraphBinaryOperator::Subtract | GraphBinaryOperator::Multiply | GraphBinaryOperator::Divide => {
                match (expression_type(left, state)?, expression_type(right, state)?) {
                    (DataType::Decimal128(_, 0), DataType::Decimal128(_, 0)) => DataType::Decimal128(38, 0),
                    (DataType::Float64, DataType::Float64 | DataType::Decimal128(_, 0))
                    | (DataType::Decimal128(_, 0), DataType::Float64) => DataType::Float64,
                    _ => canonical_value_data_type(),
                }
            }
            GraphBinaryOperator::Modulo | GraphBinaryOperator::Power => canonical_value_data_type(),
            GraphBinaryOperator::And
            | GraphBinaryOperator::Or
            | GraphBinaryOperator::Equal
            | GraphBinaryOperator::NotEqual
            | GraphBinaryOperator::LessThan
            | GraphBinaryOperator::LessThanOrEqual
            | GraphBinaryOperator::GreaterThan
            | GraphBinaryOperator::GreaterThanOrEqual
            | GraphBinaryOperator::In
            | GraphBinaryOperator::StartsWith
            | GraphBinaryOperator::EndsWith
            | GraphBinaryOperator::Contains => DataType::Boolean,
        },
        GraphExpression::Unary { operator, expression } => match operator {
            hydradb_graph_plan::UnaryOperator::Not
            | hydradb_graph_plan::UnaryOperator::IsNull
            | hydradb_graph_plan::UnaryOperator::IsNotNull => DataType::Boolean,
            hydradb_graph_plan::UnaryOperator::Negate => match expression_type(expression, state)? {
                DataType::Float64 => DataType::Float64,
                _ => canonical_value_data_type(),
            },
        },
        GraphExpression::Function { name, distinct, .. } => {
            if *distinct {
                return unsupported("DISTINCT scalar functions are not implemented");
            }
            match name.as_str().to_ascii_lowercase().as_str() {
                "count" | "coalesce" | "date" | hydradb_graph_datafusion::value_construction::LIST_ELEMENT_FUNCTION => {
                    canonical_value_data_type()
                }
                "tointeger" | "toint" => DataType::Decimal128(38, 0),
                "type" => DataType::Utf8,
                "round" => DataType::Float64,
                _ => return unsupported("result type inference is not implemented for this function"),
            }
        }
        GraphExpression::List(_) => canonical_value_data_type(),
        GraphExpression::Map(_) => canonical_value_data_type(),
        GraphExpression::Case { .. } => return unsupported("result type inference is not implemented for this expression"),
    })
}

fn graph_value_to_df_scalar(value: &GraphValue) -> DfResult<DfScalarValue> {
    let array = value_array(std::slice::from_ref(value)).map_err(|error| DfError::Invalid(error.to_string()))?;
    Ok(DfScalarValue::try_from_array(&array, 0)?)
}

fn static_expression_value(expression: &GraphExpression, state: &LoweringState<'_>) -> DfResult<GraphValue> {
    match expression {
        GraphExpression::Parameter(name) => state
            .parameters
            .get(name.as_str())
            .cloned()
            .ok_or_else(|| DfError::MissingParameter(name.as_str().to_owned())),
        GraphExpression::Literal(value) => Ok(match value {
            ScalarValue::Null => GraphValue::Null,
            ScalarValue::Boolean(value) => GraphValue::Boolean(*value),
            ScalarValue::Integer(value) => GraphValue::Integer(*value),
            ScalarValue::Float(value) => GraphValue::Float(
                value
                    .parse()
                    .map_err(|_| DfError::Invalid(format!("invalid floating-point literal `{value}`")))?,
            ),
            ScalarValue::String(value) => GraphValue::String(value.to_string()),
        }),
        GraphExpression::Unary {
            operator: hydradb_graph_plan::UnaryOperator::Negate,
            expression,
        } => hydradb_graph_datafusion::cypher_arithmetic::cypher_negate(static_expression_value(expression, state)?).map_err(Into::into),
        GraphExpression::List(values) => values
            .iter()
            .map(|value| static_expression_value(value, state))
            .collect::<DfResult<Vec<_>>>()
            .map(GraphValue::List),
        GraphExpression::Map(entries) => entries
            .iter()
            .map(|(key, value)| Ok((key.as_str().to_owned(), static_expression_value(value, state)?)))
            .collect::<DfResult<BTreeMap<_, _>>>()
            .map(GraphValue::Map),
        GraphExpression::Function {
            name,
            arguments,
            distinct: false,
        } if name.as_str().eq_ignore_ascii_case("date") => match arguments.as_slice() {
            [argument] => match static_expression_value(argument, state)? {
                GraphValue::String(value) => DateValue::parse_iso(&value)
                    .map(GraphValue::Date)
                    .ok_or_else(|| DfError::Invalid(format!("invalid date `{value}`; expected an ISO 8601 date such as YYYY-MM-DD"))),
                GraphValue::Date(value) => Ok(GraphValue::Date(value)),
                GraphValue::Null | GraphValue::Missing => Ok(GraphValue::Null),
                _ => Err(DfError::Invalid("date requires one string or date argument".into())),
            },
            _ => Err(DfError::Invalid("date requires one argument".into())),
        },
        _ => unsupported("expression must be static for DataFusion literal lowering"),
    }
}

fn supports_static_value(expression: &GraphExpression) -> bool {
    match expression {
        GraphExpression::Parameter(_) | GraphExpression::Literal(_) => true,
        GraphExpression::Unary {
            operator: hydradb_graph_plan::UnaryOperator::Negate,
            expression,
        } => supports_static_value(expression),
        GraphExpression::List(values) => values.iter().all(supports_static_value),
        GraphExpression::Map(entries) => entries.iter().all(|(_, value)| supports_static_value(value)),
        GraphExpression::Function {
            name,
            arguments,
            distinct: false,
        } if name.as_str().eq_ignore_ascii_case("date") => {
            matches!(arguments.as_slice(), [argument] if supports_static_value(argument))
        }
        _ => false,
    }
}

fn binding_type(kind: EntityKind) -> DataType {
    match kind {
        EntityKind::Node => DataType::UInt64,
        EntityKind::Relationship => hydradb_graph_types::canonical_relationship_binding_schema()
            .field(0)
            .data_type()
            .clone(),
        EntityKind::Path => hydradb_graph_types::canonical_path_field("path", true).data_type().clone(),
        EntityKind::Scalar | EntityKind::Map | EntityKind::Any => canonical_value_data_type(),
        EntityKind::List => DataType::List(Arc::new(Field::new("item", canonical_value_data_type(), true))),
    }
}

fn property_column(entity: &BoundSymbol, property: &Symbol) -> String {
    format!("{}.{}", entity.symbol.as_str(), property.as_str())
}

fn exactly_one_type(types: &[Symbol]) -> DfResult<String> {
    match types {
        [ty] => Ok(ty.as_str().to_owned()),
        [] => unsupported("untyped relationship expansion is not implemented"),
        _ => unsupported("multi-type relationship expansion is not implemented"),
    }
}

fn df_uniqueness(uniqueness: RelationshipUniqueness) -> DfResult<DfUniqueness> {
    match uniqueness {
        RelationshipUniqueness::RelationshipPerPath => Ok(DfUniqueness::Path),
        RelationshipUniqueness::None => Ok(DfUniqueness::None),
        RelationshipUniqueness::RelationshipPerBranch => unsupported("relationship-per-branch uniqueness is not implemented"),
    }
}

fn excluded_relationship_names(uniqueness: RelationshipUniqueness, excluded: &[BoundSymbol]) -> Vec<String> {
    match uniqueness {
        RelationshipUniqueness::RelationshipPerPath => excluded.iter().map(|binding| binding.symbol.as_str().to_owned()).collect(),
        RelationshipUniqueness::None | RelationshipUniqueness::RelationshipPerBranch => Vec::new(),
    }
}

fn df_direction(direction: Direction) -> DfDirection {
    match direction {
        Direction::Outgoing => DfDirection::Outgoing,
        Direction::Incoming => DfDirection::Incoming,
        Direction::Undirected => DfDirection::Undirected,
    }
}

fn df_schema(fields: Vec<Field>) -> DfResult<DFSchemaRef> {
    let schema = Schema::new(fields);
    Ok(Arc::new(DFSchema::try_from(schema)?))
}

fn expression_bindings(expression: &GraphExpression, live: &mut HashSet<BoundSymbol>) {
    let _ = expression.visit(&mut |expr| {
        if let GraphExpression::Binding(binding) | GraphExpression::Property { entity: binding, .. } = expr {
            live.insert(binding.clone());
        }
        std::ops::ControlFlow::<()>::Continue(())
    });
}

/// Duplicate sensitivity and relationship dependencies travel independently.
/// An unnamed hop can still be live through a predicate or path exclusion.
fn find_existence_hops(ir: &GraphIr, duplicate_insensitive: bool, live: &HashSet<BoundSymbol>, hops: &mut HashSet<BoundSymbol>) {
    match &ir.kind {
        GraphIrKind::Project { input, items } => {
            let mut child = HashSet::new();
            for item in items {
                expression_bindings(&item.expression, &mut child);
            }
            find_existence_hops(input, duplicate_insensitive, &child, hops);
        }
        GraphIrKind::Aggregation {
            input,
            group_by,
            aggregates,
        } => {
            let mut child = HashSet::new();
            for item in group_by {
                expression_bindings(&item.expression, &mut child);
            }
            for item in aggregates {
                if let Some(value) = &item.argument {
                    expression_bindings(value, &mut child);
                }
            }
            let insensitive = aggregates.is_empty()
                && group_by
                    .iter()
                    .all(|item| matches!(&item.expression, GraphExpression::Binding(binding) if binding.kind == EntityKind::Node));
            find_existence_hops(input, insensitive, &child, hops);
        }
        GraphIrKind::Filter { input, predicate } => {
            let mut child = live.clone();
            expression_bindings(predicate, &mut child);
            find_existence_hops(input, duplicate_insensitive, &child, hops);
        }
        GraphIrKind::Sort { input, keys } => {
            let mut child = live.clone();
            for key in keys {
                expression_bindings(&key.expression, &mut child);
            }
            find_existence_hops(input, duplicate_insensitive, &child, hops);
        }
        GraphIrKind::GraphHydrate { input, .. } => find_existence_hops(input, duplicate_insensitive, live, hops),
        GraphIrKind::NodeScan {
            input: Some(input),
            binding,
            ..
        } => {
            let mut child = live.clone();
            child.insert(binding.clone());
            find_existence_hops(input, duplicate_insensitive, &child, hops);
        }
        GraphIrKind::Expand {
            input,
            from,
            to,
            relationship,
            direction,
            excluded_relationships,
            mode,
            ..
        } => {
            if duplicate_insensitive
                && !live.contains(relationship)
                && excluded_relationships.is_empty()
                && *direction == Direction::Outgoing
                && *mode == hydradb_graph_plan::ExpansionMode::Expand
            {
                hops.insert(relationship.clone());
            }
            let mut child = live.clone();
            child.remove(to);
            child.remove(relationship);
            child.insert(from.clone());
            child.extend(excluded_relationships.iter().cloned());
            find_existence_hops(input, duplicate_insensitive, &child, hops);
        }
        GraphIrKind::ResultWindow { input, .. } | GraphIrKind::Window { input, .. } | GraphIrKind::Unwind { input, .. } => {
            find_existence_hops(input, false, live, hops)
        }
        // Variable paths, correlated branches and effects require separate
        // proofs; no duplicate-elimination permission crosses them.
        _ => {}
    }
}

struct OrderedInput {
    source: BoundSymbol,
    target: BoundSymbol,
    relationship: BoundSymbol,
    labels: Vec<Symbol>,
    relationship_type: String,
    property: Symbol,
    descending: bool,
    lower: GraphExpression,
    upper: GraphExpression,
    lower_inclusive: bool,
    upper_inclusive: bool,
}

fn ordered_input(ir: &GraphIr, keys: &[hydradb_graph_plan::SortKey], state: &LoweringState<'_>) -> Option<OrderedInput> {
    let [key] = keys else {
        return None;
    };
    let GraphExpression::Property { entity, property } = &key.expression else {
        return None;
    };
    if entity.kind != EntityKind::Relationship {
        return None;
    }
    let mut predicates = Vec::new();
    let mut cursor = ir;
    loop {
        match &cursor.kind {
            GraphIrKind::Filter { input, predicate } => {
                predicates.push(predicate);
                cursor = input;
            }
            GraphIrKind::GraphHydrate { input, .. } => cursor = input,
            GraphIrKind::NodeScan {
                input: Some(input),
                binding,
                ..
            } if input.scope.bindings.contains(binding) => cursor = input,
            _ => break,
        }
    }
    let GraphIrKind::Expand {
        input,
        from,
        to,
        relationship,
        types,
        direction: Direction::Outgoing,
        mode: hydradb_graph_plan::ExpansionMode::Expand,
        excluded_relationships,
        ..
    } = &cursor.kind
    else {
        return None;
    };
    if relationship != entity || from == to || !excluded_relationships.is_empty() {
        return None;
    }
    use hydradb_graph_datafusion::runtime::ordered::{ORDER_PAIR, ORDER_RID, ORDER_VALUE};
    if [from, to, relationship]
        .iter()
        .any(|binding| [ORDER_VALUE, ORDER_PAIR, ORDER_RID].contains(&binding.symbol.as_str()))
    {
        return None;
    }
    let GraphIrKind::NodeScan {
        input: None,
        binding,
        labels,
    } = &input.kind
    else {
        return None;
    };
    if binding != from {
        return None;
    }
    let [relationship_type] = types.as_slice() else {
        return None;
    };
    let mut lower = None;
    let mut upper = None;
    fn bounds<'a>(
        expression: &'a GraphExpression,
        entity: &BoundSymbol,
        property: &Symbol,
        lower: &mut Option<(&'a GraphExpression, bool)>,
        upper: &mut Option<(&'a GraphExpression, bool)>,
    ) {
        if let GraphExpression::Binary { left, operator, right } = expression {
            if *operator == GraphBinaryOperator::And {
                bounds(left, entity, property, lower, upper);
                bounds(right, entity, property, lower, upper);
                return;
            }
            if matches!(left.as_ref(),GraphExpression::Property {entity:e,property:p} if e==entity&&p==property) {
                match operator {
                    GraphBinaryOperator::GreaterThan => *lower = Some((right, false)),
                    GraphBinaryOperator::GreaterThanOrEqual => *lower = Some((right, true)),
                    GraphBinaryOperator::LessThan => *upper = Some((right, false)),
                    GraphBinaryOperator::LessThanOrEqual => *upper = Some((right, true)),
                    _ => {}
                }
            }
        }
    }
    for predicate in predicates {
        bounds(predicate, entity, property, &mut lower, &mut upper);
    }
    // Current comparisons use the total graph-value order. A single numeric
    // bound can admit dates and lists, whose properties have no scalar index.
    // Both same-domain bounds are needed to prove complete index coverage.
    let (lower, lower_inclusive) = lower?;
    let (upper, upper_inclusive) = upper?;
    let request = hydradb_graph_provider::OrderedRelationshipScanRequest {
        relationship_type: Arc::from(relationship_type.as_str()),
        property: Arc::from(property.as_str()),
        descending: !key.ascending,
        lower: static_expression_value(lower, state).ok()?,
        upper: static_expression_value(upper, state).ok()?,
        lower_inclusive,
        upper_inclusive,
    };
    request.validate().ok()?;
    Some(OrderedInput {
        source: from.clone(),
        target: to.clone(),
        relationship: relationship.clone(),
        labels: labels.clone(),
        relationship_type: relationship_type.to_string(),
        property: property.clone(),
        descending: !key.ascending,
        lower: lower.clone(),
        upper: upper.clone(),
        lower_inclusive,
        upper_inclusive,
    })
}

fn ordered_relationship_plan(scan: &OrderedInput, state: &LoweringState<'_>, fallback: LogicalPlan) -> DfResult<LogicalPlan> {
    use hydradb_graph_datafusion::runtime::ordered::{ORDER_PAIR, ORDER_RID, ORDER_VALUE};
    let schema = schema_for_bindings([&scan.source, &scan.relationship, &scan.target])?;
    let mut fields = schema.fields().iter().map(|field| field.as_ref().clone()).collect::<Vec<_>>();
    fields.push(Field::new(
        property_column(&scan.relationship, &scan.property),
        canonical_value_data_type(),
        true,
    ));
    for name in [ORDER_VALUE, ORDER_PAIR, ORDER_RID] {
        fields.push(Field::new(name, DataType::UInt64, false));
    }
    let schema = df_schema(fields)?;
    let fallback_schema = Arc::clone(fallback.schema());
    let mut fallback_fields = fallback_schema
        .fields()
        .iter()
        .map(|field| field.as_ref().clone())
        .collect::<Vec<_>>();
    fallback_fields.push(Field::new(
        property_column(&scan.relationship, &scan.property),
        canonical_value_data_type(),
        true,
    ));
    let fallback = graph_extension(
        GraphOperator::GraphHydrate {
            binding: scan.relationship.symbol.to_string(),
            properties: vec![scan.property.to_string()],
            batch_size: state.batch_size,
        },
        vec![fallback],
        Vec::new(),
        df_schema(fallback_fields)?,
    )?;
    let input = graph_extension(
        GraphOperator::OrderedRelationships {
            source: scan.source.symbol.to_string(),
            target: scan.target.symbol.to_string(),
            relationship: scan.relationship.symbol.to_string(),
            relationship_type: scan.relationship_type.clone(),
            property: scan.property.to_string(),
            descending: scan.descending,
            lower_expression: 0,
            upper_expression: 1,
            lower_inclusive: scan.lower_inclusive,
            upper_inclusive: scan.upper_inclusive,
            batch_size: state.batch_size,
        },
        vec![fallback],
        vec![
            to_expr(&scan.lower, &DFSchema::empty(), state)?,
            to_expr(&scan.upper, &DFSchema::empty(), state)?,
        ],
        Arc::clone(&schema),
    )?;
    graph_extension(
        GraphOperator::NodeLabelFilter {
            binding: scan.source.symbol.to_string(),
            labels: scan.labels.iter().map(ToString::to_string).collect(),
        },
        vec![input],
        Vec::new(),
        schema,
    )
    .map_err(Into::into)
}

fn relationship_tie<'a>(mut ir: &'a GraphIr, keys: &[hydradb_graph_plan::SortKey]) -> Option<(&'a str, bool)> {
    let key = keys.first()?;
    let GraphExpression::Property { entity, .. } = &key.expression else {
        return None;
    };
    loop {
        match &ir.kind {
            GraphIrKind::Filter { input, .. }
            | GraphIrKind::GraphHydrate { input, .. }
            | GraphIrKind::NodeScan { input: Some(input), .. } => ir = input,
            GraphIrKind::Expand { relationship, .. } if relationship == entity => {
                return Some((relationship.symbol.as_str(), key.ascending))
            }
            _ => return None,
        }
    }
}
