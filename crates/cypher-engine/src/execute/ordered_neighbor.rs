use super::*;

/// Runs a [`GraphPhysicalPlan::OrderedNeighborPage`]: the anchor's leading
/// neighbours in target-id order from the residuals' cursor, or `fallback`.
pub(super) async fn ordered_neighbor_rows(
    read: &mut ExecutionRead<'_>,
    plan: &GraphPhysicalPlan,
    row_limit: Option<usize>,
    seed: Option<&BindingRow>,
    fixed: &FixedRecord,
) -> EngineResult<Vec<BindingRow>> {
    let GraphPhysicalPlan::OrderedNeighborPage {
        anchor,
        from,
        relationship,
        relationship_type,
        direction,
        to,
        target_labels,
        residuals,
        skip,
        limit,
        distinct_targets,
        fallback,
    } = plan
    else {
        unreachable!("dispatched only for an ordered neighbour page");
    };
    let skip = skip.as_ref().map(|count| window_count(count, "SKIP")).transpose()?.unwrap_or(0);
    let mut required = window_count(limit, "LIMIT")?.saturating_add(skip);
    // A row limit counts rows, not the distinct targets DISTINCT keeps.
    if !*distinct_targets {
        required = row_limit.map_or(required, |limit| limit.min(required));
    }
    if required == 0 {
        return Ok(Vec::new());
    }
    // The whole plan for every input the page cannot express: DISTINCT
    // must see all of the fallback's rows to keep the leading distinct ones.
    let fallback_limit = (!*distinct_targets).then_some(required);
    if seed.is_some() {
        return execute_binding_plan_in_context(read, fallback, fallback_limit, seed, fixed).await;
    }
    // Read once: several anchors are expanded from these rows below rather
    // than by running `fallback`, which would read the anchor again and
    // charge its hops twice.
    let anchors = execute_binding_plan_in_context(read, anchor, None, None, fixed).await?;
    if anchors.is_empty() {
        return Ok(Vec::new());
    }
    let residuals = residuals
        .iter()
        .map(|(operation, expression)| ResidualPredicate {
            expression,
            operation: *operation,
        })
        .collect::<Vec<_>>();
    // As the ordinary Filter dispatch does: an equality a Filter puts on the
    // relationship's property keeps its selective seek.
    let equality = relationship.as_ref().and_then(|relationship| {
        residuals.iter().find_map(|residual| {
            vertex_scan::equality_candidates(residual.expression, relationship)
                .into_iter()
                .next()
        })
    });
    let single = anchors.len() == 1;
    let spec = ExpandSpec {
        from,
        relationship: relationship.as_ref(),
        relationship_types: std::slice::from_ref(relationship_type),
        direction: *direction,
        to,
        target_labels,
        relationship_equality: equality.as_ref(),
        target_after: target_id_lower_bound(&residuals, to),
        ordered_window: single,
        one_row_per_target: single && *distinct_targets,
    };
    if single {
        // One input's hop emits by target, then relationship id, paged or
        // not: the order the Sort would have given.
        return expand_rows(&mut **read, anchors, spec, Some(required), &residuals).await;
    }
    // Several anchors interleave their targets, so the hop runs whole over
    // every anchor and is ranked as `fallback`'s Sort ranks it: a stable sort
    // by target id keeps ties in hop order. DISTINCT must see every row.
    let rows = expand_rows(&mut **read, anchors, spec, None, &residuals).await?;
    read.record_retained_rows(rows.len());
    let items = [PhysicalSort {
        expression: PhysicalExpression::Identity(to.clone()),
        direction: SortDirection::Ascending,
        nulls: None,
    }];
    let rows = match fallback_limit {
        Some(limit) => top_k_rows(rows, &items, limit)?,
        None => sort_rows(rows, &items)?,
    };
    read.check_intermediate_rows("cypher_sort_intermediate_rows", rows.len())?;
    Ok(rows)
}

/// The strictest lower bound the residuals put on `to`'s internal id as a
/// conjunct: `to.id > n` (or `n < to.id`) bounds it after `n`, `to.id >= n`
/// after `n - 1`. Anything else bounds nothing.
fn target_id_lower_bound(residuals: &[ResidualPredicate<'_>], to: &Symbol) -> Option<VertexId> {
    fn is_target_id(expression: &PhysicalExpression, to: &Symbol) -> bool {
        matches!(expression, PhysicalExpression::Identity(binding) if binding == to)
    }
    fn integer(expression: &PhysicalExpression) -> Option<i128> {
        match expression {
            PhysicalExpression::Value(value) => match value.value {
                ScalarValue::Integer(n) => Some(n),
                _ => None,
            },
            _ => None,
        }
    }
    fn walk(expression: &PhysicalExpression, to: &Symbol, bound: &mut Option<VertexId>) {
        let PhysicalExpression::Binary { left, operator, right } = expression else {
            return;
        };
        let after = match operator {
            PhysicalBinaryOperator::And => {
                walk(left, to, bound);
                walk(right, to, bound);
                return;
            }
            PhysicalBinaryOperator::GreaterThan if is_target_id(left, to) => integer(right),
            PhysicalBinaryOperator::LessThan if is_target_id(right, to) => integer(left),
            PhysicalBinaryOperator::GreaterThanOrEqual if is_target_id(left, to) => integer(right).map(|n| n - 1),
            PhysicalBinaryOperator::LessThanOrEqual if is_target_id(right, to) => integer(left).map(|n| n - 1),
            _ => None,
        };
        // Below zero bounds nothing a vertex id can be under.
        if let Some(after) = after.and_then(|n| VertexId::try_from(n).ok()) {
            *bound = Some(bound.map_or(after, |current| current.max(after)));
        }
    }
    let mut bound = None;
    for residual in residuals {
        walk(residual.expression, to, &mut bound);
    }
    bound
}
