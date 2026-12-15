//! The ordered neighbour page: a window over `ORDER BY to ASC` (the
//! internal id) over `Filter* -> Expand` reads one anchor's adjacency in that
//! order from the filters' cursor, instead of the whole hop.

use super::planner::{bind_expression, plan_physical_with_provider};
use super::total_condition;
use crate::vertex_scan::SlateDbDataSource;
use crate::{
    BoundValue, GraphLogicalPlan, GraphPhysicalPlan, GraphPlanResult, LogicalExpression, PatternDirection, PhysicalExpression,
    PhysicalPlanningContext, PhysicalProjection, SortDirection,
};

/// What the window above the sort keeps.
pub(super) enum PageWindow<'a> {
    /// `[SKIP s] LIMIT n`: the leading rows.
    Rows,
    /// `DISTINCT ... [SKIP s] LIMIT n` projecting these plain-value items: the
    /// leading distinct targets, when each projected row names exactly one target.
    DistinctTargets(&'a [PhysicalProjection]),
}

/// `sorted` (a Sort) as an [`GraphPhysicalPlan::OrderedNeighborPage`] under
/// `window`, or `None` when its shape or predicates do not allow one.
/// `fallback` plans `sorted` the ordinary way, and runs only for a page.
#[allow(clippy::too_many_arguments)]
pub(super) fn plan_neighbor_page(
    sorted: &GraphLogicalPlan,
    window: PageWindow<'_>,
    skip: Option<&BoundValue>,
    limit: &BoundValue,
    fallback: impl FnOnce() -> GraphPlanResult<GraphPhysicalPlan>,
    context: &PhysicalPlanningContext,
    provider: &SlateDbDataSource<'_>,
) -> GraphPlanResult<Option<GraphPhysicalPlan>> {
    let GraphLogicalPlan::Sort { input, items } = sorted else {
        return Ok(None);
    };
    let [item] = items.as_slice() else {
        return Ok(None);
    };
    if item.direction != SortDirection::Ascending || item.nulls.is_some() {
        return Ok(None);
    }
    let mut filters = Vec::new();
    let mut below = input.as_ref();
    while let GraphLogicalPlan::Filter {
        operation,
        input,
        predicate,
    } = below
    {
        filters.push((*operation, predicate));
        below = input;
    }
    let GraphLogicalPlan::Expand {
        input: anchor,
        from,
        relationship,
        relationship_types,
        direction,
        to,
        target_labels,
    } = below
    else {
        return Ok(None);
    };
    let [relationship_type] = relationship_types.as_slice() else {
        return Ok(None);
    };
    // Only the internal identity follows adjacency order; a collection that
    // stores client ids lowers `to.id` to a stored property.
    let orders_by_target = matches!(&item.expression, LogicalExpression::Identity(binding) if binding == to);
    if *direction == PatternDirection::Undirected || from == to || !orders_by_target {
        return Ok(None);
    }
    let distinct_targets = match window {
        PageWindow::Rows => false,
        PageWindow::DistinctTargets(projected) => {
            // Rows of one anchor then differ exactly when their targets do.
            let names_target = projected
                .iter()
                .any(|item| matches!(&item.expression, PhysicalExpression::Identity(binding) if binding == to));
            if relationship.is_some() || !names_target {
                return Ok(None);
            }
            true
        }
    };
    // Planned before the residuals bind, so a binding error surfaces from
    // the plan it belongs to.
    let fallback = fallback()?;
    let mut residuals = Vec::with_capacity(filters.len());
    for (operation, predicate) in filters.into_iter().rev() {
        let predicate = bind_expression(predicate, context)?;
        // The page skips targets the Filters would have evaluated, so none
        // of them may raise on a skipped one.
        if !total_condition(&predicate) {
            return Ok(None);
        }
        residuals.push((operation, predicate));
    }
    Ok(Some(GraphPhysicalPlan::OrderedNeighborPage {
        anchor: Box::new(plan_physical_with_provider(anchor, context, provider)?),
        from: from.clone(),
        relationship: relationship.clone(),
        relationship_type: relationship_type.clone(),
        direction: *direction,
        to: to.clone(),
        target_labels: target_labels.clone(),
        residuals,
        skip: skip.cloned(),
        limit: limit.clone(),
        distinct_targets,
        fallback: Box::new(fallback),
    }))
}
