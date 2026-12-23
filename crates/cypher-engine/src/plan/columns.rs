use hydradb_cypher_ast::QueryFailureReason;

use super::{GraphPhysicalPlan, PhysicalProjection};
use crate::{EngineError, EngineResult};

pub(crate) fn column_names(plan: &GraphPhysicalPlan) -> EngineResult<Vec<String>> {
    match plan {
        GraphPhysicalPlan::Project { items, .. } => Ok(items.iter().map(PhysicalProjection::column_name).collect()),
        GraphPhysicalPlan::Finish { .. } => Ok(Vec::new()),
        GraphPhysicalPlan::Next { next, .. } => column_names(next),
        GraphPhysicalPlan::Union { arms, .. } => arms
            .first()
            .ok_or_else(|| EngineError::UnsupportedPlan(QueryFailureReason::Union, "UNION has no arms".to_string()))
            .and_then(column_names),
        _ => Err(EngineError::UnsupportedPlan(
            QueryFailureReason::Other,
            "a result-producing plan must have Project or Union at its root".to_string(),
        )),
    }
}
