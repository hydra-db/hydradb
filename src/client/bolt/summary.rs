use boltr::error::BoltError;
use boltr::types::{BoltDict, BoltValue};

use crate::QueryMutationCounters;

pub(super) fn mutation_stats(counters: &QueryMutationCounters) -> Result<BoltValue, BoltError> {
    let mut stats = BoltDict::from([("contains-updates".to_string(), BoltValue::Boolean(counters.contains_updates()))]);
    for (name, count) in [
        ("nodes-created", counters.created_vertices),
        ("nodes-deleted", counters.deleted_vertices),
        ("relationships-created", counters.created_relationships.max(counters.created_edges)),
        ("relationships-deleted", counters.deleted_edges),
    ] {
        if count != 0 {
            let value = i64::try_from(count).map_err(|_| {
                BoltError::Query {
                    code: "Neo.ClientError.Statement.ArithmeticError".to_string(),
                    message: format!(
                        "mutation summary {name} is {count}, exceeding the Bolt integer limit {}; the write may already be committed; do not retry it automatically",
                        i64::MAX,
                    ),
                }
            })?;
            stats.insert(name.to_string(), BoltValue::Integer(value));
        }
    }
    Ok(BoltValue::Dict(stats))
}
