//! Capacity-based estimates of the owned buffers we can inspect without allocating.
//! BTree node overhead and allocator rounding are deliberately excluded.
use super::*;

fn scalar(value: &VertexPropertyValue) -> usize {
    value.estimated_heap_bytes()
}
// Bound estimator recursion independently of transport/parser validation.
const MAX_ESTIMATE_DEPTH: usize = 64;
fn parameters(values: &BTreeMap<String, QueryParameterValue>) -> usize {
    parameters_at_depth(values, 0)
}
fn parameters_at_depth(values: &BTreeMap<String, QueryParameterValue>, depth: usize) -> usize {
    values
        .iter()
        .map(|(key, value)| {
            key.capacity()
                + std::mem::size_of::<(String, QueryParameterValue)>()
                + if depth < MAX_ESTIMATE_DEPTH {
                    parameter_at_depth(value, depth + 1)
                } else {
                    0
                }
        })
        .sum()
}

fn parameter_at_depth(value: &QueryParameterValue, depth: usize) -> usize {
    match value {
        QueryParameterValue::Scalar(value) => scalar(value),
        QueryParameterValue::List(values) => {
            values.capacity() * std::mem::size_of::<QueryParameterValue>()
                + if depth < MAX_ESTIMATE_DEPTH {
                    values.iter().map(|v| parameter_at_depth(v, depth + 1)).sum::<usize>()
                } else {
                    0
                }
        }
        QueryParameterValue::Map(values) => parameters_at_depth(values, depth),
    }
}
fn properties(values: &BTreeMap<String, VertexPropertyValue>) -> usize {
    values
        .iter()
        .map(|(key, value)| std::mem::size_of::<(String, VertexPropertyValue)>() + key.capacity() + scalar(value))
        .sum()
}
fn metadata(value: &VertexMetadata) -> usize {
    value
        .labels
        .iter()
        .map(|label| std::mem::size_of::<String>() + label.capacity())
        .sum::<usize>()
        + properties(&value.properties)
}
fn vec_bytes<T>(values: &Vec<T>) -> usize {
    values.capacity() * std::mem::size_of::<T>()
}
fn policy(value: &QueryBatchMergePolicy) -> usize {
    [&value.update_if_newer_by, &value.update_if_not_older_by]
        .into_iter()
        .map(|guard| guard.as_ref().map_or(0, String::capacity))
        .sum::<usize>()
        + value
            .create_only_properties
            .iter()
            .map(|key| std::mem::size_of::<String>() + key.capacity())
            .sum::<usize>()
}
pub(super) fn request(value: &ClientQueryRequest) -> u64 {
    (value.query.capacity() + value.query_id.capacity() + parameters(&value.parameters)) as u64
}
pub(super) fn context_parameters(
    request: &ClientQueryRequest,
    mode: crate::CypherEngineMode,
    scalars: &BTreeMap<String, VertexPropertyValue>,
    lists: &BTreeMap<String, Vec<VertexPropertyValue>>,
) -> u64 {
    #[cfg(feature = "datafusion-cypher-engine")]
    if mode == crate::CypherEngineMode::DataFusion {
        let structured_bytes = request
            .parameters
            .iter()
            .filter(|(key, _)| !scalars.contains_key(*key) && !lists.contains_key(*key))
            .map(|(key, value)| key.capacity() + std::mem::size_of::<(String, QueryParameterValue)>() + parameter_at_depth(value, 1))
            .sum::<usize>();
        return bound(scalars, lists).saturating_add(structured_bytes as u64);
    }
    let _ = (request, mode);
    bound(scalars, lists)
}

pub(super) fn bound(scalars: &BTreeMap<String, VertexPropertyValue>, lists: &BTreeMap<String, Vec<VertexPropertyValue>>) -> u64 {
    (properties(scalars)
        + lists
            .iter()
            .map(|(key, values)| {
                std::mem::size_of::<(String, Vec<VertexPropertyValue>)>()
                    + key.capacity()
                    + vec_bytes(values)
                    + values.iter().map(scalar).sum::<usize>()
            })
            .sum::<usize>()) as u64
}
pub(super) fn batch(value: &Option<QueryBatchOperation>) -> u64 {
    use QueryBatchOperation::*;
    let Some(value) = value else { return 0 };
    (match value {
        ReplaceOwnedRelationshipSet { request } => {
            request.edge_type.capacity()
                + request.owner_property.capacity()
                + request.owner.capacity()
                + request.operation_id.capacity()
                + request.content_hash.capacity()
                + metadata(&request.source_constraints)
                + properties(&request.properties.properties)
                + vec_bytes(&request.targets)
                + request.targets.iter().map(|target| metadata(&target.constraints)).sum::<usize>()
                + request.mutation_bytes()
                + crate::query::owned_relationships::MAX_OWNED_MUTATION_BYTES
        }
        MatchMutation {
            query,
            alias,
            rows,
            parameters,
            list_parameters,
        } => {
            query.capacity()
                + alias.capacity()
                + vec_bytes(rows)
                + rows
                    .iter()
                    .flatten()
                    .chain(parameters)
                    .map(|(name, value)| name.capacity() + scalar(value))
                    .sum::<usize>()
                + list_parameters
                    .iter()
                    .map(|(name, values)| name.capacity() + vec_bytes(values) + values.iter().map(scalar).sum::<usize>())
                    .sum::<usize>()
        }
        OutNeighbors { edge_type, sources, .. } => edge_type.capacity() + vec_bytes(sources),
        LabeledOutNeighbors {
            edge_type,
            sources,
            source_labels,
            destination_labels,
            ..
        } => {
            edge_type.capacity() + vec_bytes(sources) + source_labels.iter().chain(destination_labels).map(String::capacity).sum::<usize>()
        }
        CreateEdges { edge_type, edges } | DeleteEdges { edge_type, edges } => edge_type.capacity() + vec_bytes(edges),
        DeleteVertices { vertices, .. } => vec_bytes(vertices),
        DeleteIsolatedVertices { candidates, .. } => {
            vec_bytes(candidates) + candidates.iter().map(|v| metadata(&v.path_node_constraints)).sum::<usize>()
        }
        DeleteVerticesAndIsolatedCandidates {
            detach_vertices,
            isolated_candidates,
            ..
        } => {
            vec_bytes(detach_vertices)
                + vec_bytes(isolated_candidates)
                + isolated_candidates
                    .iter()
                    .map(|v| metadata(&v.path_node_constraints))
                    .sum::<usize>()
        }
        DeleteRelationshipsByProperty {
            edge_type,
            property,
            values,
        } => edge_type.capacity() + property.capacity() + vec_bytes(values) + values.iter().map(scalar).sum::<usize>(),
        CreateEdgesBetweenLabeledVertices {
            edge_type,
            edges,
            source_label,
            destination_label,
        } => edge_type.capacity() + vec_bytes(edges) + source_label.capacity() + destination_label.capacity(),
        UpsertVertices { vertices } => vec_bytes(vertices) + vertices.iter().map(|v| metadata(&v.metadata)).sum::<usize>(),
        GuardedUpsertVertices { vertices, merge_policy } => {
            vec_bytes(vertices) + vertices.iter().map(|v| metadata(&v.metadata)).sum::<usize>() + policy(merge_policy)
        }
        CreateRelationshipsBetweenLabeledVertices {
            edge_type,
            relationships,
            source_label,
            destination_label,
        } => {
            edge_type.capacity()
                + vec_bytes(relationships)
                + relationships.iter().map(|v| properties(&v.metadata.properties)).sum::<usize>()
                + source_label.capacity()
                + destination_label.capacity()
        }
        MergeRelationshipsBetweenLabeledVertices {
            edge_type,
            relationships,
            source_label,
            destination_label,
        } => {
            edge_type.capacity()
                + vec_bytes(relationships)
                + relationships.iter().map(|v| properties(&v.metadata.properties)).sum::<usize>()
                + source_label.capacity()
                + destination_label.capacity()
        }
        GuardedMergeRelationshipsBetweenLabeledVertices {
            edge_type,
            relationships,
            source_label,
            destination_label,
            merge_policy,
        } => {
            edge_type.capacity()
                + vec_bytes(relationships)
                + relationships.iter().map(|v| properties(&v.metadata.properties)).sum::<usize>()
                + source_label.capacity()
                + destination_label.capacity()
                + policy(merge_policy)
        }
        ConstrainedMergeRelationshipsBetweenLabeledVertices {
            edge_type,
            relationships,
            merge_policy,
        } => {
            edge_type.capacity()
                + vec_bytes(relationships)
                + relationships
                    .iter()
                    .map(|row| {
                        properties(&row.relationship.metadata.properties)
                            + metadata(&row.source_constraints)
                            + metadata(&row.destination_constraints)
                    })
                    .sum::<usize>()
                + merge_policy.as_ref().map_or(0, policy)
        }
    }) as u64
}
