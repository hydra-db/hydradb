//! Exact outgoing connections, including segmented adjacency at this view's
//! snapshot. Relationship variants and their properties are deliberately unread.

use std::collections::{BTreeSet, VecDeque};

use super::*;

pub(super) fn scan(view: &SlateGraphReadView, request: ExpansionRequest) -> GraphBatchStream {
    let output = stream::try_unfold(
        (view.clone(), request, 0_usize, VecDeque::<ExpansionRow>::new()),
        |(view, request, mut input_index, mut pending)| async move {
            let mut rows = Vec::new();
            let mut bytes = BatchByteSizer::new(view.max_batch_bytes);
            while rows.len() < view.max_batch_rows.max(1) as usize {
                view.check()?;
                if let Some(row) = pending.pop_front() {
                    if !bytes.try_add(estimated_expansion_row_bytes(&row)?, rows.is_empty()) {
                        pending.push_front(row);
                        break;
                    }
                    rows.push(row);
                    continue;
                }
                let Some(input) = request.inputs.get(input_index) else {
                    break;
                };
                let neighbors = neighbors(&view, &request, input).await?;
                let limit = request.max_results_per_input.unwrap_or(usize::MAX);
                for (relationship_type, destination) in neighbors.into_iter().take(limit) {
                    pending.push_back(ExpansionRow {
                        ordinal: input.input_ordinal,
                        source: input.source_node_id.0,
                        destination,
                        relationship_id: None,
                        properties: BTreeMap::new(),
                        relationship_type,
                        relationship_source: input.source_node_id.0,
                        relationship_destination: destination,
                    });
                }
                input_index += 1;
            }
            if rows.is_empty() {
                return Ok(None);
            }
            let batch = expansion_batch(&rows).map_err(|error| backend_error("arrow", error))?;
            Ok(Some((batch, (view, request, input_index, pending))))
        },
    );
    GraphBatchStream::new(
        output,
        view.bounds(None),
        view.budget.clone(),
        view.cancellation.clone(),
        view.deadline,
    )
}

async fn neighbors(
    view: &SlateGraphReadView,
    request: &ExpansionRequest,
    input: &hydradb_graph_provider::ExpansionInput,
) -> hydradb_graph_provider::Result<BTreeSet<(String, u64)>> {
    let mut neighbors = BTreeSet::new();
    let types = if request.constraints.types.is_empty() {
        vec![None]
    } else {
        request.constraints.types.iter().map(|ty| Some(ty.as_ref())).collect::<Vec<_>>()
    };
    for ty in types {
        let prefix = ty.map_or_else(
            || keys::out_edge_cell_prefix(&view.cell_id),
            |ty| keys::out_prefix(&view.cell_id, ty, input.source_node_id.0),
        );
        let mut canonical = view.scan_prefix(prefix.as_bytes()).await?;
        while let Some(kv) = canonical.next().await.map_err(provider_backend_error)? {
            view.check_work()?;
            view.budget.consume_retained_bytes((kv.key.len() + kv.value.len()) as u64)?;
            let key = std::str::from_utf8(&kv.key).map_err(|error| backend_error("adjacency_key", error))?;
            let edge = decode_edge_record(key, &kv.value).map_err(provider_backend_error)?;
            if edge.src != input.source_node_id.0 || ty.is_some_and(|ty| ty != edge.edge_type) {
                continue;
            }
            insert(view, input, &mut neighbors, edge.edge_type, edge.dst)?;
        }

        let prefix = ty.map_or_else(
            || keys::out_segment_cell_prefix(&view.cell_id),
            |ty| keys::out_segment_src_prefix(&view.cell_id, ty, input.source_node_id.0),
        );
        let mut segments = view.scan_prefix(prefix.as_bytes()).await?;
        while let Some(kv) = segments.next().await.map_err(provider_backend_error)? {
            view.check_work()?;
            view.budget.consume_retained_bytes((kv.key.len() + kv.value.len()) as u64)?;
            let key = std::str::from_utf8(&kv.key).map_err(|error| backend_error("segment_key", error))?;
            let segment = crate::decode_out_edge_segment(key, &kv.value).map_err(provider_backend_error)?;
            if segment.src != input.source_node_id.0 || ty.is_some_and(|ty| ty != segment.edge_type) {
                continue;
            }
            for destination in segment.destinations {
                view.check_work()?;
                if neighbors.contains(&(segment.edge_type.clone(), destination)) {
                    continue;
                }
                let key = keys::out_segment_tombstone(&view.cell_id, &segment.edge_type, segment.src, destination);
                let tombstone = view
                    .get(key.as_bytes())
                    .await?
                    .map(|bytes| crate::decode_u64(&key, &bytes).map_err(provider_backend_error))
                    .transpose()?;
                if crate::segment_edge_visible(segment.storage_sequence, tombstone) {
                    insert(view, input, &mut neighbors, segment.edge_type.clone(), destination)?;
                }
            }
        }
    }
    Ok(neighbors)
}

fn insert(
    view: &SlateGraphReadView,
    input: &hydradb_graph_provider::ExpansionInput,
    neighbors: &mut BTreeSet<(String, u64)>,
    relationship_type: String,
    destination: u64,
) -> hydradb_graph_provider::Result<()> {
    if input.target_node_id.is_some_and(|target| target.0 != destination) || neighbors.contains(&(relationship_type.clone(), destination)) {
        return Ok(());
    }
    if neighbors.len() as u64 >= view.budget.limits().max_total_rows {
        return Err(GraphProviderError::BudgetExceeded {
            resource: hydradb_graph_provider::BudgetResource::Rows,
            limit: view.budget.limits().max_total_rows,
        });
    }
    view.budget
        .consume_retained_bytes((std::mem::size_of::<ExpansionRow>() + relationship_type.len()) as u64)?;
    neighbors.insert((relationship_type, destination));
    Ok(())
}
