use super::*;

impl GraphShard {
    /// Declines outgoing segments and incoming reads without a reverse index.
    /// An outgoing continuation has already passed the segment check.
    #[cfg(feature = "experimental-cypher-engine")]
    #[allow(clippy::too_many_arguments)]
    pub(in crate::shard) async fn neighbor_page(
        &self,
        snapshot: &GraphStorageSnapshot,
        cell_id: &str,
        edge_type: &str,
        vertex: VertexId,
        direction: hydradb_cypher_engine::ExpandDirection,
        after: Option<VertexId>,
        size: usize,
        budget: &QueryBudget,
        check_edge: impl FnMut(usize) -> Result<()> + Send,
    ) -> Result<Option<Vec<VertexId>>> {
        use hydradb_cypher_engine::ExpandDirection;
        let incoming = direction == ExpandDirection::Incoming;
        if incoming && !self.writes_reverse_index() {
            validate_component("cell_id", cell_id)?;
            validate_component("edge_type", edge_type)?;
            return Ok(None);
        }
        if !incoming && after.is_none() {
            validate_component("cell_id", cell_id)?;
            validate_component("edge_type", edge_type)?;
            let prefix = keys::out_segment_src_prefix(cell_id, edge_type, vertex);
            let segmented = budget
                .read_only_io("query_out_neighbor_page", async {
                    let mut iter = snapshot
                        .scan_prefix_with_options(prefix.as_bytes(), .., &remote_scan_options_for_expected_items(1))
                        .await?;
                    Ok::<_, GraphError>(iter.next().await?.is_some())
                })
                .await?;
            if segmented {
                return Ok(None);
            }
        }
        self.indexed_neighbor_page(snapshot, cell_id, edge_type, vertex, incoming, after, size, budget, check_edge)
            .await
            .map(Some)
    }

    /// Both directional adjacency indexes end in zero-padded numeric neighbor order,
    /// including in existing SSTs. This reads canonical rows only.
    #[allow(clippy::too_many_arguments)]
    async fn indexed_neighbor_page(
        &self,
        snapshot: &GraphStorageSnapshot,
        cell_id: &str,
        edge_type: &str,
        vertex: VertexId,
        incoming: bool,
        after: Option<VertexId>,
        size: usize,
        budget: &QueryBudget,
        mut check_edge: impl FnMut(usize) -> Result<()> + Send,
    ) -> Result<Vec<VertexId>> {
        validate_component("cell_id", cell_id)?;
        validate_component("edge_type", edge_type)?;
        let operation = if incoming {
            "query_in_neighbor_page"
        } else {
            "query_out_neighbor_page"
        };
        budget
            .read_only_io(operation, async {
                // A selective predicate can exhaust a hub across many small pages.
                // Use the same cache admission as the full directional adjacency scan.
                let (prefix, degree) = if incoming {
                    (
                        keys::in_prefix(cell_id, edge_type, vertex),
                        keys::degree_in(cell_id, edge_type, vertex),
                    )
                } else {
                    (
                        keys::out_prefix(cell_id, edge_type, vertex),
                        keys::degree_out(cell_id, edge_type, vertex),
                    )
                };
                let options = remote_scan_options_for_expected_items(self.degree_for_cache_admission(snapshot, &degree).await?);
                let start = after
                    .map(|id| std::ops::Bound::Excluded(format!("{id:020}").into_bytes()))
                    .unwrap_or(std::ops::Bound::Unbounded);
                let mut edges = snapshot
                    .scan_prefix_with_options(prefix.as_bytes(), (start, std::ops::Bound::Unbounded), &options)
                    .await?;
                let mut page = Vec::new();
                while page.len() < size {
                    budget.check(operation)?;
                    let Some(kv) = edges.next().await? else { break };
                    check_edge(page.len() + 1)?;
                    let key = String::from_utf8_lossy(&kv.key);
                    let edge = decode_edge_record(&key, &kv.value)?;
                    let neighbor = if incoming { edge.src } else { edge.dst };
                    if !key.strip_prefix(&prefix).is_some_and(|suffix| suffix == format!("{neighbor:020}")) {
                        return Err(GraphError::CorruptValue {
                            key: key.into_owned(),
                            reason: "adjacency key and neighbor disagree".to_owned(),
                        });
                    }
                    page.push(neighbor);
                }
                Ok(page)
            })
            .await
    }

    pub(in crate::shard) async fn in_neighbors_in_storage_snapshot_for_query(
        &self,
        snapshot: &GraphStorageSnapshot,
        cell_id: &str,
        edge_type: &str,
        vertex: VertexId,
        limit: Option<usize>,
        budget: &QueryBudget,
    ) -> Result<Vec<VertexId>> {
        match limit {
            Some(size) => {
                self.indexed_neighbor_page(snapshot, cell_id, edge_type, vertex, true, None, size, budget, |_| Ok(()))
                    .await
            }
            None => {
                budget
                    .read_only_io(
                        "native_path_storage_neighbors",
                        self.in_neighbors_in_storage_snapshot(snapshot, cell_id, edge_type, vertex),
                    )
                    .await
            }
        }
    }
}
