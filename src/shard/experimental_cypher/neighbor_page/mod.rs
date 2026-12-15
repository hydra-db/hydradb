use super::*;

impl HydraDbCypherRead<'_> {
    pub(super) async fn read_neighbor_page(
        &self,
        direction: ExpandDirection,
        input: VertexId,
        edge_type: &str,
        after: Option<VertexId>,
        size: usize,
        first_page: bool,
    ) -> StorageResult<Option<Vec<VertexId>>> {
        let operation = match direction {
            ExpandDirection::Outgoing => "outgoing_neighbor_page",
            ExpandDirection::Incoming => "incoming_neighbor_page",
        };
        traced_operator(
            operation,
            operator_span(operation),
            async {
                let page = storage_result(
                    self.shard
                        .neighbor_page(
                            &self.snapshot,
                            self.cell_id,
                            edge_type,
                            input,
                            direction,
                            after,
                            size,
                            &self.budget,
                            |rows| self.check_neighbor_page_edge(rows),
                        )
                        .await,
                )?;
                if page.is_some() {
                    if direction == ExpandDirection::Outgoing {
                        observability::record_expansion_lookups(&self.shard.operation_metrics, ExpansionPath::Page, 1);
                    }
                    if first_page {
                        self.shard.operation_metrics.record_experimental_relationship_expand();
                    }
                }
                Ok(page)
            },
            |result| result.as_ref().ok().and_then(Option::as_ref).map_or(0, Vec::len),
        )
        .await
    }

    fn check_neighbor_page_edge(&self, rows: usize) -> Result<()> {
        let limit = self.shard.limits.max_query_scan_edges;
        // The first excess entry marks exhaustion for all forks. Charge only
        // after next() yields an entry so EOF at the limit still succeeds.
        let charged = self.scanned_edges.try_update(Ordering::AcqRel, Ordering::Acquire, |scanned| {
            (scanned <= limit).then_some(scanned.saturating_add(1))
        });
        if !charged.is_ok_and(|scanned| scanned < limit) {
            return Err(GraphError::AdmissionRejected {
                operation: "experimental_cypher_expand_scanned_edges",
                actual: limit.saturating_add(1),
                limit,
            });
        }
        ensure_limit(
            "experimental_cypher_expand_neighbor_page_rows",
            rows as u64,
            self.shard.limits.max_query_intermediate_rows as u64,
        )
    }
}
