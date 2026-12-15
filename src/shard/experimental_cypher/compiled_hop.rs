//! Lazy topology state owned by one expansion operator's read view.

use super::super::topology_tail::GraphTopologyOverlay;
use super::*;
use crate::sparse_kernel::{CompactOrdinalVec, CscCursor};

pub(super) const CSC_SOURCE_BATCH_SIZE: usize = 1024;
/// Base CSC entries between accounting checks; overlay entries are excluded.
pub(super) const CSC_EDGE_BATCH_SIZE: usize = 4096;

/// The remembered position in one source's sorted overlay changes.
type OverlayCursor<'a> = std::iter::Peekable<std::collections::btree_map::Iter<'a, VertexId, bool>>;

pub(super) struct CscExpansionContext {
    types: Vec<String>,
    directions: Vec<ExpandDirection>,
    /// `Some`, including an empty map, means initialization is complete.
    prepared: Option<BTreeMap<String, CompiledType>>,
}

pub(super) struct CompiledType {
    matrix: Arc<crate::sparse_kernel::CompiledGraphBlasMatrix>,
    outgoing: Option<GraphTopologyOverlay>,
    incoming: Option<GraphTopologyOverlay>,
}

/// Plan and consume one edge batch before returning its base-edge and completed-source counts.
pub(super) fn scan_edge_batch<'o>(
    cursor: &mut CscCursor<'_>,
    allowance: usize,
    offsets: &mut [(usize, usize)],
    overlay: Option<&'o GraphTopologyOverlay>,
    overlay_cursor: &mut Option<OverlayCursor<'o>>,
    output: &mut Vec<ExpandNeighbor>,
    edge_type: &str,
) -> (usize, usize) {
    let matrix = cursor.matrix();
    let first_source = cursor.source_pos();
    // Pass 1: construct one (start, stop) offset pair per source occurrence,
    // including empty rows. Only the last source can be split by the allowance.
    let (slots, edges) = cursor.plan_offsets(allowance, offsets);
    let completed_sources = cursor.source_pos() - first_source;
    let sources = &cursor.sources()[first_source..first_source + slots];
    let ranges = &offsets[..slots];
    // Pass 2: scan those slices and merge overlay changes directly into output.
    // Planning advances the cursor; consumption finishes here before accounting.
    match matrix.indices() {
        CompactOrdinalVec::U32(indices) => scan_typed_neighbors(
            matrix.vertices(),
            indices,
            sources,
            ranges,
            completed_sources,
            overlay,
            overlay_cursor,
            output,
            edge_type,
        ),
        CompactOrdinalVec::U64(indices) => scan_typed_neighbors(
            matrix.vertices(),
            indices,
            sources,
            ranges,
            completed_sources,
            overlay,
            overlay_cursor,
            output,
            edge_type,
        ),
    }
    (edges, completed_sources)
}

#[allow(clippy::too_many_arguments)]
fn scan_typed_neighbors<'o, I: Copy + Into<u64>>(
    vertices: &[VertexId],
    indices: &[I],
    sources: &[VertexId],
    offsets: &[(usize, usize)],
    completed_sources: usize,
    overlay: Option<&'o GraphTopologyOverlay>,
    overlay_cursor: &mut Option<OverlayCursor<'o>>,
    output: &mut Vec<ExpandNeighbor>,
    edge_type: &str,
) {
    let Some(overlay) = overlay else {
        for (&source, &(start, stop)) in sources.iter().zip(offsets) {
            scan_base_row(vertices, &indices[start..stop], source, output, edge_type);
        }
        return;
    };
    for (slot, (&source, &(start, stop))) in sources.iter().zip(offsets).enumerate() {
        if overlay_cursor.is_none() {
            *overlay_cursor = overlay.out_changes(source).map(Iterator::peekable);
        }
        let Some(changes) = overlay_cursor.as_mut() else {
            scan_base_row(vertices, &indices[start..stop], source, output, edge_type);
            continue;
        };
        // Merge both sorted streams in one pass: emit earlier additions,
        // suppress deleted base neighbors, and emit matching additions once.
        for &ordinal in &indices[start..stop] {
            let neighbor = vertices[ordinal.into() as usize];
            while let Some((&changed, &exists)) = changes.peek().copied() {
                if changed >= neighbor {
                    break;
                }
                changes.next();
                if exists {
                    append_neighbor(output, edge_type, source, changed);
                }
            }
            let deleted = match changes.peek().copied() {
                Some((&changed, &exists)) if changed == neighbor => {
                    changes.next();
                    !exists
                }
                _ => false,
            };
            if !deleted {
                append_neighbor(output, edge_type, source, neighbor);
            }
        }
        // Flush trailing additions only when this source's base row is complete.
        // A split row retains even an exhausted iterator to avoid replaying it.
        // Reset per source occurrence, including repeated vertex IDs.
        if slot < completed_sources {
            for (&neighbor, &exists) in changes.by_ref() {
                if exists {
                    append_neighbor(output, edge_type, source, neighbor);
                }
            }
            *overlay_cursor = None;
        }
    }
}

fn scan_base_row<I: Copy + Into<u64>>(
    vertices: &[VertexId],
    indices: &[I],
    source: VertexId,
    output: &mut Vec<ExpandNeighbor>,
    edge_type: &str,
) {
    for &ordinal in indices {
        append_neighbor(output, edge_type, source, vertices[ordinal.into() as usize]);
    }
}

#[inline]
fn append_neighbor(output: &mut Vec<ExpandNeighbor>, edge_type: &str, input: VertexId, neighbor: VertexId) {
    output.push(ExpandNeighbor {
        input,
        neighbor,
        relationship_type: edge_type.to_owned(),
    });
}

impl CompiledType {
    fn overlay(&self, direction: ExpandDirection) -> StorageResult<&GraphTopologyOverlay> {
        match direction {
            ExpandDirection::Outgoing => self.outgoing.as_ref(),
            ExpandDirection::Incoming => self.incoming.as_ref(),
        }
        .ok_or_else(|| StorageError::new("expansion direction was not prepared"))
    }

    pub(super) fn neighbor_batch_cursor<'a>(
        &'a self,
        inputs: &'a [VertexId],
        direction: ExpandDirection,
    ) -> StorageResult<(CscCursor<'a>, Option<&'a GraphTopologyOverlay>)> {
        let overlay = self.overlay(direction)?;
        Ok((
            self.matrix.neighbor_batch_cursor(inputs, direction == ExpandDirection::Incoming),
            (!overlay.is_empty()).then_some(overlay),
        ))
    }
}

impl HydraDbCypherRead<'_> {
    pub(super) fn csc_expansion_view(&self, types: &[String], directions: &[ExpandDirection]) -> Option<Self> {
        let outgoing = directions.contains(&ExpandDirection::Outgoing);
        let incoming = directions.contains(&ExpandDirection::Incoming);
        if !self.shard.experimental_csc_expansion
            || crate::sparse_kernel::default_matrix_kernel(&self.shard.cache_policy) == SparseKernelBackend::Adjacency
            || (!outgoing && !incoming)
        {
            return None;
        }
        let mut read = self.query_view();
        read.csc = Some(CscExpansionContext {
            types: types.to_vec(),
            directions: directions.to_vec(),
            prepared: None,
        });
        Some(read)
    }

    pub(super) async fn ensure_csc_initialized(&mut self) -> StorageResult<()> {
        let Some(context) = &self.csc else { return Ok(()) };
        if context.prepared.is_some() {
            return Ok(());
        }
        // Keep preparation outside the expansion span so read accounting is
        // attributed once, just as with the separate preparation call.
        let prepared = traced_operator(
            "prepare_expansion",
            operator_span("prepare_expansion"),
            self.prepare_csc_expansion(&context.types, &context.directions),
            |_| 0,
        )
        .await?;
        self.csc.as_mut().expect("CSC view remains present").prepared = Some(prepared);
        Ok(())
    }

    async fn prepare_csc_expansion(
        &self,
        types: &[String],
        directions: &[ExpandDirection],
    ) -> StorageResult<BTreeMap<String, CompiledType>> {
        let outgoing = directions.contains(&ExpandDirection::Outgoing);
        let incoming = directions.contains(&ExpandDirection::Incoming);
        let mut prepared = BTreeMap::new();
        let mut retained_edges = 0_u64;
        for edge_type in types.iter().collect::<BTreeSet<_>>() {
            storage_result(self.budget.check("experimental_csc_prepare"))?;
            storage_result(validate_component("edge_type", edge_type))?;
            let span = tracing::info_span!(
                "storage.csc_prepare",
                hydradb.cell_id = self.cell_id,
                hydradb.edge_type = %edge_type,
                hydradb.read_epoch = self.read_epoch,
                outgoing,
                incoming,
                hydradb.base_sequence = tracing::field::Empty,
                hydradb.generation = tracing::field::Empty,
                hydradb.outcome = tracing::field::Empty,
                hydradb.fallback.reason = tracing::field::Empty,
                hydradb.reverse_init_us = tracing::field::Empty,
            );
            let compiled = self
                .budget
                .read_only_io(
                    "experimental_csc_prepare",
                    SlateGraphStore::scope_snapshot(Arc::clone(&self.snapshot), async {
                        let Some(generation) = self.shard.discover_graph_index(self.cell_id, edge_type).await? else {
                            span.record("hydradb.fallback.reason", "missing_generation");
                            return Ok(None);
                        };
                        span.record("hydradb.base_sequence", generation.base_sequence);
                        span.record("hydradb.generation", &generation.generation);
                        self.shard
                            .compiled_graphblas_query_snapshot_at(
                                self.cell_id,
                                edge_type,
                                generation.base_sequence,
                                self.snapshot.as_ref(),
                                &self.budget,
                                !outgoing,
                            )
                            .await
                    }),
                )
                .instrument(span.clone())
                .await;
            let (matrix, overlay, rebuilt) = match compiled {
                Ok(Some(compiled)) => compiled,
                Ok(None) => {
                    span.record("hydradb.outcome", "adjacency");
                    continue;
                }
                Err(error) if super::super::topology_tail::is_graph_index_wal_overlay_limit(&error) => {
                    span.record("hydradb.outcome", "adjacency");
                    span.record("hydradb.fallback.reason", "wal_limit");
                    continue;
                }
                Err(error) => return Err(storage_error(error)),
            };
            let overlay = overlay.unwrap_or_default();
            let edges = overlay.entries().count() as u64;
            if retained_edges.saturating_add(edges) > self.shard.limits.max_query_scan_edges {
                span.record("hydradb.outcome", "adjacency");
                span.record("hydradb.fallback.reason", "overlay_retention_limit");
                continue;
            }
            retained_edges += edges;
            if incoming {
                if let Some(elapsed) = matrix.ensure_incoming() {
                    span.record("hydradb.reverse_init_us", elapsed.as_micros().min(u64::MAX as u128) as u64);
                }
            }
            storage_result(self.budget.check("experimental_csc_prepare"))?;
            let mut topology = CompiledType {
                matrix,
                outgoing: None,
                incoming: None,
            };
            if outgoing {
                if incoming {
                    let mut reverse = GraphTopologyOverlay::default();
                    for (src, dst, exists) in overlay.entries() {
                        storage_result(self.budget.check("experimental_csc_overlay"))?;
                        reverse.set(dst, src, exists);
                    }
                    topology.incoming = Some(reverse);
                }
                topology.outgoing = Some(overlay);
            } else {
                // The tail helper built this index by destination directly.
                topology.incoming = Some(overlay);
            }
            self.shard.record_graphblas_snapshot(rebuilt);
            span.record("hydradb.outcome", "csc");
            prepared.insert(edge_type.clone(), topology);
        }
        Ok(prepared)
    }

    pub(super) fn compiled_expansion_type(&self, edge_type: &str) -> Option<&CompiledType> {
        self.csc.as_ref()?.prepared.as_ref()?.get(edge_type)
    }
}
