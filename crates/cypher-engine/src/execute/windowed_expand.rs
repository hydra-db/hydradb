use super::*;

/// The neighbours of one input that share a target, and the storage
/// orientations and types that reach it. A target is the unit a windowed
/// expansion reads: every relationship to it is read together, because the
/// hop orders an input's rows by target and then by relationship identity.
struct NeighborGroup {
    target: VertexId,
    /// `(index into storage_directions, relationship type)`.
    via: Vec<(usize, String)>,
}

/// Fewest inputs a windowed expansion lists neighbours for at once, so a hop
/// over many inputs that each reach little does not pay a round trip per
/// input.
const WINDOWED_EXPAND_MIN_LIST_INPUTS: usize = 64;

/// Page width for filtered and target-ordered hops and small windows.
const NEIGHBOR_PAGE_TARGETS: usize = 64;

/// Let an unordered `LIMIT 500` use one page without letting a large
/// window set the size of the adjacency buffer.
const MAX_NEIGHBOR_PAGE_TARGETS: usize = 512;

/// [`expand_rows`] under a `LIMIT`: the same rows in the same order, reading
/// only the relationships and targets the window needs.
///
/// The eager hop reads every relationship of every input and hydrates every
/// target before emitting its first row, so `LIMIT 50` from a vertex with
/// ten thousand relationships paid for all ten thousand. Here neighbours are
/// listed first -- the cheap adjacency read -- and relationship records are
/// read target by target in output order: by input row, then by target, which
/// is the order the eager hop sorts into. Each round reads the next `batch`
/// targets, emits what it can, and stops once `limit` rows passed `residuals`.
/// With a finite window, `batch` starts at the window and doubles each round.
/// With no window, all matching rows are returned, but records are read in
/// fixed-size batches and released after filtering. The adjacency/identity
/// bookkeeping and matching output still obey the existing query work caps;
/// one target pair may contain multiple parallel relationships.
///
/// `None` when the backend cannot list neighbours on their own; the caller
/// then runs the eager hop.
pub(super) async fn expand_rows_windowed(
    read: &mut dyn GraphRead,
    rows: &[BindingRow],
    spec: &ExpandSpec<'_>,
    limit: Option<usize>,
    residuals: &[ResidualPredicate<'_>],
    expansion: &mut ExpansionDelegate<'_>,
) -> EngineResult<Option<Vec<BindingRow>>> {
    let storage_directions = spec.direction.storage_directions();
    let requested_types = spec.relationship_types.iter().map(Symbol::as_str).collect::<BTreeSet<_>>();
    let row_inputs = rows
        .iter()
        .map(|row| binding_vertex(row, spec.from).map(|vertex| vertex.id))
        .collect::<EngineResult<Vec<_>>>()?;
    // Listed inputs, each with its targets in ascending order.
    let mut groups = BTreeMap::<VertexId, Vec<NeighborGroup>>::new();
    // Read groups, keyed by `(input, target)`, relationships by identity.
    let mut fetched = BTreeMap::<(VertexId, VertexId), Vec<RelationshipRecord>>::new();
    // A self-loop is returned by both orientations; see the eager hop.
    let mut seen = BTreeSet::<(VertexId, RelationshipId)>::new();
    let mut targets = BTreeMap::<VertexId, Option<VertexRecord>>::new();
    let mut relationship_rows = 0_usize;
    // Latched: once a hop has listed more targets than one batch, it stays
    // transient. Re-summing every listed group per batch made a hop over N
    // small inputs quadratic; the latch sums at most one
    // batch's worth of groups, then never again.
    let mut transient_hydration = false;
    // Unwindowed reads discard heavy records after each batch. Remember only
    // identities across batches so repeated input bindings do not spend the
    // unique-relationship allowance twice when their records are re-read.
    let mut counted = BTreeSet::new();
    let mut output = Vec::new();
    let (mut row_index, mut group_index) = (0_usize, 0_usize);
    let mut batch = limit.unwrap_or(FILTERED_EXPAND_BATCH_TARGETS).max(1);
    // A single ordered stream can resume by target id. Multiple inputs, types
    // or directions still use the merged listing below. A target-ordered
    // window pages whatever its size, since it needs only its leading
    // targets.
    let mut paged = rows.len() == 1
        && matches!(storage_directions, [ExpandDirection::Outgoing] | [ExpandDirection::Incoming])
        && spec.relationship_types.len() == 1;
    // A window wider than one small page can ask for wider pages.
    // It keeps the listing path's hydration because it produces the same rows.
    let wide_limit = limit.filter(|&n| paged && !spec.ordered_window && n > NEIGHBOR_PAGE_TARGETS);
    let page_targets = wide_limit
        .map_or(NEIGHBOR_PAGE_TARGETS, |n| n.min(MAX_NEIGHBOR_PAGE_TARGETS))
        // With a zero-row allowance, one probe distinguishes EOF from a row.
        .min(read.max_intermediate_rows().unwrap_or(usize::MAX).max(1));
    // Only an incoming listing starts at the cursor. An outgoing page detects
    // segment-backed adjacency only on a first request without a cursor, so
    // an outgoing listing starts at the first neighbour and drops the targets
    // at or before the cursor before reading or hydrating them (below).
    let mut after = match storage_directions {
        [ExpandDirection::Incoming] => spec.target_after,
        _ => None,
    };
    let mut first_page = true;
    while row_index < rows.len() {
        read.checkpoint("cypher_expand_window")?;
        if paged && !groups.contains_key(&row_inputs[row_index]) {
            let input = row_inputs[row_index];
            let edge_type = spec.relationship_types[0].as_str();
            // A partial final page can fill a wide window at the scan limit.
            let size = wide_limit.map_or(batch, |n| n - output.len()).min(page_targets);
            let page = match storage_directions {
                [ExpandDirection::Incoming] => read.incoming_neighbor_page(input, edge_type, after, size, first_page).await?,
                _ => read.outgoing_neighbor_page(input, edge_type, after, size).await?,
            };
            let was_first_page = std::mem::replace(&mut first_page, false);
            match page {
                Some(ids) => {
                    if ids.len() > size
                        || ids.windows(2).any(|pair| pair[0] >= pair[1])
                        || after.zip(ids.first()).is_some_and(|(a, first)| *first <= a)
                    {
                        return Err(EngineError::InvalidStorageResponse(
                            "neighbor page violated cursor order or size".to_string(),
                        ));
                    }
                    read.check_intermediate_rows("cypher_expand_neighbor_page_rows", ids.len())?;
                    after = if ids.len() == size { ids.last().copied() } else { None };
                    groups.insert(
                        input,
                        ids.into_iter()
                            // An outgoing listing starts at the first
                            // neighbour; the Filter rejects these anyway.
                            .filter(|target| spec.target_after.is_none_or(|bound| *target > bound))
                            .map(|target| NeighborGroup {
                                target,
                                via: vec![(0, edge_type.to_owned())],
                            })
                            .collect(),
                    );
                }
                None if was_first_page => paged = false,
                None => {
                    return Err(EngineError::InvalidStorageResponse(
                        "backend declined a continuation of a neighbor page".to_string(),
                    ))
                }
            }
        }
        // List the next inputs, in row order, when the cursor reaches one
        // that is not listed yet.
        if !groups.contains_key(&row_inputs[row_index]) {
            let chunk_size = batch.max(WINDOWED_EXPAND_MIN_LIST_INPUTS);
            let mut chunk = BTreeSet::new();
            for input in &row_inputs[row_index..] {
                if chunk.len() >= chunk_size {
                    break;
                }
                if !groups.contains_key(input) {
                    chunk.insert(*input);
                }
            }
            let mut listed = BTreeMap::<VertexId, BTreeMap<VertexId, BTreeSet<(usize, String)>>>::new();
            for (direction_index, direction) in storage_directions.iter().copied().enumerate() {
                let request = ExpandRequest {
                    input_vertex_ids: chunk.iter().copied().collect(),
                    direction,
                    relationship_types: spec.relationship_types.iter().map(ToString::to_string).collect(),
                };
                let Some(neighbors) = expansion.expand_neighbors(read, &request).await? else {
                    if groups.is_empty() && direction_index == 0 {
                        return Ok(None);
                    }
                    return Err(EngineError::InvalidStorageResponse(
                        "the backend stopped listing neighbours partway through an expansion".to_string(),
                    ));
                };
                for neighbor in neighbors {
                    read.checkpoint("cypher_expand_neighbors")?;
                    if !chunk.contains(&neighbor.input)
                        || (!requested_types.is_empty() && !requested_types.contains(neighbor.relationship_type.as_str()))
                    {
                        continue;
                    }
                    listed
                        .entry(neighbor.input)
                        .or_default()
                        .entry(neighbor.neighbor)
                        .or_default()
                        .insert((direction_index, neighbor.relationship_type));
                }
            }
            for input in chunk {
                let input_groups = listed
                    .remove(&input)
                    .unwrap_or_default()
                    .into_iter()
                    // The Filter rejects every target at or before the cursor
                    // whatever the input, so neither read nor hydrate them.
                    .filter(|(target, _)| spec.target_after.is_none_or(|after| *target > after))
                    .map(|(target, via)| NeighborGroup {
                        target,
                        via: via.into_iter().collect(),
                    })
                    .collect();
                groups.insert(input, input_groups);
            }
        }

        // The unread targets among the next `batch`, in output order. The
        // walk stops at an input not listed yet; the next round lists it.
        // `(input, target)` to the target's position among the input's groups.
        let mut planned = BTreeMap::<(VertexId, VertexId), usize>::new();
        let (mut walk_row, mut walk_group, mut walked) = (row_index, group_index, 0_usize);
        while walk_row < rows.len() && walked < batch {
            let input = row_inputs[walk_row];
            let Some(input_groups) = groups.get(&input) else {
                break;
            };
            let Some(group) = input_groups.get(walk_group) else {
                walk_row += 1;
                walk_group = 0;
                continue;
            };
            if !fetched.contains_key(&(input, group.target)) {
                planned.insert((input, group.target), walk_group);
            }
            walk_group += 1;
            walked += 1;
        }

        if !planned.is_empty() {
            let mut read_now = BTreeMap::<(VertexId, VertexId), Vec<RelationshipRecord>>::new();
            for (direction_index, direction) in storage_directions.iter().copied().enumerate() {
                let neighbors = planned
                    .iter()
                    .flat_map(|(&(input, target), &position)| {
                        groups[&input][position]
                            .via
                            .iter()
                            .filter(move |(index, _)| *index == direction_index)
                            .map(move |(_, relationship_type)| ExpandNeighbor {
                                input,
                                neighbor: target,
                                relationship_type: relationship_type.clone(),
                            })
                    })
                    .collect::<Vec<_>>();
                if neighbors.is_empty() {
                    continue;
                }
                let returned = read.expand_relationships_between(direction, &neighbors).await?;
                for relationship in canonical_relationships(read, returned)?.into_values() {
                    read.checkpoint("cypher_expand_relationships")?;
                    if !requested_types.is_empty() && !requested_types.contains(relationship.relationship_type.as_str()) {
                        continue;
                    }
                    let (input, target) = match direction {
                        ExpandDirection::Outgoing => (relationship.source, relationship.target),
                        ExpandDirection::Incoming => (relationship.target, relationship.source),
                    };
                    if !planned.contains_key(&(input, target)) || !seen.insert((input, relationship.id)) {
                        continue;
                    }
                    if limit.is_some() || counted.insert((input, relationship.id)) {
                        relationship_rows = relationship_rows.saturating_add(1);
                        read.check_intermediate_rows("cypher_expand_relationship_rows", relationship_rows)?;
                    }
                    read_now.entry((input, target)).or_default().push(relationship);
                }
            }
            let mut unhydrated = BTreeSet::new();
            for key in planned.into_keys() {
                let mut relationships = read_now.remove(&key).unwrap_or_default();
                relationships.sort_by_key(|relationship| relationship.id);
                if !relationships.is_empty() && !targets.contains_key(&key.1) {
                    unhydrated.insert(key.1);
                }
                fetched.insert(key, relationships);
            }
            if !unhydrated.is_empty() {
                let unhydrated = unhydrated.into_iter().collect::<Vec<_>>();
                // Small hops keep normal cross-operator hydration reuse.
                // A multi-batch hop must not accumulate all of its discarded
                // targets in the query's identity map behind our batch cache.
                transient_hydration = transient_hydration
                    || ((limit.is_none() || (paged && wide_limit.is_none()))
                        && (after.is_some() || groups.values().map(Vec::len).sum::<usize>() > FILTERED_EXPAND_BATCH_TARGETS));
                let vertices = if transient_hydration {
                    read.hydrate_vertices_transient(&unhydrated).await?
                } else {
                    read.hydrate_vertices(&unhydrated).await?
                };
                for vertex in vertices {
                    targets.entry(vertex.id).or_insert(Some(vertex));
                }
                for id in unhydrated {
                    targets.entry(id).or_insert(None);
                }
            }
        }

        // Emit from the cursor until a target or an input is not read yet.
        while let Some(&input) = row_inputs.get(row_index) {
            let Some(input_groups) = groups.get(&input) else {
                break;
            };
            let Some(group) = input_groups.get(group_index) else {
                if paged && after.is_some() {
                    groups.remove(&input);
                    group_index = 0;
                    break;
                }
                row_index += 1;
                group_index = 0;
                continue;
            };
            let Some(relationships) = fetched.get(&(input, group.target)) else {
                break;
            };
            if let Some(Some(target)) = targets.get(&group.target) {
                for relationship in relationships {
                    read.checkpoint("cypher_expand_output_rows")?;
                    let Some(result) = expanded_row(&rows[row_index], spec, target, relationship) else {
                        continue;
                    };
                    if !residuals_hold(&result, residuals)? {
                        continue;
                    }
                    output.push(result);
                    read.check_intermediate_rows("cypher_expand_intermediate_rows", output.len())?;
                    if limit.is_some_and(|limit| output.len() >= limit) {
                        return Ok(Some(output));
                    }
                    if spec.one_row_per_target {
                        break;
                    }
                }
            }
            group_index += 1;
        }
        if limit.is_none() || paged {
            // The cursor has consumed this batch. Keeping these records would
            // eventually retain the entire high-degree neighbourhood even when
            // the predicate rejects every row. Repeated inputs may re-read the
            // same immutable records, preserving their multiplicity and order.
            // A paged hop has one input and never revisits a target, so it
            // releases them under a window too.
            fetched.clear();
            targets.clear();
            seen.clear();
        }
        if limit.is_some() {
            batch = batch.saturating_mul(2);
        }
    }
    Ok(Some(output))
}
