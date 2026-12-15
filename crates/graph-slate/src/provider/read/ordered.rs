use std::{cmp::Ordering, collections::HashMap, hash::Hash, ops::Bound};

use futures::{stream, Stream};
use hydradb_graph_provider::OrderedRelationshipScanRequest;
use hydradb_graph_types::semantic_cmp;

use super::*;

pub(super) fn scan(view: &SlateGraphReadView, request: OrderedRelationshipScanRequest) -> hydradb_graph_provider::Result<GraphBatchStream> {
    request.validate()?;
    crate::validate_component("relationship_type", &request.relationship_type).map_err(provider_backend_error)?;
    crate::validate_component("property", &request.property).map_err(provider_backend_error)?;
    if view.transaction.is_some() {
        return Err(GraphProviderError::UnsupportedCapability {
            capability: "ordered relationship scan in a mutation",
        });
    }
    let view = view.clone();
    let output = ordered_stream(view.clone(), request);
    Ok(GraphBatchStream::new(
        output,
        view.bounds(None),
        view.budget.clone(),
        view.cancellation.clone(),
        view.deadline,
    ))
}

struct IndexStream {
    iter: DbIterator,
    identified: bool,
    prefix_len: usize,
    head: Option<Entry>,
}

struct Entry {
    value: CypherValue,
    encoded: String,
    source: u64,
    destination: u64,
    relationship_id: Option<u64>,
}

impl Entry {
    fn cmp(&self, other: &Self) -> Ordering {
        semantic_cmp(&self.value, &other.value).then_with(|| (self.source, self.destination).cmp(&(other.source, other.destination)))
    }
}

impl IndexStream {
    async fn advance(&mut self, view: &SlateGraphReadView) -> hydradb_graph_provider::Result<()> {
        let Some(kv) = self.iter.next().await.map_err(provider_backend_error)? else {
            self.head = None;
            return Ok(());
        };
        view.check_work()?;
        tracing::trace!(target: "hydradb_query_work", "ordered relationship index entry read");
        view.budget.consume_retained_bytes((kv.key.len() + kv.value.len()) as u64)?;
        let suffix = std::str::from_utf8(&kv.key[self.prefix_len..]).map_err(|error| backend_error("ordered_relationship_index", error))?;
        let parts = suffix.split('/').collect::<Vec<_>>();
        if parts.len() != if self.identified { 4 } else { 3 } {
            return Err(backend_error("ordered_relationship_index", "invalid index key"));
        }
        let number = |text: &str| {
            text.parse::<u64>()
                .map_err(|error| backend_error("ordered_relationship_index", error))
        };
        self.head = Some(Entry {
            value: crate::property_to_cypher(&crate::decode_vertex_property_value_key(parts[0]).map_err(provider_backend_error)?),
            encoded: parts[0].to_owned(),
            source: number(parts[1])?,
            destination: number(parts[2])?,
            relationship_id: if self.identified { Some(number(parts[3])?) } else { None },
        });
        Ok(())
    }
}

struct State {
    view: SlateGraphReadView,
    request: OrderedRelationshipScanRequest,
    streams: Option<Vec<IndexStream>>,
    pending: Option<RelationshipRow>,
    segment_visibility: SegmentVisibilityCache,
}

fn ordered_stream(
    view: SlateGraphReadView,
    request: OrderedRelationshipScanRequest,
) -> impl Stream<Item = hydradb_graph_provider::Result<RecordBatch>> + Send {
    stream::try_unfold(
        State {
            view,
            request,
            streams: None,
            pending: None,
            segment_visibility: SegmentVisibilityCache::default(),
        },
        |mut state| async move {
            if state.streams.is_none() {
                state.streams = Some(open_streams(&state.view, &state.request).await?);
            }
            let mut rows = Vec::new();
            let mut bytes = BatchByteSizer::new(state.view.max_batch_bytes);
            let max_rows = state.view.max_batch_rows.clamp(1, 64) as usize;
            while rows.len() < max_rows {
                state.view.check()?;
                if let Some(row) = state.pending.take() {
                    if !bytes.try_add(estimated_relationship_row_bytes(&row)?, rows.is_empty()) {
                        state.pending = Some(row);
                        break;
                    }
                    rows.push(row);
                    continue;
                }
                let streams = state.streams.as_mut().expect("streams opened above");
                let best = streams
                    .iter()
                    .enumerate()
                    .filter_map(|(index, stream)| stream.head.as_ref().map(|head| (index, head)))
                    .min_by(|(_, left), (_, right)| {
                        let order = left.cmp(right);
                        if state.request.descending {
                            order.reverse()
                        } else {
                            order
                        }
                    })
                    .map(|(index, _)| index);
                let Some(best) = best else {
                    break;
                };
                let entry = streams[best].head.take().expect("selected head");
                let boundary = if state.request.descending {
                    semantic_cmp(&entry.value, &state.request.lower)
                } else {
                    semantic_cmp(&entry.value, &state.request.upper)
                };
                let inclusive = if state.request.descending {
                    state.request.lower_inclusive
                } else {
                    state.request.upper_inclusive
                };
                let past = if state.request.descending {
                    boundary.is_lt()
                } else {
                    boundary.is_gt()
                };
                if past || boundary.is_eq() && !inclusive {
                    streams.clear();
                    break;
                }
                streams[best].advance(&state.view).await?;
                if !accepts(&state.request, &entry.value) {
                    continue;
                }
                state.pending = resolve_entry(&state.view, &state.request, entry, &mut state.segment_visibility).await?;
            }
            if rows.is_empty() {
                return Ok(None);
            }
            let batch = relationship_batch(&rows).map_err(|error| backend_error("arrow", error))?;
            Ok(Some((batch, state)))
        },
    )
}

fn accepts(request: &OrderedRelationshipScanRequest, value: &CypherValue) -> bool {
    let lower = semantic_cmp(value, &request.lower);
    let upper = semantic_cmp(value, &request.upper);
    (lower.is_gt() || request.lower_inclusive && lower.is_eq()) && (upper.is_lt() || request.upper_inclusive && upper.is_eq())
}

async fn open_streams(
    view: &SlateGraphReadView,
    request: &OrderedRelationshipScanRequest,
) -> hydradb_graph_provider::Result<Vec<IndexStream>> {
    let streams: &[(char, Option<bool>)] = match &request.lower {
        CypherValue::Boolean(_) => &[('b', None)],
        CypherValue::String(_) => &[('s', None)],
        _ => &[('i', None), ('j', None), ('n', Some(false)), ('n', Some(true))],
    };
    let options = remote_scan_options().with_order(if request.descending {
        slatedb::IterationOrder::Descending
    } else {
        slatedb::IterationOrder::Ascending
    });
    let mut open = Vec::new();
    for identified in [false, true] {
        let root = if identified {
            keys::relationship_property_index_property_prefix(&view.cell_id, &request.relationship_type, &request.property)
        } else {
            keys::edge_property_index_property_prefix(&view.cell_id, &request.relationship_type, &request.property)
        };
        for &(tag, positive) in streams {
            let prefix = format!("{root}{tag}");
            let Some(range) = index_interval(request, tag, positive) else {
                continue;
            };
            let iter = view
                .snapshot
                .scan_prefix_with_options(prefix.as_bytes(), range, &options)
                .await
                .map_err(provider_backend_error)?;
            let mut stream = IndexStream {
                iter,
                identified,
                prefix_len: root.len(),
                head: None,
            };
            stream.advance(view).await?;
            open.push(stream);
        }
    }
    Ok(open)
}

type IndexInterval = (Bound<Vec<u8>>, Bound<Vec<u8>>);

fn index_interval(request: &OrderedRelationshipScanRequest, tag: char, positive: Option<bool>) -> Option<IndexInterval> {
    let boundary = |value: &crate::VertexPropertyValue, after: bool| {
        let encoded = crate::encode_vertex_property_value_key(value);
        // '/' starts the endpoint suffix. Its successor excludes every key
        // for this value while preserving longer string-value encodings.
        encoded.as_bytes()[1..]
            .iter()
            .copied()
            .chain([if after { b'0' } else { b'/' }])
            .collect::<Vec<_>>()
    };
    if tag == 's' {
        let (CypherValue::String(lower), CypherValue::String(upper)) = (&request.lower, &request.upper) else {
            return None;
        };
        if lower > upper || lower == upper && !(request.lower_inclusive && request.upper_inclusive) {
            return None;
        }
        return Some((
            Bound::Included(boundary(
                &crate::VertexPropertyValue::String(lower.clone()),
                !request.lower_inclusive,
            )),
            Bound::Excluded(boundary(
                &crate::VertexPropertyValue::String(upper.clone()),
                request.upper_inclusive,
            )),
        ));
    }
    let value = |ordinal: u128| match tag {
        'b' => crate::VertexPropertyValue::Bool(ordinal != 0),
        'i' => crate::VertexPropertyValue::Integer(ordinal as u64),
        'j' => crate::VertexPropertyValue::SignedInteger(((ordinal as u64) ^ (1_u64 << 63)) as i64),
        'n' => {
            let bits = ordinal as u64;
            let bits = if bits & (1_u64 << 63) == 0 { !bits } else { bits ^ (1_u64 << 63) };
            crate::VertexPropertyValue::Float(crate::QueryFloat(f64::from_bits(bits)))
        }
        _ => unreachable!("ordered scalar index tag"),
    };
    let float_ordinal = |value| {
        let encoded = crate::encode_vertex_property_value_key(&crate::VertexPropertyValue::Float(crate::QueryFloat(value)));
        u64::from_str_radix(&encoded[1..], 16).expect("float index encoding") as u128
    };
    let (start, end) = match (tag, positive) {
        ('b', _) => (0, 2),
        ('n', Some(true)) => (float_ordinal(0.0), float_ordinal(f64::MAX) + 1),
        ('n', Some(false)) => (float_ordinal(-f64::MAX), float_ordinal(-0.0) + 1),
        ('i' | 'j', _) => (0, 1_u128 << 64),
        _ => return None,
    };
    // Search each representation with the same numeric comparator used by
    // predicates. Casting a float bound to an integer can lose boundary rows.
    let first = partition_point(start, end, |ordinal| {
        let order = semantic_cmp(&crate::property_to_cypher(&value(ordinal)), &request.lower);
        order.is_lt() || order.is_eq() && !request.lower_inclusive
    });
    let after = partition_point(first, end, |ordinal| {
        let order = semantic_cmp(&crate::property_to_cypher(&value(ordinal)), &request.upper);
        order.is_lt() || order.is_eq() && request.upper_inclusive
    });
    (first < after).then(|| {
        (
            Bound::Included(boundary(&value(first), false)),
            Bound::Excluded(boundary(&value(after - 1), true)),
        )
    })
}

fn partition_point(mut start: u128, mut end: u128, before: impl Fn(u128) -> bool) -> u128 {
    while start < end {
        let middle = start + (end - start) / 2;
        if before(middle) {
            start = middle + 1;
        } else {
            end = middle;
        }
    }
    start
}

async fn resolve_entry(
    view: &SlateGraphReadView,
    request: &OrderedRelationshipScanRequest,
    entry: Entry,
    segment_visibility: &mut SegmentVisibilityCache,
) -> hydradb_graph_provider::Result<Option<RelationshipRow>> {
    if !segment_visibility
        .edge_exists(view, &request.relationship_type, entry.source, entry.destination)
        .await?
    {
        return Ok(None);
    }
    let metadata = if let Some(id) = entry.relationship_id {
        let key = keys::relationship(&view.cell_id, &request.relationship_type, entry.source, entry.destination, id);
        let Some(bytes) = view.get(key.as_bytes()).await? else {
            return Ok(None);
        };
        view.check_work()?;
        view.budget.consume_retained_bytes(bytes.len() as u64)?;
        decode_relationship_record(&key, &bytes).map_err(provider_backend_error)?.metadata
    } else {
        // Any identified relationship shadows the structural relationship for
        // this pair, including records with no value for the indexed property.
        view.check_work()?;
        let prefix = keys::relationship_edge_prefix(&view.cell_id, &request.relationship_type, entry.source, entry.destination);
        if view
            .scan_prefix(prefix.as_bytes())
            .await?
            .next()
            .await
            .map_err(provider_backend_error)?
            .is_some()
        {
            return Ok(None);
        }
        let key = keys::edge_metadata(&view.cell_id, &request.relationship_type, entry.source, entry.destination);
        let Some(bytes) = view.get(key.as_bytes()).await? else {
            return Ok(None);
        };
        view.check_work()?;
        view.budget.consume_retained_bytes(bytes.len() as u64)?;
        decode_edge_metadata(&key, &bytes).map_err(provider_backend_error)?
    };
    if metadata
        .properties
        .get(request.property.as_ref())
        .is_none_or(|value| !value.is_scalar_indexable() || crate::encode_vertex_property_value_key(value) != entry.encoded)
    {
        return Ok(None);
    }

    view.budget
        .consume_retained_bytes(retained_row_bytes(&request.relationship_type, &metadata.properties))?;
    Ok(Some(RelationshipRow {
        source: entry.source,
        destination: entry.destination,
        relationship_type: request.relationship_type.to_string(),
        relationship_id: entry.relationship_id,
        properties: metadata
            .properties
            .into_iter()
            .map(|(key, value)| (key, crate::property_to_cypher(&value)))
            .collect(),
    }))
}

fn retained_row_bytes(relationship_type: &str, properties: &BTreeMap<String, VertexPropertyValue>) -> u64 {
    // Allow for the batch row vector, the B-tree's node headers, spare slots,
    // and the first node for small maps. Lists widen to Vec<CypherValue>.
    let row_bytes = (size_of::<RelationshipRow>() * 4).saturating_add(relationship_type.len());
    let node_slot = size_of::<(String, CypherValue)>() + 2 * size_of::<usize>();
    let property_slots = properties.len().saturating_mul(3).saturating_add(12);
    let bytes = row_bytes.saturating_add(node_slot.saturating_mul(property_slots));
    properties.iter().fold(bytes, |total, (key, value)| {
        let list_bytes = match value {
            VertexPropertyValue::List(list) => list.len().saturating_mul(size_of::<CypherValue>()),
            _ => 0,
        };
        total
            .saturating_add(key.len())
            .saturating_add(value.estimated_heap_bytes())
            .saturating_add(list_bytes)
    }) as u64
}

enum SegmentVisibility {
    Sequence(crate::StorageSequence),
    Visible(bool),
}

type SegmentMembership = HashMap<u64, SegmentVisibility>;

/// Each ordered stream has one snapshot and relationship type. Store the
/// newest segment sequence per destination, then memoize the result of its
/// tombstone check when an index entry actually asks for that destination.
#[derive(Default)]
struct SegmentVisibilityCache(HashMap<u64, SegmentMembership>);

impl SegmentVisibilityCache {
    async fn edge_exists(
        &mut self,
        view: &SlateGraphReadView,
        relationship_type: &str,
        source: u64,
        destination: u64,
    ) -> hydradb_graph_provider::Result<bool> {
        view.check_work()?;
        if let Some(SegmentVisibility::Visible(visible)) = self.0.get(&source).and_then(|members| members.get(&destination)) {
            return Ok(*visible);
        }
        let key = keys::out_edge(&view.cell_id, relationship_type, source, destination);
        if let Some(bytes) = view.get(key.as_bytes()).await? {
            decode_edge_record(&key, &bytes).map_err(provider_backend_error)?;
            return Ok(true);
        }
        if !self.0.contains_key(&source) {
            reserve_cache_entry(view, &mut self.0)?;
            let membership = load_segment_membership(view, relationship_type, source).await?;
            self.0.insert(source, membership);
        }
        let Some(visibility) = self.0.get_mut(&source).and_then(|members| members.get_mut(&destination)) else {
            return Ok(false);
        };
        match *visibility {
            SegmentVisibility::Visible(visible) => Ok(visible),
            SegmentVisibility::Sequence(sequence) => {
                view.check_work()?;
                let key = keys::out_segment_tombstone(&view.cell_id, relationship_type, source, destination);
                let tombstone = view
                    .get(key.as_bytes())
                    .await?
                    .map(|bytes| decode_u64(&key, &bytes).map_err(provider_backend_error))
                    .transpose()?;
                let visible = crate::segment_edge_visible(sequence, tombstone);
                *visibility = SegmentVisibility::Visible(visible);
                Ok(visible)
            }
        }
    }
}

async fn load_segment_membership(
    view: &SlateGraphReadView,
    relationship_type: &str,
    source: u64,
) -> hydradb_graph_provider::Result<SegmentMembership> {
    let prefix = keys::out_segment_src_prefix(&view.cell_id, relationship_type, source);
    let mut segments = view.scan_prefix(prefix.as_bytes()).await?;
    let mut membership = SegmentMembership::new();
    while let Some(kv) = segments.next().await.map_err(provider_backend_error)? {
        view.check_work()?;
        // The decoded destinations and key components can co-exist with the
        // encoded record while this segment populates the lookup.
        view.budget
            .consume_retained_bytes(kv.key.len().saturating_add(kv.value.len()).saturating_mul(2) as u64)?;
        let key = std::str::from_utf8(&kv.key).map_err(|error| backend_error("segment_key", error))?;
        let segment = crate::decode_out_edge_segment(key, &kv.value).map_err(provider_backend_error)?;
        for destination in segment.destinations {
            view.check_work()?;
            if let Some(SegmentVisibility::Sequence(sequence)) = membership.get_mut(&destination) {
                *sequence = (*sequence).max(segment.storage_sequence);
            } else {
                reserve_cache_entry(view, &mut membership)?;
                membership.insert(destination, SegmentVisibility::Sequence(segment.storage_sequence));
            }
        }
    }
    Ok(membership)
}

fn reserve_cache_entry<K: Eq + Hash, V>(view: &SlateGraphReadView, map: &mut HashMap<K, V>) -> hydradb_graph_provider::Result<()> {
    // Allow for spare buckets, control bytes and growth of the hash table.
    view.budget.consume_retained_bytes((4 * (size_of::<(K, V)>() + 8)) as u64)?;
    map.try_reserve(1)
        .map_err(|error| backend_error("ordered_segment_visibility", error))
}
