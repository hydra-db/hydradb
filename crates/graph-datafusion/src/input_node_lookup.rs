//! Resolve property keys from an input batch, retaining their original row ordinals.
use std::sync::Arc;

use datafusion::{
    arrow::{
        array::UInt64Array,
        datatypes::{DataType, Field, Schema},
        record_batch::RecordBatch,
    },
    common::{DataFusionError, Result},
};
use futures::{stream, stream::BoxStream, StreamExt, TryStreamExt};
use hydradb_graph_provider::{
    GraphReadView, IndexSeekKey, Predicate, PredicateAcceptance, PropertyProjection, ScanRequest, ScanSource, SeekSpec,
};
use hydradb_graph_types::CypherValue;

use crate::context::provider_error;

type LookupStream = BoxStream<'static, Result<RecordBatch>>;

fn indexed(key: &IndexSeekKey) -> bool {
    matches!(
        key.values.as_slice(),
        [CypherValue::Boolean(_) | CypherValue::Integer(_) | CypherValue::Float(_) | CypherValue::String(_)]
    )
}

pub(crate) fn seek_input_nodes(view: Arc<dyn GraphReadView>, mut spec: SeekSpec) -> LookupStream {
    let mut keys = std::mem::take(&mut spec.keys).into_iter().peekable();
    let requests = std::iter::from_fn(move || {
        let key = keys.next()?;
        if indexed(&key) {
            // One provider call per run of scalar keys preserves order in mixed batches.
            let mut batch = vec![key];
            while let Some(key) = keys.next_if(indexed) {
                batch.push(key);
            }
            let seek = SeekSpec {
                keys: batch,
                ..spec.clone()
            };
            return Some(view.seek(seek).map(|stream| stream.map_err(provider_error).boxed()));
        }

        // Preserve comparison semantics for values without a native property index.
        let ordinal = key.input_ordinal;
        let value = key.values.into_iter().next().expect("single-property lookup");
        let scan = ScanRequest {
            source: ScanSource::Nodes {
                labels: (!spec.index.token.is_empty())
                    .then(|| spec.index.token.clone())
                    .into_iter()
                    .collect(),
            },
            predicates: vec![Predicate::PropertyEquals {
                key: Arc::clone(&spec.index.properties[0]),
                value,
            }],
            projection: PropertyProjection::none(),
            fetch: None,
            order: vec![],
        };
        let page = spec.page.clone();
        let view = Arc::clone(&view);
        Some(Ok(stream::once(async move {
            let prepared = view.prepare_scan(scan).await.map_err(provider_error)?;
            if prepared.acceptance().predicates() != [PredicateAcceptance::Exact] {
                return Err(DataFusionError::Execution(
                    "provider cannot apply exact node property equality".into(),
                ));
            }
            let batches = prepared.execute(page).map_err(provider_error)?;
            Ok(batches.map(move |result| prepend_ordinal(result.map_err(provider_error)?, ordinal)))
        })
        .try_flatten()
        .boxed()))
    });
    stream::iter(requests).map_err(provider_error).try_flatten().boxed()
}

fn prepend_ordinal(batch: RecordBatch, ordinal: u64) -> Result<RecordBatch> {
    let schema = batch.schema();
    let mut fields = schema.fields().to_vec();
    fields.insert(0, Arc::new(Field::new("input_ordinal", DataType::UInt64, false)));
    let mut columns = batch.columns().to_vec();
    columns.insert(0, Arc::new(UInt64Array::from(vec![ordinal; batch.num_rows()])));
    Ok(RecordBatch::try_new(
        Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone())),
        columns,
    )?)
}
