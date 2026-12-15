//! Publish the BYOG scopes used by the DataFusion RustFS smoke test.

use std::error::Error;
use std::sync::Arc;

use futures::TryStreamExt;
use hydradb::{
    graph_scope_for_database, new_slate_graph_provider, object_store_from_env, DatabaseName, EdgeMetadata, EdgeMutation, GraphId,
    GraphIndexPolicy, GraphOpenOptions, GraphScope, GraphShard, NamespacePath, ObjectStoreGraphScopeDirectory, OfflineGraphImageEncoder,
    OfflineImageRow, QueryFloat, RelationshipMutation, VertexMetadata, VertexPropertyList, VertexPropertyValue,
};
use hydradb_graph_provider::{
    BudgetLimits, CancellationToken, GraphBatchStream, GraphProvider, GraphProviderError, GraphScope as ProviderScope, PageOrder,
    PageRequest, PropertyProjection, ReadOperation, ReadRequest, ReadRequirements, RelationshipDirection, RelationshipScanSpec,
};
use slatedb::object_store::ObjectStore;
use slatedb::{OfflineImageBuilder, OfflineImageOptions};

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let mut arguments = std::env::args().skip(1);
    let database = DatabaseName::parse(&arguments.next().ok_or("expected the scoped test database name")?)?;
    let ordered_database = DatabaseName::parse(&arguments.next().ok_or("expected the scoped ordered-read database name")?)?;
    let root = GraphScope::new(NamespacePath::parse("smoke")?, GraphId::new("default")?);
    let default_database = DatabaseName::parse("default")?;
    let scope = graph_scope_for_database(&default_database, &root, &database)?;
    let ordered_scope = graph_scope_for_database(&default_database, &root, &ordered_database)?;
    let base_path = "data";
    let cell = "cell-0";
    let path = format!("{}/{cell}", scope.scoped_store_path(base_path));
    let store = object_store_from_env(None)?;
    let mut encoder = OfflineGraphImageEncoder::new(cell, true)?;
    let mut rows = vec![OfflineGraphImageEncoder::byog_id_semantics_row()];
    for (internal, label, id, property) in [
        (
            101,
            "Task",
            102,
            Some(("status", VertexPropertyValue::String("internal id collision".into()))),
        ),
        (110, "Task", 101, Some(("status", VertexPropertyValue::String("before".into())))),
        (
            120,
            "Other",
            101,
            Some(("status", VertexPropertyValue::String("label collision".into()))),
        ),
        (301, "Person", 302, Some(("active", VertexPropertyValue::Bool(false)))),
        (310, "Person", 301, Some(("active", VertexPropertyValue::Bool(false)))),
        (320, "Other", 301, Some(("active", VertexPropertyValue::Bool(false)))),
        (330, "Person", 1, Some(("score", VertexPropertyValue::Integer(6)))),
        (334, "Person", 4, Some(("score", VertexPropertyValue::Float(QueryFloat(9.5))))),
        (410, "Company", 401, None),
        (610, "RollbackDoc", 601, Some(("value", VertexPropertyValue::Integer(99)))),
    ] {
        let mut metadata = VertexMetadata::default()
            .with_label(label)
            .with_property("id", VertexPropertyValue::Integer(id));
        if let Some((key, value)) = property {
            metadata.properties.insert(key.into(), value);
        }
        if label == "Person" && matches!(id, 1 | 4) {
            metadata
                .properties
                .insert("nan_score".into(), VertexPropertyValue::Float(QueryFloat(f64::NAN)));
        }
        rows.extend(encoder.vertex_rows(internal, &metadata)?);
    }
    for (relationship_id, src, dst) in [(11, 330, 334), (12, 330, 334), (13, 330, 330)] {
        rows.extend(encoder.relationship_rows_preserving_properties(&RelationshipMutation {
            cell_id: cell.into(),
            edge_type: "FOLLOWS".into(),
            src,
            dst,
            relationship_id,
            metadata: EdgeMetadata::default(),
        })?);
    }
    rows.extend(encoder.finish_rows());
    write_image(path.as_str(), Arc::clone(&store), rows).await?;

    let shard = Arc::new(GraphShard::open_standalone_writer(path, Arc::clone(&store)).await?);
    shard.seal_offline_image(cell).await?;
    for edge_type in ["FOLLOWS-", "KNOWS"] {
        shard
            .write_edge(EdgeMutation {
                cell_id: cell.into(),
                edge_type: edge_type.into(),
                src: 330,
                dst: 334,
                idempotency_key: format!("rustfs-fixture-structural-edge-{edge_type}"),
            })
            .await?;
    }
    let updated = shard
        .set_edge_metadata(
            cell,
            "KNOWS",
            330,
            334,
            EdgeMetadata::default()
                .with_property("w", VertexPropertyValue::Integer(4))
                .with_property("note", VertexPropertyValue::String("existing".into())),
        )
        .await?;
    assert!(updated);
    verify_relationship_scan(Arc::clone(&shard), cell).await?;
    shard.close().await?;
    // Keep the large ordered-read fixture out of the restart checks' whole-graph delete.
    let ordered_path = format!("{}/{cell}", ordered_scope.scoped_store_path(base_path));
    seed_ordered_reads(&ordered_path, Arc::clone(&store), cell).await?;
    verify_segmented_scan(Arc::clone(&store), cell).await?;
    let directory = ObjectStoreGraphScopeDirectory::new(base_path, root.namespace, root.graph_id, store);
    directory.register(&scope).await?;
    directory.register(&ordered_scope).await?;
    Ok(())
}

async fn write_image(path: &str, store: Arc<dyn ObjectStore>, mut rows: Vec<OfflineImageRow>) -> Result<(), Box<dyn Error>> {
    rows.sort_by(|left, right| left.key.cmp(&right.key));
    let mut image = OfflineImageBuilder::create(path, store, OfflineImageOptions::default()).await?;
    for row in rows {
        image.add(row.key, row.value).await?;
    }
    image.finish().await?;
    Ok(())
}

async fn seed_ordered_reads(path: &str, store: Arc<dyn ObjectStore>, cell: &str) -> Result<(), Box<dyn Error>> {
    let encoder = OfflineGraphImageEncoder::new(cell, true)?;
    let mut rows = vec![OfflineGraphImageEncoder::byog_id_semantics_row()];
    for id in std::iter::once(900).chain(1000..3049) {
        let label = if id == 900 { "ReadSource" } else { "ReadTarget" };
        let metadata = VertexMetadata::default().with_label(label);
        rows.extend(encoder.vertex_rows(id, &metadata)?);
    }
    rows.extend(encoder.finish_rows());
    write_image(path, Arc::clone(&store), rows).await?;
    let shard = GraphShard::open_standalone_writer(path, store).await?;
    shard.seal_offline_image(cell).await?;
    // Keep the equal-score run longer than a DataFusion output batch.
    let linked = [(1000, 101, 1), (1001, 102, 2), (1002, 130, 30), (1002, 110, 10), (1003, 140, 0)]
        .into_iter()
        .chain((1004..3049).map(|dst| (dst, dst + 1000, dst)))
        .map(|(dst, relationship_id, seq)| {
            use VertexPropertyValue as Value;
            let score = match seq {
                3042 => None,
                3043 => Some(Value::SignedInteger(-1)),
                3044 => Some(Value::Integer(8)),
                3045 => Some(Value::Float(QueryFloat(8.5))),
                3046 => Some(Value::String("9".into())),
                3047 => Some(Value::Date(20_000)),
                3048 => Some(Value::List(VertexPropertyList::Bool(vec![true]))),
                _ => Some(Value::Integer(7)),
            };
            let mut metadata = EdgeMetadata::default().with_property("seq", Value::Integer(seq));
            if let Some(score) = score {
                metadata.properties.insert("score".into(), score);
            }
            RelationshipMutation {
                cell_id: cell.into(),
                edge_type: "LINKED".into(),
                src: 900,
                dst,
                relationship_id,
                metadata,
            }
        })
        .collect::<Vec<_>>();
    shard
        .import_relationships_batch(cell, "LINKED", linked, "rustfs-fixture-topk")
        .await?;
    // The identified relationship on this pair has no score. Its structural
    // metadata must not introduce a result into the bounded ordered scan.
    assert!(
        shard
            .set_edge_metadata(
                cell,
                "LINKED",
                900,
                3042,
                EdgeMetadata::default().with_property("score", VertexPropertyValue::Integer(1)),
            )
            .await?
    );
    shard.close().await?;
    Ok(())
}

async fn relationship_scan(
    shard: Arc<GraphShard>,
    cell: &str,
    max_work_units: u64,
    include_structural: bool,
) -> Result<GraphBatchStream, Box<dyn Error>> {
    let provider = new_slate_graph_provider(shard)?;
    let view = provider
        .open_read(ReadRequest {
            scope: ProviderScope::new("smoke", cell)?,
            causal_lower_bound: None,
            deadline: None,
            cancellation: CancellationToken::new(),
            budget: BudgetLimits::new(2, 65_536, 16, 1_048_576, 16, max_work_units)?,
            max_io_concurrency: 2,
            requirements: ReadRequirements::default().require(ReadOperation::RelationshipScan),
        })
        .await?;
    Ok(view.scan_relationships(RelationshipScanSpec {
        relationship_types: Vec::new(),
        include_structural,
        direction: RelationshipDirection::Outgoing,
        source_node_id: None,
        destination_node_id: None,
        projection: PropertyProjection::none(),
        predicates: Vec::new(),
        page: PageRequest::new(16, PageOrder::Unordered, None)?,
    })?)
}

async fn verify_relationship_scan(shard: Arc<GraphShard>, cell: &str) -> Result<(), Box<dyn Error>> {
    // Four outbound adjacencies plus three identified relationship records.
    let expected_work_units = 7;
    let mut stream = relationship_scan(shard, cell, expected_work_units, true).await?;
    let mut rows = 0;
    while let Some(batch) = stream.try_next().await? {
        rows += batch.num_rows();
    }
    let actual_work_units = stream.budget_snapshot().work_units;
    assert_eq!(rows, 5);
    assert_eq!(actual_work_units, expected_work_units);
    println!("Relationship scan read {rows} relationships in {actual_work_units} work units");
    Ok(())
}

async fn verify_segmented_scan(store: Arc<dyn ObjectStore>, cell: &str) -> Result<(), Box<dyn Error>> {
    let shard = Arc::new(
        GraphShard::open_standalone_writer_with_options(
            "data/segmented-rustfs-fixture",
            store,
            GraphOpenOptions {
                index_policy: GraphIndexPolicy::OutboundOnly,
                ..GraphOpenOptions::default()
            },
        )
        .await?,
    );
    shard
        .bulk_append_out_adjacency_segment_trusted(cell, "SEG", 1, [2], "rustfs-fixture-segment")
        .await?;
    let mut all = relationship_scan(Arc::clone(&shard), cell, 16, true).await?;
    let error = all.try_next().await.unwrap_err();
    assert!(matches!(
        error,
        GraphProviderError::UnsupportedCapability {
            capability: "relationship reads over segmented outbound adjacency"
        }
    ));
    drop(all);
    let mut identified = relationship_scan(Arc::clone(&shard), cell, 16, false).await?;
    assert!(identified.try_next().await?.is_none());
    drop(identified);
    shard.close().await?;
    println!("Segmented scan refused structural reads and retained identified-only behavior");
    Ok(())
}
