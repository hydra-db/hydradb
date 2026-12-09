//! The paged executor's single-hop fast path returns the rows the unpaged
//! executor returns.

use hydradb::{
    EdgeMetadata, EdgeMutation, GraphShard, QueryColumn, QueryContext, QueryResultPage, QueryRow, QueryValue, RelationshipMutation,
};
use slatedb::object_store::memory::InMemory;
use std::sync::Arc;

async fn open_shard(path: &str) -> GraphShard {
    GraphShard::open_standalone_writer(path, Arc::new(InMemory::new()))
        .await
        .expect("open shard")
}

fn edge(cell_id: &str, edge_type: &str, src: u64, dst: u64, idempotency_key: &str) -> EdgeMutation {
    EdgeMutation {
        cell_id: cell_id.to_string(),
        edge_type: edge_type.to_string(),
        src,
        dst,
        idempotency_key: idempotency_key.to_string(),
    }
}

#[tokio::test]
async fn cypher_rows_page_distinct_deduplicates_without_order_by() {
    let shard = open_shard("graph/cypher-row-page-distinct").await;

    for (idx, dst) in [10, 11, 12].into_iter().enumerate() {
        shard
            .write_edge(edge("reddit-home", "FOLLOWS", 1, dst, &format!("cypher-row-page-distinct-{idx}")))
            .await
            .unwrap();
    }

    let page = shard
        .execute_cypher_rows_page(
            QueryContext::new("reddit-home", "cypher-row-page-distinct-read"),
            "MATCH (u {id: 1})-[:FOLLOWS]->(v) RETURN DISTINCT u.id AS src",
            None,
            10,
        )
        .await
        .unwrap();
    assert_eq!(
        page,
        QueryResultPage::new(
            vec![QueryColumn::new("src")],
            vec![QueryRow::new(vec![QueryValue::VertexId(1)])],
            None,
        )
    );
}

#[tokio::test]
async fn cypher_rows_page_without_order_by_keeps_parallel_relationships() {
    let shard = open_shard("graph/cypher-row-page-parallel").await;

    for (idx, dst) in [2, 4].into_iter().enumerate() {
        shard
            .write_edge(edge("cell-a", "CHAIN", 1, dst, &format!("row-page-parallel-{idx}")))
            .await
            .unwrap();
    }
    shard
        .import_relationships_batch(
            "cell-a",
            "CHAIN",
            [100, 101].map(|relationship_id| RelationshipMutation {
                cell_id: "cell-a".to_string(),
                edge_type: "CHAIN".to_string(),
                src: 1,
                dst: 3,
                relationship_id,
                metadata: EdgeMetadata::default(),
            }),
            "row-page-parallel-relationships",
        )
        .await
        .unwrap();

    let query = "MATCH (u {id: 1})-[:CHAIN]->(v) RETURN v.id";
    let unpaged = shard
        .execute_cypher_rows(QueryContext::new("cell-a", "row-page-parallel-all"), query)
        .await
        .unwrap();
    let paged = shard
        .execute_cypher_rows_page(QueryContext::new("cell-a", "row-page-parallel-page"), query, None, 10)
        .await
        .unwrap();
    let mut unpaged_rows = unpaged.rows;
    let mut paged_rows = paged.rows;
    unpaged_rows.sort_by_key(|row| format!("{:?}", row.values));
    paged_rows.sort_by_key(|row| format!("{:?}", row.values));
    assert_eq!(paged_rows, unpaged_rows);
    assert_eq!(paged_rows.len(), 4);
    assert!(paged.next_cursor.is_none());
}
