//! The paged executor's single-hop fast path returns the rows the unpaged
//! executor returns.

use hydradb::{
    EdgeMetadata, EdgeMutation, GraphLimits, GraphOpenOptions, GraphShard, QueryColumn, QueryContext, QueryResultPage, QueryRow,
    QueryValue, RelationshipMutation,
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

/// A page reads only its own window of the source's relationships, so a
/// source whose degree is above `max_query_intermediate_rows` still pages
/// through every row.
#[tokio::test]
async fn cypher_rows_page_reads_past_the_intermediate_row_limit() {
    let options = GraphOpenOptions {
        limits: GraphLimits {
            max_query_intermediate_rows: 3,
            ..Default::default()
        },
        ..Default::default()
    };
    let shard = GraphShard::open_standalone_writer_with_options("graph/cypher-row-page-high-degree", Arc::new(InMemory::new()), options)
        .await
        .expect("open shard");

    for (idx, dst) in [9, 2].into_iter().enumerate() {
        shard
            .write_edge(edge("cell-a", "CHAIN", 1, dst, &format!("row-page-high-degree-{idx}")))
            .await
            .unwrap();
    }
    let relationship_dsts = [11, 7, 3, 7, 5, 3, 7];
    shard
        .import_relationships_batch(
            "cell-a",
            "CHAIN",
            relationship_dsts.into_iter().enumerate().map(|(idx, dst)| RelationshipMutation {
                cell_id: "cell-a".to_string(),
                edge_type: "CHAIN".to_string(),
                src: 1,
                dst,
                relationship_id: 100 + idx as u64,
                metadata: EdgeMetadata::default(),
            }),
            "row-page-high-degree-relationships",
        )
        .await
        .unwrap();

    let query = "MATCH (u {id: 1})-[:CHAIN]->(v) RETURN v.id";
    let mut dsts = Vec::new();
    let mut cursor = None;
    let mut pages = 0;
    loop {
        let page = shard
            .execute_cypher_rows_page(
                QueryContext::new("cell-a", format!("row-page-high-degree-{pages}")),
                query,
                cursor,
                2,
            )
            .await
            .unwrap_or_else(|error| panic!("{query}: page {pages} failed: {error}"));
        pages += 1;
        assert!(page.rows.len() <= 2, "{query}: {page:?}");
        dsts.extend(page.rows.into_iter().flat_map(|row| row.values));
        cursor = page.next_cursor;
        if cursor.is_none() {
            break;
        }
    }
    assert_eq!(dsts, [2, 3, 3, 5, 7, 7, 7, 9, 11].map(QueryValue::VertexId), "{query}");
    assert_eq!(pages, 5, "{query}");
}
