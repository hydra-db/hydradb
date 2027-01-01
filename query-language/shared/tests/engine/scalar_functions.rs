//! Scalar functions: calls that read one row and return one value.
//!
//! The parity matrix's `compat_*` function rows pin the same answers on a real
//! shard and hold them to Neo4j. These tests pin the semantics underneath:
//! null handling, composition, and that a scalar call never makes a projection
//! group the way an aggregate does.

mod common;

use common::compat::{columns, refusal, run, table};
use hydradb_cypher_engine::{QueryValue, ScalarValue};

#[tokio::test]
async fn movies_head_preserves_the_first_value_and_null_semantics() {
    let result = run("RETURN HEAD([1, 2]), head([null, 2]), head([]), head(null), head([[1], [2]])").await;
    assert_eq!(table(&result), rows![["1", "null", "null", "null", "[1]"]]);
    for query in ["RETURN head(1)", "RETURN head('abc')", "RETURN head()", "RETURN head([1], [2])"] {
        assert!(!refusal(query).await.is_empty());
    }
}

#[tokio::test]
async fn movies_case_insensitive_search_predicates() {
    let result = run("MATCH (i:Item) WHERE toLower(i.name) CONTAINS toLower('APP') RETURN i.name ORDER BY i.name").await;
    assert_eq!(table(&result), rows![["\"apple\""], ["\"apple\""]]);
    let result = run("MATCH (i:Item) WHERE toUpper(i.name) STARTS WITH 'APP' RETURN i.name ORDER BY i.name").await;
    assert_eq!(table(&result), rows![["\"apple\""], ["\"apple\""]]);
    assert_eq!(
        table(&run("RETURN coalesce(null, 7, 1 / 0), toLower(null), toUpper(null)").await),
        rows![["7", "null", "null"]]
    );
}

#[tokio::test]
async fn coalesce_returns_the_first_argument_that_is_not_null() {
    let result = run("MATCH (i:Item) RETURN coalesce(i.name, 'unnamed') AS name ORDER BY name ASC").await;
    assert_eq!(columns(&result), ["name"]);
    assert_eq!(
        table(&result),
        rows![
            ["\"Durian\""],
            ["\"apple\""],
            ["\"apple\""],
            ["\"banana\""],
            ["\"carrot\""],
            ["\"unnamed\""]
        ]
    );
}

#[tokio::test]
async fn coalesce_of_nothing_but_nulls_is_null() {
    let result = run("MATCH (i:Item {name: 'Durian'}) RETURN coalesce(i.score, i.missing, null) AS value").await;
    assert_eq!(table(&result), rows![["null"]]);
}

#[tokio::test]
async fn coalesce_skips_any_number_of_nulls() {
    let result = run("MATCH (i:Item {name: 'Durian'}) RETURN coalesce(null, i.score, i.kind, 'x') AS value").await;
    assert_eq!(table(&result), rows![["\"fruit\""]]);
}

#[tokio::test]
async fn a_scalar_call_does_not_group_the_projection() {
    // Six items, six rows: an aggregate here would have collapsed them.
    let result = run("MATCH (i:Item) RETURN coalesce(i.score, -1) AS score ORDER BY score ASC").await;
    assert_eq!(table(&result), rows![["-1"], ["0"], ["1"], ["2"], ["3"], ["5"]]);
}

#[tokio::test]
async fn coalesce_filters_in_where() {
    let result = run("MATCH (i:Item) WHERE coalesce(i.name, '') = '' RETURN i.score AS score").await;
    assert_eq!(table(&result), rows![["5"]]);
}

#[tokio::test]
async fn coalesce_wraps_an_aggregate_and_groups_by_its_keys() {
    let result = run("MATCH (i:Item) RETURN i.kind AS kind, coalesce(sum(i.score), 0) AS total, count(*) AS n ORDER BY kind ASC").await;
    assert_eq!(table(&result), rows![["\"fruit\"", "4", "4"], ["\"veg\"", "7", "2"]]);
}

#[tokio::test]
async fn coalesce_over_an_empty_group_still_answers() {
    let result = run("MATCH (i:Item) WHERE i.score > 100 RETURN coalesce(null, 7) AS fallback, count(*) AS n").await;
    assert_eq!(table(&result), rows![["7", "0"]]);
}

#[tokio::test]
async fn coalesce_reads_a_with_projected_value() {
    let result = run("MATCH (i:Item) WITH i.name AS name RETURN coalesce(name, 'zz') AS name ORDER BY name ASC").await;
    assert_eq!(table(&result).len(), 6);
    assert_eq!(table(&result)[5], ["\"zz\""]);
}

#[tokio::test]
async fn function_names_are_case_insensitive() {
    let result = run("MATCH (i:Item {name: 'banana'}) RETURN COALESCE(i.missing, i.score) AS score").await;
    assert_eq!(table(&result), rows![["1"]]);
}

#[tokio::test]
async fn coalesce_needs_an_argument() {
    assert!(refusal("MATCH (i:Item) RETURN coalesce() AS x")
        .await
        .contains("does not take 0 arguments"));
}

#[tokio::test]
async fn distinct_is_refused_outside_an_aggregate() {
    assert!(refusal("MATCH (i:Item) RETURN coalesce(DISTINCT i.name) AS x")
        .await
        .contains("DISTINCT is only valid in an aggregate"));
}

#[tokio::test]
async fn an_unknown_function_is_still_refused_by_name() {
    assert!(refusal("MATCH (i:Item) RETURN frobnicate(i.name) AS x")
        .await
        .contains("function frobnicate is not supported"));
}

#[tokio::test]
async fn coalesce_preserves_a_collected_list() {
    let result = run("MATCH (i:Item) RETURN coalesce(collect(i.name), 'fallback') AS names").await;
    let hydradb_cypher_engine::QueryValue::List(names) = &result.rows[0].values[0] else {
        panic!("expected the collected list");
    };
    assert_eq!(names.len(), 5);
}

#[tokio::test]
async fn coalesce_preserves_an_empty_collection() {
    let result = run("MATCH (i:Missing) RETURN coalesce(collect(i.name), 'fallback') AS names").await;
    assert_eq!(table(&result), rows![["[]"]]);
}

#[tokio::test]
async fn grouped_coalesce_counts_have_the_same_type_as_integer_fallbacks() {
    for (label, count) in [("Item", 6_u64), ("Missing", 0)] {
        let query =
            format!("MATCH (i:{label}) RETURN count(*) AS raw, coalesce(count(*), 0) AS counted, coalesce({count}, count(*)) AS literal");
        let result = run(&query).await;
        assert_eq!(
            result.rows[0].values,
            vec![
                QueryValue::Count(count),
                QueryValue::Scalar(ScalarValue::Integer(i128::from(count))),
                QueryValue::Scalar(ScalarValue::Integer(i128::from(count))),
            ]
        );
    }
}

#[tokio::test]
async fn grouped_coalesce_sorts_count_and_property_branches_numerically() {
    for (direction, expected) in [("ASC", [0, 1, 1, 2, 3, 5]), ("DESC", [5, 3, 2, 1, 1, 0])] {
        let query = format!("MATCH (i:Item) RETURN coalesce(i.score, count(*)) AS value ORDER BY value {direction}");
        let result = run(&query).await;
        assert_eq!(
            result.rows.iter().map(|row| row.values.clone()).collect::<Vec<_>>(),
            expected
                .into_iter()
                .map(|value| vec![QueryValue::Scalar(ScalarValue::Integer(value))])
                .collect::<Vec<_>>()
        );
    }
}

#[tokio::test]
async fn nested_grouped_coalesce_keeps_a_count_as_a_scalar_integer() {
    let result = run("MATCH (i:Item) RETURN coalesce(null, coalesce(count(*), 0)) AS value").await;
    assert_eq!(result.rows[0].values, vec![QueryValue::Scalar(ScalarValue::Integer(6))]);
}

// the element functions `labels`, `type`, `keys`, `properties`,
// `id` and `elementId`, as Neo4j answers them.

#[tokio::test]
async fn labels_and_type_name_the_element() {
    let result = run("MATCH (h:Hub)-[r:HAS]->(i:Item {name: 'banana'}) RETURN labels(h) AS h, labels(i) AS i, type(r) AS t").await;
    assert_eq!(table(&result), rows![["[\"Hub\"]", "[\"Item\"]", "\"HAS\""]]);
}

#[tokio::test]
async fn keys_and_properties_of_a_node_include_its_id_and_skip_missing_properties() {
    // Item 1003 has no name: it is not a key, and not a null-valued one.
    let result = run("MATCH (i:Item {score: 5}) RETURN keys(i) AS k, properties(i) AS p").await;
    assert_eq!(
        table(&result),
        rows![["[\"id\", \"kind\", \"score\"]", "{id: 1003, kind: \"veg\", score: 5}"]]
    );
    let result = run("MATCH (i:Item {score: 5}) RETURN properties(i).id AS id, properties(i).name AS name").await;
    assert_eq!(table(&result), rows![["1003", "null"]]);
}

#[tokio::test]
async fn keys_and_properties_of_a_relationship_are_its_stored_properties() {
    let result = run("MATCH (:Hub)-[r:HAS]->(:Item {name: 'banana'}) RETURN keys(r) AS k, properties(r) AS p").await;
    assert_eq!(table(&result), rows![["[\"weight\"]", "{weight: 1}"]]);
    // A relationship with no properties has no keys; its id is not one.
    let result = run("MATCH (:Node {name: 'loop'})-[r:R]->() RETURN keys(r) AS k, properties(r) AS p").await;
    assert_eq!(table(&result), rows![["[]", "{}"]]);
}

#[tokio::test]
async fn keys_and_properties_of_a_map_keep_null_fields() {
    let result = run("RETURN keys({b: 1, a: null}) AS k, properties({b: 1, a: null}) AS p").await;
    assert_eq!(table(&result), rows![["[\"a\", \"b\"]", "{a: null, b: 1}"]]);
}

#[tokio::test]
async fn element_functions_of_null_are_null() {
    let result = run("MATCH (h:Hub) OPTIONAL MATCH (h)-[r:MISSING]->(m) \
         RETURN labels(m) AS l, type(r) AS t, keys(m) AS k, properties(r) AS p, id(m) AS i, elementId(r) AS e")
    .await;
    assert_eq!(table(&result), rows![["null", "null", "null", "null", "null", "null"]]);
}

#[tokio::test]
async fn element_functions_refuse_the_wrong_kind_of_value() {
    assert!(refusal("MATCH (:Hub)-[r:HAS]->() RETURN labels(r) AS x")
        .await
        .contains("labels takes a node"));
    assert!(refusal("MATCH (h:Hub) RETURN type(h) AS x")
        .await
        .contains("type takes a relationship"));
    assert!(refusal("RETURN keys(1) AS x")
        .await
        .contains("keys takes a node, a relationship or a map"));
    assert!(refusal("RETURN properties('x') AS x")
        .await
        .contains("properties takes a node, a relationship or a map"));
}

#[tokio::test]
async fn id_and_element_id_match_the_same_element_again() {
    let result = run("MATCH (i:Item {name: 'banana'}) RETURN id(i) AS i, elementId(i) AS e").await;
    assert_eq!(table(&result), rows![["1001", "\"node:1001\""]]);
    let result = run("MATCH (:Hub)-[r:HAS]->(:Item {name: 'banana'}) RETURN id(r) AS i, elementId(r) AS e").await;
    assert_eq!(table(&result), rows![["2", "\"edge:2\""]]);
    // Each answer finds the element it came from.
    let result = run("MATCH (i) WHERE elementId(i) = 'node:1001' RETURN i.name AS name").await;
    assert_eq!(table(&result), rows![["\"banana\""]]);
    let result = run("MATCH (i) WHERE id(i) = 1001 RETURN i.name AS name").await;
    assert_eq!(table(&result), rows![["\"banana\""]]);
    let result = run("MATCH ()-[r]->(i) WHERE elementId(r) = 'edge:2' RETURN i.name AS name, type(r) AS t").await;
    assert_eq!(table(&result), rows![["\"banana\"", "\"HAS\""]]);
    let result = run("MATCH ()-[r]->(i) WHERE id(r) = 2 RETURN i.name AS name").await;
    assert_eq!(table(&result), rows![["\"banana\""]]);
}

#[tokio::test]
async fn element_functions_read_carried_and_collected_elements() {
    let result = run("MATCH (h:Hub)-[r:HAS]->(i:Item) WITH collect(r) AS rs, collect(i) AS items \
         UNWIND items AS i RETURN labels(i) AS l, keys(rs[0]) AS k ORDER BY i.name LIMIT 1")
    .await;
    assert_eq!(table(&result), rows![["[\"Item\"]", "[\"weight\"]"]]);
    let result = run("MATCH (i:Item) RETURN i.kind AS kind, collect(DISTINCT labels(i)) AS l ORDER BY kind").await;
    assert_eq!(table(&result), rows![["\"fruit\"", "[[\"Item\"]]"], ["\"veg\"", "[[\"Item\"]]"]]);
}

#[tokio::test]
async fn coalesce_sorts_stored_and_computed_booleans_together() {
    use hydradb_cypher_engine::{CypherEngine, ParameterMap, VertexRecord};

    let entity = |id, name: &str, age| {
        VertexRecord::new(id)
            .with_label("Entity")
            .with_property("name", ScalarValue::String(name.into()))
            .with_property("age", ScalarValue::Integer(age))
    };
    let vertices = [
        entity(1, "a", 20).with_property("flag", ScalarValue::Boolean(false)),
        entity(2, "b", 20),
        entity(3, "c", 10).with_property("flag", ScalarValue::Boolean(true)),
        entity(4, "d", 10),
    ];
    let engine = CypherEngine::new(common::MemoryStorage::with_graph(vertices, []));
    let query = "MATCH (n:Entity) RETURN n.name AS name, coalesce(n.flag, n.age > 15) AS key ORDER BY key, name";
    let prepared = engine.prepare(query, &ParameterMap::new()).unwrap();
    let result = engine.execute_prepared(&prepared).await.unwrap();
    assert_eq!(
        table(&result),
        rows![["\"a\"", "false"], ["\"d\"", "false"], ["\"b\"", "true"], ["\"c\"", "true"]]
    );
}
