//! User properties and internal identities must stay distinct across every access form.
mod common;
use common::{compat::table, MemoryStorage};
use hydradb_cypher_engine::{
    CypherEngine, ListParameterMap, LoweredTemplate, ParameterMap, RelationshipRecord, ScalarValue, UnknownStatistics, VertexRecord,
};

fn graph() -> MemoryStorage {
    MemoryStorage::with_graph(
        [
            VertexRecord::new(0)
                .with_label("Item")
                .with_property("id", ScalarValue::String("user-a".into())),
            VertexRecord::new(1)
                .with_label("Item")
                .with_property("id", ScalarValue::Integer(900)),
            VertexRecord::new(2).with_label("Item"),
            VertexRecord::new(7)
                .with_label("Reviewer586")
                .with_property("id", ScalarValue::Integer(7))
                .with_property("delta", ScalarValue::Integer(-1)),
        ],
        [
            RelationshipRecord::new(0, 0, 1, "LINK").with_property("id", ScalarValue::String("edge-user".into())),
            RelationshipRecord::new(1, 0, 1, "LINK"),
            RelationshipRecord::new(2, 2, 2, "LINK").with_property("id", ScalarValue::Integer(700)),
        ],
    )
}
async fn run(query: &str, byog: bool) -> Vec<Vec<String>> {
    run_with_parameters(query, byog, &ParameterMap::new()).await
}
async fn run_with_parameters(query: &str, byog: bool, parameters: &ParameterMap) -> Vec<Vec<String>> {
    let (template, _) = LoweredTemplate::lower_timed_with_id_properties(query, byog).unwrap_or_else(|e| panic!("{query}: {e}"));
    let prepared = template
        .bind(parameters, &ListParameterMap::new())
        .plan_with_statistics(&UnknownStatistics)
        .unwrap();
    let result = CypherEngine::new(graph())
        .execute_prepared(&prepared)
        .await
        .unwrap_or_else(|e| panic!("{query}: {e}"));
    table(&result)
}
#[tokio::test]
async fn byog_identity_nodes_and_relationships_are_not_user_properties() {
    assert_eq!(
        run("MATCH (n:Item) RETURN id(n), n.id ORDER BY id(n)", true).await,
        rows![["0", "\"user-a\""], ["1", "900"], ["2", "null"]]
    );
    assert_eq!(
        run("MATCH (a)-[r:LINK]->(b) RETURN id(r), r.id, id(a), id(b) ORDER BY id(r)", true).await,
        rows![["0", "\"edge-user\"", "0", "1"], ["1", "null", "0", "1"], ["2", "700", "2", "2"]]
    );
}
#[tokio::test]
async fn byog_identity_filters_and_pattern_properties_use_stored_values() {
    for query in [
        "MATCH (n:Item {id:'user-a'}) RETURN id(n)",
        "MATCH (n:Item) WHERE n.id = 'user-a' RETURN id(n)",
        "MATCH (n:Item) WHERE n.id IN ['user-a'] RETURN id(n)",
    ] {
        assert_eq!(run(query, true).await, rows![["0"]]);
    }
    assert_eq!(run("MATCH (n:Item {id:900}) RETURN id(n)", true).await, rows![["1"]]);
    assert!(run("MATCH (n:Item {id:0}) RETURN id(n)", true).await.is_empty());
    assert_eq!(run("MATCH (n:Item) WHERE n.id IS NULL RETURN id(n)", true).await, rows![["2"]]);
    assert_eq!(run("MATCH ()-[r:LINK {id:'edge-user'}]->() RETURN id(r)", true).await, rows![["0"]]);
}
#[tokio::test]
async fn byog_identity_survives_aliases_records_lists_and_subqueries() {
    for query in [
        "MATCH (n:Item) WITH n AS x RETURN id(x), x.id ORDER BY id(x)",
        "MATCH (n:Item) WITH {node:n} AS x RETURN id(x.node), x.node.id ORDER BY id(x.node)",
        "MATCH (n:Item) WITH collect(n) AS ns UNWIND ns AS x RETURN id(x), x.id ORDER BY id(x)",
        "MATCH (n:Item) WHERE EXISTS { MATCH (n) WHERE n.id = 'user-a' } RETURN id(n), n.id",
    ] {
        let expected = if query.contains("EXISTS") {
            rows![["0", "\"user-a\""]]
        } else {
            rows![["0", "\"user-a\""], ["1", "900"], ["2", "null"]]
        };
        assert_eq!(run(query, true).await, expected, "{query}");
    }
    assert_eq!(run("RETURN {id:123}.id, id(null)", true).await, rows![["123", "null"]]);
}
#[tokio::test]
async fn byog_identity_keeps_managed_semantics_and_validates_function_arguments() {
    assert_eq!(
        run("MATCH (n:Item) RETURN n.id ORDER BY n.id", false).await,
        rows![["#0"], ["#1"], ["#2"]]
    );
    assert_eq!(
        run("MATCH ()-[r:LINK]->() RETURN id(r), r.id ORDER BY id(r)", false).await,
        rows![["0", "\"edge-user\""], ["1", "null"], ["2", "700"]]
    );
    for query in ["RETURN id()", "RETURN id(1,2)"] {
        assert!(LoweredTemplate::lower(query).is_err());
    }
    let engine = CypherEngine::new(graph());
    for query in ["RETURN id(42)", "RETURN id('x')", "RETURN id({id:0})"] {
        assert!(engine.execute(query, &ParameterMap::new()).await.is_err(), "{query}");
    }
}

#[tokio::test]
async fn byog_identity_optional_grouped_and_computed_properties_preserve_nulls() {
    assert_eq!(
        run("MATCH (n:Item) RETURN PROPERTY_EXISTS(n, id) AS p, id(n) AS i ORDER BY i", true).await,
        rows![["true", "0"], ["true", "1"], ["false", "2"]]
    );
    assert_eq!(
        run("OPTIONAL MATCH (n:Missing) RETURN id(n), n.id, PROPERTY_EXISTS(n,id)", true).await,
        rows![["null", "null", "null"]]
    );
    assert_eq!(
        run("MATCH (n:Item) RETURN collect(n)[0].id, count(*)", true).await,
        rows![["\"user-a\"", "3"]]
    );
    assert_eq!(
        run("MATCH (n:Item) RETURN id([n][0]), [n][0].id ORDER BY id([n][0])", true).await,
        rows![["0", "\"user-a\""], ["1", "900"], ["2", "null"]]
    );
    assert_eq!(
        run(
            "MATCH (n:Item {id:'user-a'}) RETURN n.id AS p UNION ALL MATCH (n:Item {id:900}) RETURN n.id AS p",
            true
        )
        .await,
        rows![["\"user-a\""], ["900"]]
    );
}

#[test]
fn byog_identity_preserves_transport_column_names() {
    for query in [
        "MATCH (n) RETURN id(n), n.id",
        "MATCH (n) WITH {node:n} AS x RETURN id(x.node), x.node.id",
        "MATCH (n) RETURN collect(n)[0].id, count(*)",
        "MATCH (n) RETURN PROPERTY_EXISTS(n,id)",
        "MATCH (n) RETURN coalesce([n][0].id,'none')",
    ] {
        let columns = |byog| {
            LoweredTemplate::lower_timed_with_id_properties(query, byog)
                .unwrap()
                .0
                .bind(&ParameterMap::new(), &ListParameterMap::new())
                .plan_with_statistics(&UnknownStatistics)
                .unwrap()
                .column_names()
                .unwrap()
        };
        assert_eq!(columns(true), columns(false), "{query}");
    }
}

#[tokio::test]
async fn identity_property_order_by_named_example() {
    for byog in [true, false] {
        let query = "MATCH (n:Reviewer586) UNWIND [n.id, 2] AS x RETURN x ORDER BY x LIMIT 1";
        let actual = run(query, byog).await;
        assert_eq!(actual, rows![["2"]]);
    }
}

/// with BYOG identity a node's `id` is a stored property, so
/// `keys` and `properties` show it only where it is stored.
#[tokio::test]
async fn byog_identity_keys_and_properties_read_only_stored_properties() {
    assert_eq!(
        run("MATCH (n:Item) RETURN keys(n), properties(n) ORDER BY id(n)", true).await,
        rows![["[\"id\"]", "{id: \"user-a\"}"], ["[\"id\"]", "{id: 900}"], ["[]", "{}"]]
    );
    assert_eq!(
        run("MATCH (n:Item) RETURN keys(n), properties(n) ORDER BY id(n)", false).await,
        rows![["[\"id\"]", "{id: 0}"], ["[\"id\"]", "{id: 1}"], ["[\"id\"]", "{id: 2}"]]
    );
}

/// a structural edge (stored without an id) gets a generated id
/// that lasts one query. `id(r)` and `elementId(r)` answer from what does
/// last, its endpoints and type, so the same edge has the same answers under
/// a different generated id, and those answers match it again.
#[tokio::test]
async fn structural_relationships_have_stable_ids() {
    use hydradb_cypher_engine::GENERATED_RELATIONSHIP_ID_FLOOR;
    let storage = |generated: u64| {
        MemoryStorage::with_graph(
            [VertexRecord::new(1).with_label("A"), VertexRecord::new(2).with_label("B")],
            [RelationshipRecord::new(GENERATED_RELATIONSHIP_ID_FLOOR + generated, 1, 2, "LINK")],
        )
    };
    let ids = |generated: u64| async move {
        let engine = CypherEngine::new(storage(generated));
        let result = engine
            .execute("MATCH ()-[r:LINK]->() RETURN id(r) AS i, elementId(r) AS e", &ParameterMap::new())
            .await
            .unwrap();
        table(&result).remove(0)
    };
    let first = ids(5).await;
    assert_eq!(ids(77).await, first, "a structural edge's ids follow its generated id");
    assert_eq!(first[1], "\"edge:1:2:LINK\"");
    let number = first[0].parse::<u64>().unwrap();
    assert!(((1 << 62)..(1 << 63)).contains(&number), "{number}");
    let engine = CypherEngine::new(storage(9));
    for query in [
        format!("MATCH (a)-[r]->(b) WHERE id(r) = {number} RETURN a.id, b.id"),
        "MATCH (a)-[r]->(b) WHERE elementId(r) = 'edge:1:2:LINK' RETURN a.id, b.id".to_string(),
    ] {
        let rematched = engine.execute(&query, &ParameterMap::new()).await.unwrap();
        assert_eq!(table(&rematched), rows![["#1", "#2"]], "{query}");
    }
}

#[tokio::test]
async fn identity_property_post_aggregation_order_by_named_example() {
    for byog in [true, false] {
        let query = "MATCH (n:Reviewer586) UNWIND [n.id, 2] AS x RETURN x, count(*) ORDER BY x LIMIT 1";
        let actual = run(query, byog).await;
        assert_eq!(actual, rows![["2", "1"]]);
    }
}

#[tokio::test]
async fn optional_entity_projection_preserves_nulls() {
    for byog in [true, false] {
        for query in [
            "OPTIONAL MATCH (p:Reviewer586Missing) RETURN p, p.id, [p]",
            "OPTIONAL MATCH (p:Reviewer586Missing) WITH p RETURN p, p.id, [p]",
        ] {
            let actual = run(query, byog).await;
            assert_eq!(actual, rows![["null", "null", "[null]"]]);
        }
    }
}

#[tokio::test]
async fn optional_null_entity_reused_in_match() {
    for byog in [true, false] {
        let query = "OPTIONAL MATCH (p:Reviewer586Missing) WITH p MATCH (p) RETURN p";
        assert!(run(query, byog).await.is_empty());
    }
}

#[test]
fn identity_property_sort_matches_integer_order_generated() {
    use proptest::{
        prelude::*,
        test_runner::{Config, TestRunner},
    };

    let runtime = tokio::runtime::Runtime::new().unwrap();
    let mut runner = TestRunner::new(Config {
        cases: 128,
        ..Config::default()
    });
    runner
        .run(&(any::<u64>(), any::<i64>(), 0u32..10_000, any::<i16>()), |(id, other, small_id, half)| {
            runtime.block_on(async {
                for (id, other) in [
                    (id, i128::from(other)),
                    (id, i128::from(id)),
                    (u64::MAX, i128::from(u64::MAX)),
                    (u64::MAX, -1),
                    (0, i128::from(other)),
                ] {
                    for byog in [true, false] {
                        for grouped in [false, true] {
                            for descending in [false, true] {
                                let direction = if descending { "DESC" } else { "ASC" };
                                let projection = if grouped { "x, count(*)" } else { "x" };
                                let query =
                                    format!("MATCH (n:Item) UNWIND [n.id, {other}] AS x RETURN {projection} ORDER BY x {direction}");
                                let storage = MemoryStorage::with_vertices([VertexRecord::new(id)
                                    .with_label("Item")
                                    .with_property("id", ScalarValue::Integer(i128::from(id)))]);
                                let (template, _) = LoweredTemplate::lower_timed_with_id_properties(&query, byog).unwrap();
                                let prepared = template
                                    .bind(&ParameterMap::new(), &ListParameterMap::new())
                                    .plan_with_statistics(&UnknownStatistics)
                                    .unwrap();
                                let result = CypherEngine::new(storage).execute_prepared(&prepared).await.unwrap();
                                let actual: Vec<_> = table(&result)
                                    .into_iter()
                                    .map(|row| {
                                        let value = row[0].trim_start_matches('#').parse::<i128>().unwrap();
                                        let count = if grouped { row[1].parse::<usize>().unwrap() } else { 1 };
                                        (value, count)
                                    })
                                    .collect();
                                let mut expected = if grouped && i128::from(id) == other {
                                    vec![(other, 2)]
                                } else {
                                    vec![(i128::from(id), 1), (other, 1)]
                                };
                                expected.sort();
                                if descending {
                                    expected.reverse();
                                }
                                prop_assert_eq!(actual, expected, "{}, id={}, byog={}", query, id, byog);
                            }
                        }
                    }
                }
                let id = u64::from(small_id);
                for byog in [false, true] {
                    let storage = MemoryStorage::with_graph(
                        [VertexRecord::new(id).with_label("Item").with_property("id", ScalarValue::Integer(i128::from(id))), VertexRecord::new(id + 1)],
                        [RelationshipRecord::new(id, id, id + 1, "LINK")],
                    );
                    let engine = CypherEngine::new(storage);
                    for (value, equal, less) in [
                        (format!("{id}.0"), true, false),
                        (format!("{id}.5"), false, true),
                        ("-1".to_string(), false, false),
                        ("1e30".to_string(), false, true),
                        (format!("{:?}", f64::from(half) / 2.0), f64::from(small_id) == f64::from(half) / 2.0, f64::from(small_id) < f64::from(half) / 2.0),
                    ] {
                        let parameters = ParameterMap::from([("candidate".into(), ScalarValue::Float(value.clone().into()))]);
                        for predicate in [format!("n.id={value}"), format!("{value}=n.id"), if value.starts_with('-') { "n.id IN [$candidate]".to_string() } else { format!("n.id IN [{value}]") }] {
                            for filter in [false, true] {
                                let query = if filter { format!("MATCH (n:Item) WHERE {predicate} RETURN true") } else { format!("MATCH (n:Item) RETURN {predicate}") };
                                let (template, _) = LoweredTemplate::lower_timed_with_id_properties(&query, byog).unwrap();
                                let prepared = template.bind(&parameters, &ListParameterMap::new()).plan_with_statistics(&UnknownStatistics).unwrap();
                                let actual = table(&engine.execute_prepared(&prepared).await.unwrap());
                                let expected = if filter && !equal { vec![] } else { vec![vec![equal.to_string()]] };
                                prop_assert_eq!(actual, expected, "{}, id={}, byog={}", query, id, byog);
                            }
                        }
                        let query = format!("MATCH (n:Item)-[r:LINK]->(m) RETURN n.id<{value},{value}>n.id,n.id=n,n=n.id,n.id=r,r=n.id,n=m,n.id=n.id,n.id={id},{id}=n.id");
                        let (template, _) = LoweredTemplate::lower_timed_with_id_properties(&query, byog).unwrap();
                        let prepared = template.bind(&parameters, &ListParameterMap::new()).plan_with_statistics(&UnknownStatistics).unwrap();
                        let actual = table(&engine.execute_prepared(&prepared).await.unwrap());
                        prop_assert_eq!(actual, vec![vec![less.to_string(),less.to_string(),"false".into(),"false".into(),"false".into(),"false".into(),"false".into(),"true".into(),"true".into(),"true".into()]], "{}, id={}, byog={}", query, id, byog);
                    }
                }
                Ok(())
            })
        })
        .unwrap();
}

#[tokio::test]
async fn identity_equality_with_negative_stored_integer_is_numeric() {
    for byog in [false, true] {
        let query = "MATCH (n:Reviewer586) RETURN n.id = n.delta, n.delta = n.id, n.id <> n.delta, n.delta <> n.id";
        let actual = run(query, byog).await;
        assert_eq!(actual, rows![["false", "false", "true", "true"]]);
        let identity = if byog { "7" } else { "#7" };
        for (predicate, expected) in [
            ("n.id = n.delta", vec![]),
            ("n.delta = n.id", vec![]),
            ("n.id <> n.delta", rows![[identity]]),
            ("n.delta <> n.id", rows![[identity]]),
        ] {
            let query = format!("MATCH (n:Reviewer586) WHERE {predicate} RETURN n.id");
            let actual = run(&query, byog).await;
            assert_eq!(actual, expected, "{query}, byog={byog}");
        }
    }
}

#[tokio::test]
async fn identity_scalar_is_distinct_from_entities_in_all_equality_forms() {
    for byog in [false, true] {
        for entity in ["n", "r"] {
            for (left, right) in [("n.id", entity), (entity, "n.id")] {
                let query = format!("MATCH (n:Item)-[r:LINK]->() WHERE id(n)=0 AND id(r)=0 RETURN {left}={right},{left}<>{right},CASE {left} WHEN {right} THEN 1 ELSE 0 END,[{left}]=[{right}],{{x:{left}}}={{x:{right}}},({left}={right})=false");
                assert_eq!(
                    run(&query, byog).await,
                    rows![["false", "true", "0", "false", "false", "true"]],
                    "{query}, byog={byog}"
                );
            }
        }
        assert_eq!(
            run(
                "MATCH (n:Item)-[r:LINK]->(m) WHERE id(n)=0 AND id(r)=0 RETURN n=m,n=r,r=n,n=n,r=r,n.id=n.id",
                byog
            )
            .await,
            rows![["false", "false", "false", "true", "true", "true"]]
        );
    }
}

#[tokio::test]
async fn identity_numeric_candidates_match_projection_point_lookup_and_membership() {
    for byog in [false, true] {
        for (value, matches) in [
            ("7.0", true),
            ("7", true),
            ("-1", false),
            ("-1.0", false),
            ("7.5", false),
            ("1e30", false),
            ("8", false),
        ] {
            let parameters = ParameterMap::from([("candidate".into(), ScalarValue::Float(value.into()))]);
            for predicate in [
                format!("n.id={value}"),
                format!("{value}=n.id"),
                if value.starts_with('-') {
                    "n.id IN [$candidate]".to_string()
                } else {
                    format!("n.id IN [{value}]")
                },
            ] {
                let query = format!("MATCH (n:Reviewer586) RETURN {predicate}");
                assert_eq!(
                    run_with_parameters(&query, byog, &parameters).await,
                    vec![vec![matches.to_string()]],
                    "{query}, byog={byog}"
                );
                let query = format!("MATCH (n:Reviewer586) WHERE {predicate} RETURN true");
                let expected = if matches { rows![["true"]] } else { vec![] };
                assert_eq!(
                    run_with_parameters(&query, byog, &parameters).await,
                    expected,
                    "{query}, byog={byog}"
                );
            }
        }
    }
}

#[tokio::test]
async fn identity_float_ranges_compare_numerically_in_both_orders() {
    for byog in [false, true] {
        for (predicate, matches) in [("n.id<7.5", true), ("7.5>n.id", true), ("n.id>7.5", false), ("7.5<n.id", false)] {
            let query = format!("MATCH (n:Reviewer586) RETURN {predicate}");
            assert_eq!(run(&query, byog).await, vec![vec![matches.to_string()]], "{query}, byog={byog}");
            let query = format!("MATCH (n:Reviewer586) WHERE {predicate} RETURN true");
            let expected = if matches { rows![["true"]] } else { vec![] };
            assert_eq!(run(&query, byog).await, expected, "{query}, byog={byog}");
        }
    }
}

#[tokio::test]
async fn identity_float_candidates_preserve_exactness_at_u64_boundaries() {
    for (id, candidate, matches) in [
        (0, "-0.0", true),
        (9_007_199_254_740_992, "9007199254740992.0", true),
        (9_007_199_254_740_993, "9007199254740992.0", false),
        (u64::MAX, "18446744073709551616.0", false),
    ] {
        for byog in [false, true] {
            let engine = CypherEngine::new(MemoryStorage::with_vertices([VertexRecord::new(id)
                .with_label("Item")
                .with_property("id", ScalarValue::Integer(i128::from(id)))]));
            let parameters = ParameterMap::from([("candidate".into(), ScalarValue::Float(candidate.into()))]);
            for predicate in [
                format!("n.id={candidate}"),
                format!("{candidate}=n.id"),
                if candidate.starts_with('-') {
                    "n.id IN [$candidate]".to_string()
                } else {
                    format!("n.id IN [{candidate}]")
                },
            ] {
                for filter in [false, true] {
                    let query = if filter {
                        format!("MATCH (n:Item) WHERE {predicate} RETURN true")
                    } else {
                        format!("MATCH (n:Item) RETURN {predicate}")
                    };
                    let (template, _) = LoweredTemplate::lower_timed_with_id_properties(&query, byog).unwrap();
                    let prepared = template
                        .bind(&parameters, &ListParameterMap::new())
                        .plan_with_statistics(&UnknownStatistics)
                        .unwrap();
                    let actual = table(&engine.execute_prepared(&prepared).await.unwrap());
                    let expected = if filter && !matches {
                        vec![]
                    } else {
                        vec![vec![matches.to_string()]]
                    };
                    assert_eq!(actual, expected, "{query}, id={id}, byog={byog}");
                }
            }
        }
    }
}

#[tokio::test]
async fn identity_property_nan_range_predicates_named_examples() {
    let parameters = ParameterMap::from([("nan".into(), ScalarValue::Float("NaN".into()))]);
    for operand in ["n.id", "7", "7.0", "$nan"] {
        for operator in ["<", "<=", ">", ">="] {
            for predicate in [format!("{operand} {operator} $nan"), format!("$nan {operator} {operand}")] {
                for byog in [false, true] {
                    let query = format!("MATCH (n:Reviewer586) RETURN {predicate}, ({predicate}) IS NULL");
                    assert_eq!(
                        run_with_parameters(&query, byog, &parameters).await,
                        rows![["false", "false"]],
                        "{query}, byog={byog}"
                    );
                    let query = format!("MATCH (n:Reviewer586) WHERE {predicate} RETURN n.id");
                    assert!(
                        run_with_parameters(&query, byog, &parameters).await.is_empty(),
                        "{query}, byog={byog}"
                    );
                    let query = format!("MATCH (n:Reviewer586) WHERE NOT ({predicate}) RETURN n.id");
                    let expected = if byog { rows![["7"]] } else { rows![["#7"]] };
                    assert_eq!(
                        run_with_parameters(&query, byog, &parameters).await,
                        expected,
                        "{query}, byog={byog}"
                    );
                }
            }
        }
    }
    for operator in ["<", "<=", ">", ">="] {
        for predicate in [format!("null {operator} $nan"), format!("$nan {operator} null")] {
            let query = format!("RETURN {predicate}");
            assert_eq!(run_with_parameters(&query, false, &parameters).await, rows![["null"]], "{query}");
        }
    }
}

#[tokio::test]
async fn identity_property_nan_non_numeric_range_predicates_named_examples() {
    let parameters = ParameterMap::from([("nan".into(), ScalarValue::Float("NaN".into()))]);
    for operand in ["'x'", "[1]", "true", "{x: 1}", "n"] {
        for operator in ["<", "<=", ">", ">="] {
            for predicate in [format!("{operand} {operator} $nan"), format!("$nan {operator} {operand}")] {
                for byog in [false, true] {
                    let query = format!("MATCH (n:Reviewer586) RETURN {predicate}, ({predicate}) IS NULL, NOT ({predicate})");
                    assert_eq!(
                        run_with_parameters(&query, byog, &parameters).await,
                        rows![["null", "true", "null"]],
                        "{query}, byog={byog}"
                    );
                }
            }
        }
    }
}

#[tokio::test]
async fn identity_property_nan_equality_predicates_named_examples() {
    let parameters = ParameterMap::from([("nan".into(), ScalarValue::Float("NaN".into()))]);
    for (predicate, expected) in [
        ("n.id = $nan", false),
        ("$nan = n.id", false),
        ("n.id <> $nan", true),
        ("$nan <> n.id", true),
        ("7 = $nan", false),
        ("$nan = 7", false),
        ("7 <> $nan", true),
        ("$nan <> 7", true),
        ("7.0 = $nan", false),
        ("$nan = 7.0", false),
        ("7.0 <> $nan", true),
        ("$nan <> 7.0", true),
    ] {
        let query = format!("MATCH (n:Reviewer586) RETURN {predicate}");
        assert_eq!(
            run_with_parameters(&query, false, &parameters).await,
            vec![vec![expected.to_string()]],
            "{predicate}"
        );
        let query = format!("MATCH (n:Reviewer586) WHERE {predicate} RETURN n.id");
        let rows = if expected { rows![["#7"]] } else { vec![] };
        assert_eq!(run_with_parameters(&query, false, &parameters).await, rows, "{predicate}");
    }
}

#[tokio::test]
async fn identity_property_nan_sort_and_finite_ranges_named_examples() {
    let parameters = ParameterMap::from([("nan".into(), ScalarValue::Float("NaN".into()))]);
    for (direction, expected) in [("ASC", rows![["#7"], ["NaNf"]]), ("DESC", rows![["NaNf"], ["#7"]])] {
        for projection in ["x", "x, count(*)"] {
            let query = format!("MATCH (n:Reviewer586) UNWIND [n.id, $nan] AS x RETURN {projection} ORDER BY x {direction}");
            let actual = run_with_parameters(&query, false, &parameters).await;
            let expected = expected
                .iter()
                .map(|row| {
                    let mut row = row.clone();
                    if projection != "x" {
                        row.push("1".into());
                    }
                    row
                })
                .collect::<Vec<_>>();
            assert_eq!(actual, expected, "{query}");
        }
    }
    for (predicate, expected) in [
        ("n.id < 7.5", true),
        ("n.id < 6.5", false),
        ("7.5 > n.id", true),
        ("6.5 > n.id", false),
        ("7 < 7.5", true),
        ("7 < 6.5", false),
        ("7.0 < 7.5", true),
        ("7.0 < 6.5", false),
    ] {
        let query = format!("MATCH (n:Reviewer586) RETURN {predicate}");
        assert_eq!(run(&query, false).await, vec![vec![expected.to_string()]], "{predicate}");
    }
}
