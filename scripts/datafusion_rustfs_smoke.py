"""Run the BYOG acceptance queries over Bolt on a local RustFS store."""

import argparse
import json
import random
from datetime import date
from functools import partial
from urllib.request import urlopen

from neo4j import GraphDatabase, Query
from neo4j.exceptions import Neo4jError
from neo4j.graph import Node
from neo4j.time import Date


TASK = "MERGE (t:Task {id: $id}) SET t.status = $s RETURN t"
PERSON = "MATCH (p:Person {id: $id}) SET p.active = true RETURN p"
DOCS = "UNWIND $rows AS row MERGE (n:Doc {id: row.id}) SET n.title = row.title RETURN count(n)"
INVESTS = (
    "MATCH (a:Person {id: $a}) MATCH (b:Company {id: $b}) "
    "MERGE (a)-[r:INVESTS]->(b) SET r.w = coalesce(r.w, 0) + 1 RETURN r.w"
)
EDGE_GROUPS = "MATCH ()-[r]->() RETURN type(r), count(*)"
ROUNDED_AVG = "MATCH (p:Person) RETURN round(avg(p.score))"
DOC_ROWS = [{"id": 201, "title": "updated"}, {"id": 202, "title": "two"}, {"id": 203, "title": "first"}]
ROLLED_BACK = [{"id": 601, "value": 99}]
RETRIED = [{"id": 601, "value": 5}, {"id": 602, "value": 5}, {"id": 603, "value": 2}]
SEEK_DOCS = "UNWIND $rows AS row MATCH (n:Doc {id: row.id})"


def round_stored_numbers(run):
    run(
        "CREATE (:RoundProbe {id: 1, score: 3}), (:RoundProbe {id: 2, score: 1.6, scores: [2.6]}), "
        "(:RoundProbe {id: 3}), (:RoundProbe {id: 4, score: -1.5}), (:RoundProbe {id: 5, score: 1.5}), "
        "(:RoundWide {score: 9007199254740993}), (:RoundNonnumeric {score: 'not a number'})"
    )
    actual = sorted(run("MATCH (p:RoundProbe) RETURN p.id AS id, round(p.score) AS score"), key=lambda row: row["id"])
    assert actual == [
        {"id": 1, "score": 3.0}, {"id": 2, "score": 2.0}, {"id": 3, "score": None},
        {"id": 4, "score": -2.0}, {"id": 5, "score": 2.0},
    ], actual
    assert all(type(row["score"]) is float for row in actual if row["score"] is not None), actual
    [wide] = run("MATCH (p:RoundWide) RETURN round(p.score) AS score")
    assert type(wide["score"]) is float and wide["score"] == 9007199254740992.0, wide
    expect(run, "MATCH (p:RoundProbe {id: 2}) RETURN round(p.scores[0]) AS score", [{"score": 3.0}])
    expect(run, "MATCH (p:RoundProbe) RETURN round(avg(p.score))", [{"round(avg(p.score))": 1.0}])
    expect(run, "RETURN round(1.6) AS fractional, round(3) AS whole, round(null) AS missing",
           [{"fractional": 2.0, "whole": 3.0, "missing": None}])
    try:
        run("MATCH (p:RoundNonnumeric) RETURN round(p.score)")
    except Neo4jError as error:
        assert "numeric" in str(error).lower(), str(error)
    else:
        raise AssertionError("round accepted a stored string")


def seek_unwind_docs(run):
    run(
        "CREATE (:Doc {id: 12000, title: 'left'}), (:Doc {id: 12000, title: 'right'}), "
        "(:Doc {id: 12001, title: 'single'}), (:Other {id: 12000, title: 'wrong label'}), "
        "(:Other {id: 12002, title: 'only other'})"
    )
    rows = [
        {"id": 12000, "ordinal": 0}, {"id": 12001, "ordinal": 1}, {"id": 12000, "ordinal": 2},
        {"id": 12002, "ordinal": 3}, {"ordinal": 4}, {"id": 12003, "ordinal": 5},
    ]
    expected = [(0, "left"), (0, "right"), (1, "single"), (2, "left"), (2, "right")]
    query = SEEK_DOCS + " RETURN row.ordinal AS ordinal, n.title AS title"
    result = run(query, rows=rows)
    assert sorted((row["ordinal"], row["title"]) for row in result) == expected, result
    for start in range(13000, 13256, 16):
        run("UNWIND $ids AS id CREATE (:Doc {id: id})", ids=list(range(start, start + 16)))
    try:
        run("MATCH (n:Doc) RETURN n.id")
    except Neo4jError as error:
        assert "64" in str(error) and "budget" in str(error).lower(), str(error)
    else:
        raise AssertionError("the 64-row provider budget did not reject a scan over the 259+ Doc nodes")
    result = run(query, rows=rows)
    assert sorted((row["ordinal"], row["title"]) for row in result) == expected, result
    print("  five matches before and after adding 256 Doc nodes under the 64-row provider budget", flush=True)


def delete_unwind_docs(run):
    expect(run, SEEK_DOCS + " DETACH DELETE n", [], rows=[{"id": 12000}, {"id": 12000}, {"id": 12002}])
    expect(run, "MATCH (n:Doc {id: 12000}) RETURN n.id", [])
    expect(run, "MATCH (n:Doc {id: 12001}) RETURN n.title", [{"n.title": "single"}])
    expect(run, "MATCH (n:Other {id: 12000}) RETURN n.title", [{"n.title": "wrong label"}])
    expect(run, "MATCH (n:Other {id: 12002}) RETURN n.title", [{"n.title": "only other"}])


def mixed_key_lookup(run):
    run(
        "CREATE (:MixedSeek {key: 'search', kind: 'scalar'}), (:MixedSeek {key: [1, 2], kind: 'list'}), "
        "(:MixedSeek {key: date('2026-12-01'), kind: 'date'}), (:Other {key: 'search', kind: 'wrong label'})"
    )
    rows = [
        {"key": "search", "ordinal": 0}, {"key": [1, 2], "ordinal": 1},
        {"key": date(2026, 12, 1), "ordinal": 2}, {"key": "search", "ordinal": 3},
    ]
    actual = run(
        "UNWIND $rows AS row MATCH (n:MixedSeek {key: row.key}) RETURN row.ordinal AS ordinal, n.kind AS kind",
        rows=rows,
    )
    assert sorted((row["ordinal"], row["kind"]) for row in actual) == [(0, "scalar"), (1, "list"), (2, "date"), (3, "scalar")], actual


def expect(run, query, expected, **parameters):
    rows = run(query, **parameters)
    assert rows == expected, (query, rows, expected)


def expect_node(run, query, variable, label, properties, identity=None, **parameters):
    [row] = run(query, **parameters)
    node = row[variable]
    assert isinstance(node, Node), (query, node)
    assert node.labels == {label} and dict(node) == properties, (query, node, properties)
    if identity is not None:
        assert node.element_id == identity, (query, node, identity)
    return node.element_id


def merge_task(run):
    expect_node(run, TASK, "t", "Task", {"id": 101, "status": "started"}, "110", id=101, s="started")
    identity = expect_node(run, TASK, "t", "Task", {"id": 199, "status": "new"}, id=199, s="new")
    expect_node(run, TASK, "t", "Task", {"id": 199, "status": "opened"}, identity, id=199, s="opened")


def set_person(run):
    expect_node(run, PERSON, "p", "Person", {"id": 301, "active": True}, "310", id=301)
    expect(run, PERSON, [], id=398)
    collision_readback(run)


def collision_readback(run):
    for label, id, prop, value in [
        ("Task", 102, "status", "internal id collision"),
        ("Task", 101, "status", "started"),
        ("Other", 101, "status", "label collision"),
        ("Person", 302, "active", False),
        ("Person", 301, "active", True),
        ("Other", 301, "active", False),
    ]:
        expect(run, f"MATCH (n:{label} {{id: $id}}) RETURN n.{prop}", [{f"n.{prop}": value}], id=id)


def expect_docs(run):
    rows = run("MATCH (n:Doc) RETURN n.id AS id, n.title AS title")
    assert sorted(rows, key=lambda row: row["id"]) == DOC_ROWS, rows


def merge_docs(run):
    # The same newly merged key appears on both sides of the 1024-row batch
    # boundary. Every input row counts and only one node is stored per key.
    rows = [DOC_ROWS[0]] * 1023 + [DOC_ROWS[1], DOC_ROWS[0]]
    expect(run, DOCS, [{"count(n)": len(rows)}], rows=rows)
    # FalkorDB emits a create before the duplicate row for the same new key.
    expect(run, DOCS, [{"count(n)": 2}], rows=[DOC_ROWS[2], {"id": 203, "title": "second"}])
    expect(run, DOCS, [{"count(n)": 0}], rows=[])
    expect_docs(run)


def merge_edge(run):
    first = Query(INVESTS, metadata={"hydradb.idempotency_key": "invests-1"})
    expect(run, first, [{"r.w": 1}], a=301, b=401)
    expect(run, first, [{"r.w": 1}], a=301, b=401)
    second = Query(INVESTS, metadata={"hydradb.idempotency_key": "invests-2"})
    expect(run, second, [{"r.w": 2}], a=301, b=401)
    expect(run, INVESTS, [], a=301, b=499)
    expect(run, "MATCH ()-[r:INVESTS]->() RETURN r.w", [{"r.w": 2}])


def type_count(run, run_ordered):
    rows = run(EDGE_GROUPS)
    groups = sorted((row["type(r)"], row["count(*)"]) for row in rows)
    assert groups == [("FOLLOWS", 3), ("FOLLOWS-", 1), ("INVESTS", 1), ("KNOWS", 1)], rows
    expect(run_ordered, EDGE_GROUPS, [{"type(r)": "LINKED", "count(*)": 2050}])


def rounded_avg(run):
    [row] = run(ROUNDED_AVG)
    score = row["round(avg(p.score))"]
    assert type(score) is float and score == 8.0, row
    aggregate = "RETURN round(avg(p.score))"
    for id, rounded in [(4, 10.0), (301, None), (398, None)]:
        expect(run, f"MATCH (p:Person {{id: $id}}) {aggregate}", [{"round(avg(p.score))": rounded}], id=id)


def cypher_read_semantics(run):
    expect(run, "RETURN 2 ^ 3 AS power", [{"power": 8.0}])
    expect(
        run,
        "UNWIND [1, 'a', 3, null] AS v RETURN v ORDER BY v DESC SKIP $skip LIMIT 2",
        [{"v": 3}, {"v": 1}],
        skip=1,
    )
    expect(
        run,
        "UNWIND [1, 'a', 3, 1.0, null, null] AS v RETURN DISTINCT v ORDER BY v DESC",
        [{"v": None}, {"v": 3}, {"v": 1}, {"v": "a"}],
    )
    expect(
        run,
        "UNWIND [1, 2, null, 2] AS v RETURN count(v) AS rows, sum(v) AS total, "
        "avg(v) AS mean, collect(DISTINCT v) AS seen",
        [{"rows": 3, "total": 5, "mean": 5 / 3, "seen": [1, 2]}],
    )
    expect(
        run,
        "MATCH ()-[r:INVESTS]->() RETURN r.w AS weight, count(*) AS count",
        [{"weight": 2, "count": 1}],
    )
    expect(run, "UNWIND [1e308, 1e308] AS x RETURN avg(x) AS mean", [{"mean": 1e308}])
    expect(
        run,
        "UNWIND [6000000000000000000, 6000000000000000000, -6000000000000000000] AS x "
        "RETURN sum(x) AS total",
        [{"total": 6000000000000000000}],
    )
    expect(run, "MATCH (p:Person {id: 4}) RETURN round(p.score) AS score", [{"score": 10.0}])
    [row] = run("MATCH ()-[r:INVESTS]->() RETURN r, r.w + count(*) AS total")
    assert row["total"] == 3, row
    [row] = run("MATCH ()-[r:INVESTS]->() RETURN r, min(r) = r AS same")
    assert row["same"] is True and dict(row["r"]) == {"w": 2}, row


def integer_negation_representations(run):
    queries = ["RETURN -$x AS value", "UNWIND [$x] AS v RETURN -v AS value"]
    minimum = -(2**63)
    for query in queries:
        try:
            run(query, x=minimum)
        except Neo4jError as error:
            assert "integer overflow" in str(error).lower(), str(error)
        else:
            raise AssertionError(f"{query} accepted negation of i64::MIN")
    rng = random.Random(0)
    values = [minimum + 1, 0, 2**63 - 1, *(rng.randint(minimum + 1, 2**63 - 1) for _ in range(16))]
    for value in values:
        for query in queries:
            expect(run, query, [{"value": -value}], x=value)



def query_work(run, node_log, query, expected):
    with open(node_log, "rb") as records:
        records.seek(0, 2)
        expect(run, query, expected)
        work = records.read()
    return (
        work.count(b"expansion relationship record read"),
        work.count(b"ordered relationship index entry read"),
    )


def read_optimizations(run, run_ordered, node_log):
    expect(run, "WITH 3 AS x WITH x AS y RETURN y / 2 AS value, y IS NULL AS missing",
           [{"value": 1, "missing": False}])
    expect(run, "UNWIND [1, 2] AS x WITH DISTINCT 0.0 / 0.0 AS n RETURN count(*) AS rows",
           [{"rows": 1}])
    match = "MATCH (a:Person {id: 1})-[:FOLLOWS]->(b:Person) "
    ordinary, _ = query_work(run, node_log, match + "RETURN b.id AS id ORDER BY id",
                             [{"id": 1}, {"id": 4}, {"id": 4}])
    exact, _ = query_work(run, node_log, match + "WITH DISTINCT b RETURN b.id AS id ORDER BY id",
                          [{"id": 1}, {"id": 4}])
    assert ordinary == 3 and exact == 0, (ordinary, exact)
    # A property read produces a separate NaN for each of the three edges.
    nan_reads, _ = query_work(run, node_log, match + "WITH DISTINCT b.nan_score AS v RETURN 1 AS ok",
                              [{"ok": 1}] * 3)
    assert nan_reads == ordinary, (ordinary, nan_reads)

    expect(run, match + "RETURN DISTINCT b.id AS id ORDER BY id", [{"id": 1}, {"id": 4}])
    expect(run, match + "RETURN count(*) AS edges", [{"edges": 3}])
    expect(run, match.replace("(b:Person)", "(b:Other)") + "WITH DISTINCT b RETURN b.id AS id", [])
    expect(run, match + "WITH b ORDER BY b.id DESC LIMIT 2 RETURN DISTINCT b.id AS id", [{"id": 4}])

    topk = "MATCH (a:ReadSource)-[r:LINKED]->(b:ReadTarget) WHERE r.score >= 0 AND r.score <= 100 "
    _, ordered = query_work(run_ordered, node_log, topk + "RETURN r.seq AS seq ORDER BY r.score LIMIT 3",
                            [{"seq": 1}, {"seq": 2}, {"seq": 10}])
    fallback, ordered_fallback = query_work(
        run_ordered, node_log, topk + "RETURN r.seq AS seq ORDER BY r.score, r.seq LIMIT 3",
        [{"seq": 0}, {"seq": 1}, {"seq": 2}],
    )
    assert 4 <= ordered < 2050 and fallback == 2050 and ordered_fallback == 0, (ordered, fallback, ordered_fallback)
    one_bound, one_bound_ordered = query_work(
        run_ordered, node_log, topk.replace("r.score >= 0 AND r.score <= 100", "r.score > 7")
        + "RETURN r.seq AS seq, r.score AS score ORDER BY r.score LIMIT 5",
        [
            {"seq": 3048, "score": [True]},
            {"seq": 3047, "score": Date(2024, 10, 4)},
            {"seq": 3046, "score": "9"},
            {"seq": 3044, "score": 8},
            {"seq": 3045, "score": 8.5},
        ],
    )
    assert one_bound == 2050 and one_bound_ordered == 0, (one_bound, one_bound_ordered)
    print(f"  provider work: expansion record reads {ordinary} -> {exact}, ordered index entries {ordered}/2050", flush=True)


def rollback_readback(run, expected):
    rows = run("MATCH (n:RollbackDoc) RETURN n.id AS id, n.value AS value")
    assert sorted(rows, key=lambda row: row["id"]) == expected, rows


def statement_atomicity(run):
    query = Query(
        "UNWIND $rows AS row MERGE (n:RollbackDoc {id: row.id}) "
        "SET n.value = 10 / row.divisor RETURN count(n)",
        metadata={"hydradb.idempotency_key": "rollback-test"},
    )
    rows = [{"id": 601, "divisor": 2}, {"id": 602, "divisor": 2}, {"id": 603, "divisor": 0}]
    try:
        run(query, rows=rows)
    except Neo4jError as error:
        message = str(error).lower()
        assert "division by zero" in message or "divide by zero" in message, message
    else:
        raise AssertionError("zero divisor did not fail the SET expression")
    rollback_readback(run, ROLLED_BACK)
    expect(run, query, [{"count(n)": 3}], rows=[*rows[:2], {"id": 603, "divisor": 5}])
    rollback_readback(run, RETRIED)


def restart_readback(run, run_ordered):
    expect(run, "MATCH (n:Task {id: 199}) RETURN n.status", [{"n.status": "opened"}])
    collision_readback(run)
    expect_docs(run)
    first = Query(INVESTS, metadata={"hydradb.idempotency_key": "invests-1"})
    expect(run, first, [{"r.w": 1}], a=301, b=401)
    expect(run, "MATCH ()-[r:INVESTS]->() RETURN r.w", [{"r.w": 2}])
    type_count(run, run_ordered)
    rounded_avg(run)
    rollback_readback(run, RETRIED)


def read_structural_edge(run):
    rows = run("MATCH ()-[r]->() RETURN type(r), r.w")
    assert [row["r.w"] for row in rows if row["type(r)"] == "KNOWS"] == [4], rows


def merge_structural_edge(run):
    query = (
        "MATCH (a:Person {id: $a}) MATCH (b:Person {id: $b}) "
        "MERGE (a)-[r:KNOWS]->(b) SET r.w = coalesce(r.w, 0) + 1 RETURN r.w"
    )
    expect(run, query, [{"r.w": 5}], a=1, b=4)
    expect(run, "MATCH ()-[r:KNOWS]->() RETURN r.w, r.note", [{"r.w": 5, "r.note": "existing"}])


def result_or_hint(run, query, expected, hint, **parameters):
    try:
        rows = run(query, **parameters)
    except Neo4jError as error:
        assert hint in str(error), str(error)
        print(f"  rewrite: {hint}", flush=True)
        return False
    assert rows == expected, (query, rows, expected)
    return True


def shortest_path_diagnostics(run):
    for function, selector in [("shortestPath", "ANY"), ("allShortestPaths", "ALL")]:
        query = (
            "MATCH (a:Person {id: 1}), (b:Person {id: 4}) "
            f"RETURN length({function}((a)-[:KNOWS*]->(b)))"
        )
        result_or_hint(run, query, [{f"length({function}((a)-[:KNOWS*]->(b)))": 1}], f"MATCH {selector} SHORTEST")


def call_write_diagnostic(run):
    wrote = result_or_hint(
        run, "CALL { CREATE (:Doc {id: $id}) } RETURN 1", [{"1": 1}],
        "move the mutation to the top level", id=710,
    )
    expect(run, "MATCH (n:Doc {id: 710}) RETURN n.id", [{"n.id": 710}] if wrote else [])
    if not wrote:
        expect(run, "CREATE (:Doc {id: $id}) RETURN 1", [{"1": 1}], id=710)
        expect(run, "MATCH (n:Doc {id: 710}) RETURN n.id", [{"n.id": 710}])


def foreach_diagnostic(run):
    wrote = result_or_hint(
        run, "FOREACH (item IN [701] | CREATE (:Probe {id: item}))", [], "UNWIND <list> AS <item>",
    )
    expect(run, "MATCH (n:Probe {id: 701}) RETURN n.id", [{"n.id": 701}] if wrote else [])
    if not wrote:
        expect(run, "UNWIND [701] AS item CREATE (:Probe {id: item})", [])
        expect(run, "MATCH (n:Probe {id: 701}) RETURN n.id", [{"n.id": 701}])


def detach_delete_diagnostics(run):
    for left, right, weight in [
        ("(a:RollbackDoc {id: 602})", "(b:Person {id: 1})", 1),
        ("(a:Person {id: 1})", "(b:RollbackDoc {id: 601})", 2),
    ]:
        expect(run, f"MATCH {left} MATCH {right} MERGE (a)-[r:DELETE_PROBE]->(b) SET r.w = $w RETURN r.w",
               [{"r.w": weight}], w=weight)
    probe_edges = "MATCH ()-[r:DELETE_PROBE]->() RETURN r.w"
    deleted = result_or_hint(
        run, "UNWIND $rows AS row MATCH (n) WHERE n.id = row.id DETACH DELETE n", [],
        "MATCH (n {id: row.id}) DETACH DELETE n", rows=[{"id": 602}],
    )
    expect(run, "MATCH (n:RollbackDoc {id: 602}) RETURN n.id", [] if deleted else [{"n.id": 602}])
    if not deleted:
        assert sorted(row["r.w"] for row in run(probe_edges)) == [1, 2]
        expect(run, "UNWIND $rows AS row MATCH (n {id: row.id}) DETACH DELETE n", [], rows=[{"id": 602}])
        expect(run, "MATCH (n:RollbackDoc {id: 602}) RETURN n.id", [])
    expect(run, probe_edges, [{"r.w": 2}])
    expect(run, "MATCH (n:Person {id: 1}) RETURN n.id", [{"n.id": 1}])
    deleted_all = result_or_hint(run, "MATCH (n) DETACH DELETE n", [], "MATCH (n:Label) DETACH DELETE n")
    expect(run, "MATCH (n:RollbackDoc {id: 601}) RETURN n.id", [] if deleted_all else [{"n.id": 601}])
    if deleted_all:
        expect(run, "MATCH (n) RETURN count(n)", [{"count(n)": 0}])
        expect(run, EDGE_GROUPS, [])
    else:
        expect(run, "MATCH (n:RollbackDoc) DETACH DELETE n", [])
        expect(run, "MATCH (n:RollbackDoc) RETURN n.id", [])
        expect(run, "MATCH (n:Person {id: 1}) RETURN n.id", [{"n.id": 1}])
    expect(run, probe_edges, [])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bolt-port", type=int, required=True)
    parser.add_argument("--admin-port", type=int, required=True)
    parser.add_argument("--token-file", required=True)
    parser.add_argument("--byog-database", required=True)
    parser.add_argument("--ordered-database", required=True)
    parser.add_argument("--node-log", required=True)
    phase = parser.add_mutually_exclusive_group()
    phase.add_argument("--readback", action="store_true")
    phase.add_argument("--read-regressions", action="store_true")
    args = parser.parse_args()
    with open(args.token_file) as token_file:
        token = token_file.read().strip()
    with urlopen(f"http://127.0.0.1:{args.admin_port}/v1/cypher-engine", timeout=5) as response:
        engine = json.load(response)
    assert engine["configured"] == engine["effective"] == "datafusion", engine
    assert engine["mutation_atomicity"]["effective"] == "statement", engine
    print("engine=datafusion, atomicity=statement", flush=True)

    with GraphDatabase.driver(f"bolt://127.0.0.1:{args.bolt_port}", auth=("neo4j", token)) as driver:
        driver.verify_connectivity()

        def run_in(database, query, **parameters):
            with driver.session(database=database) as session:
                return [dict(record) for record in session.run(query, parameters)]

        run = partial(run_in, args.byog_database)
        run_ordered = partial(run_in, args.ordered_database)

        if args.read_regressions:
            checks = [round_stored_numbers, integer_negation_representations, seek_unwind_docs, delete_unwind_docs]
        elif args.readback:
            checks = [
                restart_readback, read_structural_edge, merge_structural_edge,
                call_write_diagnostic, foreach_diagnostic, mixed_key_lookup, detach_delete_diagnostics,
            ]
        else:
            checks = [
                merge_task, set_person, merge_docs, merge_edge, type_count,
                rounded_avg, cypher_read_semantics, read_optimizations, statement_atomicity, shortest_path_diagnostics,
            ]
        failures = 0
        for check in checks:
            try:
                if check is read_optimizations:
                    check(run, run_ordered, args.node_log)
                elif check in (type_count, restart_readback):
                    check(run, run_ordered)
                else:
                    check(run)
            except (AssertionError, Neo4jError, ValueError, KeyError) as error:
                failures += 1
                print(f"FAIL {check.__name__}: {error}", flush=True)
            else:
                print(f"PASS {check.__name__}", flush=True)
        print(f"{len(checks) - failures}/{len(checks)} checks passed", flush=True)
        return int(bool(failures))


if __name__ == "__main__":
    raise SystemExit(main())
