# Cypher compatibility

This document defines what Cypher compatibility means in HydraDB and where to find current evidence.

It is a capability guide, not a query catalog. Exact queries belong in executable cases and generated reports.

## Compatibility contract

HydraDB treats compatibility as four independent verdicts:

| Layer | Passing proves |
| --- | --- |
| Parser | The selected grammar accepts or rejects the source text correctly. |
| Semantics | Names, scopes, parameters, types, and query meaning prepare correctly. |
| Execution | The production runtime returns the expected typed rows and graph effects. |
| Diagnostics | Invalid or unsupported queries return the expected failure classification. |

Parser acceptance alone does not mean that HydraDB can execute a query.

A feature is supported only when the applicable layers pass through a production adapter. Results must preserve values, types, nulls, multiplicity, ordering, graph effects, and diagnostics.

## Evidence hierarchy

Use these sources in this order:

1. The pinned openCypher TCK corpus defines canonical language scenarios.
2. HydraDB declarative cases define product-specific behavior not present in the TCK.
3. Production-adapter reports show legacy and experimental runtime results.
4. Exact divergence and capability policies record reviewed differences.
5. Specialized tests verify planner, storage, protocol, performance, and observability contracts.
6. This document explains the model and points to that evidence.

Do not add an exact query inventory to this document. Add or update an executable case instead.

## Pinned language corpus

The openCypher corpus pin and integrity metadata live in:

- [`tck/upstream.lock.json`](tck/upstream.lock.json)

The harness verifies the repository URL, commit, corpus path, license, digest, file count, scenario-definition count, and byte count. The checkout must be detached from moving branches.

The generic harness lives in:

- [`../shared/harness/`](../shared/harness/)

HydraDB-specific declarative cases live in:

- [`cases/hydradb.feature`](cases/hydradb.feature)

## Runtime routes

`GRAPH_CYPHER_ENGINE=legacy|experimental|datafusion` selects the query engine over
the same authoritative SlateDB graph storage. Unset, it is `experimental` when the
node is built with the `experimental-cypher-engine` feature and `legacy` otherwise;
DataFusion is opt-in and requires the `datafusion-cypher-engine` build feature.

```text
public query / QueryContext
  |
  +-- legacy ----------------------> libcypher parsing and legacy execution
  |
  +-- experimental
        |
        +-- supported mutation ----------> canonical shared mutation route
        +-- supported native path CALL --> native path implementation
        +-- ordinary read ---------------> Cypher 25 AST
                                            -> logical and physical planning
                                            -> GraphShard storage adapter
                                            -> typed result
```

The experimental engine does not provide a separate mutation engine. Supported writes use the canonical shared mutation route.

There is no silent experimental-to-legacy fallback for ordinary reads. Unsupported reads must fail with an explicit diagnostic.

Direct shard paging and public Bolt or HTTP cursors have separate contracts. Support in one route does not imply support in every route.

### DataFusion opt-in

Build the server with `just build-datafusion-node`, then set
`GRAPH_CYPHER_ENGINE=datafusion` when starting it with the normal server
configuration. A build without the feature rejects this selection. DataFusion
uses the graph-provider contracts over the shared SlateDB store; it is not a
storage-backend switch, and existing graph data needs no migration.

DataFusion has its own supported subset. The legacy/experimental capability
families and TCK reports below do not qualify DataFusion. Known rejected shapes
include `DETACH DELETE` and multi-row mutations whose multiple clauses require
clause-major execution. Rejection happens before durable effects; unsupported
syntax or capabilities are not permission to silently redispatch work after
execution starts. DataFusion scan negotiation remains a separate follow-up.

`GRAPH_CYPHER_MUTATION_ATOMICITY` accepts `legacy_chunked` (the compatibility
default) or `statement`. Statement atomicity aborts uncommitted effects on
failure. Chunked execution can retain completed checkpoints, action identities,
and saved RETURN rows for an exact retry. An in-progress receipt must resume on
its originating engine; a completed receipt can be resolved across engines.
Legacy same-engine retry behavior is unchanged.

Roll back routing for new requests separately from binary rollback. After a v5
receipt is written, retain a v5-capable decoder for outstanding retry keys;
receipts do not automatically expire. A v4-only binary cannot resume or replay
those keys safely. Do not delete receipts while callers can still retry them.

## Current capability families

The executable suite covers these language families. Coverage of a family does not imply support for every combination.

| Family | Compatibility scope |
| --- | --- |
| Graph matching | Node patterns, fixed relationships, supported variable-length traversal, multiple patterns, and optional matching. |
| Filtering | Boolean predicates, comparisons, null tests, supported string predicates, property filters, and supported pattern-local predicates. |
| Projection and scope | `RETURN`, `WITH`, aliases, star projection, scope narrowing, ordering, pagination, and distinct projection. |
| Row composition | `UNION`, `UNION ALL`, `UNWIND`, list values, and supported clause combinations. |
| Aggregation | Supported aggregate functions, grouping, distinct inputs, empty-input behavior, and grouped ordering or pagination. |
| Scalar values | Nulls, booleans, exact integers, floating-point values, Unicode strings, lists, maps, nodes, relationships, and paths. |
| Scalar expressions | Supported arithmetic, conversions, string functions, list operations, `CASE`, `LET`, and `FILTER`. |
| Mutations | Supported `CREATE`, `MERGE`, `SET`, `REMOVE`, `DELETE`, and `DETACH DELETE` shapes through the shared mutation route. |
| Native procedures | Supported `algo.SPpaths`, `algo.SSpaths`, and `algo.MSpaths` forms through the dedicated native path route, and the Graph Data Science calls below. |
| Errors | Syntax, semantic, capability, execution, timeout, cancellation, and parameter diagnostics. |
| Graph effects | Node, relationship, label-assignment, and property additions or removals. |

Read the current reports before claiming support for a specific construct or combination.

## Known compatibility boundaries

The following boundaries are intentional and must remain visible:

- The Cypher 25 grammar recognizes syntax that the planner or executor may not support.
- The legacy route uses openCypher parsing and has different supported shapes.
- Experimental reads use the Cypher 25 preparation and execution path.
- Mutations use the shared production mutation implementation.
- Native path procedures are not general `CALL` or APOC support.
- Composite and null query parameters depend on production adapter capability.
- Query budgets, scan limits, row limits, byte limits, cancellation, and timeouts are part of compatibility.
- Variable-length traversal follows trail semantics in the experimental engine.
- Legacy reachability can differ from trail multiplicity on cyclic or multi-path graphs.
- A path self-loop has no direction verdict when the production payload does not preserve traversal orientation.
- Direct paging can support fewer shapes than public client cursors.
- A listening service is not compatibility evidence; a typed round trip is required.

## Graph Data Science calls

The projection and centrality calls the Neo4j `graphdatascience` Python client issues run on the native procedure route, with parameters or literal arguments and an optional `YIELD`:

- `gds.version()`, as `RETURN gds.version()`.
- `gds.debug.arrow()`, which reports Arrow as disabled, so the client sends everything over Bolt.
- `gds.graph.project(name, nodeProjection, relationshipProjection, config)`, with the config optional. Nodes are a label, a list of labels, `'*'`, or a label map. Relationships are a type, a list, `'*'`, or a map giving each type an orientation of `NATURAL`, `REVERSE` or `UNDIRECTED`.
- `gds.graph.exists(name)`, as a procedure or a function.
- `gds.graph.drop(name, failIfMissing)`, with one name or a list.
- `gds.pageRank.stream(name, config)`, using `maxIterations`, `dampingFactor` and `tolerance`.
- `gds.betweenness.stream(name, config)`, using `samplingSize` and `samplingSeed`.

These boundaries hold:

- A projection is a durable record in the cell, so any node can answer for it. Project and drop are writes and run on the cell's writer.
- Results come from each relationship type's published index generation only, without writes made since. A type with no generation yet is refused with `no index generation for type <T> yet`.
- `'*'` nodes are the endpoints of the projected relationships. A label projection also includes isolated members.
- Parallel relationships collapse to one edge. An undirected relationship counts twice in `relationshipCount`, as in GDS.
- PageRank is `LAGr_PageRank`. Its scores use LAGraph's normalization, not GDS's raw scale: they sum to 1, are computed in FP32, and a sink's rank is spread over every vertex. `tolerance` bounds the L1 change of the whole score vector between iterations.
- PageRank that has not converged by `maxIterations` is refused with `pagerank did not converge in <N> iterations at tolerance <t>`, counted under the `not_converged` failure reason. GDS returns those scores with `didConverge` false; LAGraph frees them.
- Betweenness counts ordered source and target pairs. Without `samplingSize` it samples min(vertex count, 512) sources with `samplingSeed` 0 unless a seed is given. Exact is opt-in: a `samplingSize` at or above the vertex count uses every vertex, bounded only by the query deadline.
- Stream results are capped at the node's `max_query_result_vertices` rows, which `GRAPH_MAX_QUERY_RESULT_VERTICES` sets on graph-node (`runtime.maxQueryResultVertices` in the chart) and which defaults to 100,000.
- Refused by name: node or relationship properties, aggregation, Cypher projections, `relationshipWeightProperty`, `sourceNodes`, a scaler other than `NONE`, `nodeLabels` and `relationshipTypes` filters other than `'*'`, and every other `gds.*` procedure or function, with Neo4j's own wording for an unknown name.
- No released client connects unmodified without the proxy change that accepts single-statement Bolt transactions and a `Neo4j/` server agent. From 1.16 on, 2.x included, the client sends `gds.version()` and other functions in explicit transactions. Releases up to 1.17 need the 5.x Neo4j driver, which refuses a server agent not starting `Neo4j/`. Transactions stay one statement each: there is no multi-statement transaction support.
- The 2.x client also runs `dbms.components()` unless it is constructed with `aura_ds=False`, and that call is not supported.

## Reviewed differences

Exact expected failures live in:

- [`tck/divergences.json`](tck/divergences.json)
- [`tck/divergences.schema.json`](tck/divergences.schema.json)

Explicit unsupported production capabilities live in:

- [`tck/capabilities.json`](tck/capabilities.json)
- [`tck/capabilities.schema.json`](tck/capabilities.schema.json)

Policy entries identify immutable cases and exact observed evidence. Wildcards, stale entries, changed signatures, missing observations, and unexpected passes fail aggregation.

Do not use policy files to hide infrastructure failures, process timeouts, cleanup failures, skipped verdicts, or incomplete inventories.

## Specialized tests

The TCK is the canonical language suite, but it does not replace every specialized test.

Keep focused tests for:

- parser and AST invariants;
- logical and physical plan shape;
- storage requests, indexes, snapshots, and transaction behavior;
- resource accounting and cancellation;
- Bolt and HTTP encoding;
- bookmarks, routing, and paging;
- metrics, tracing, and observability;
- performance and bounded-work guarantees;
- regressions that require internal state or fault injection.

The migration ledger lives in:

- [`../shared/tests/coverage-migration.json`](../shared/tests/coverage-migration.json)

Mark an old test `migrated` only after an equivalent declarative case preserves its assertions. Remove the duplicate test in the same change. Leave specialized tests `retained` when the structured suite cannot observe their contract.

## Implementation map

| Layer | Primary implementation |
| --- | --- |
| Cypher 25 grammar | [`grammar/`](grammar/) and [`../../crates/cypher-parser-antlr/`](../../crates/cypher-parser-antlr/) |
| Shared AST | [`../../crates/cypher-ast/`](../../crates/cypher-ast/) |
| Experimental planning and execution | [`../../crates/cypher-engine/`](../../crates/cypher-engine/) |
| Experimental root preparation | [`../../src/query/experimental_cypher.rs`](../../src/query/experimental_cypher.rs) |
| Legacy parsing and lowering | [`../../src/query/opencypher.rs`](../../src/query/opencypher.rs) |
| Runtime dispatch | [`../../src/shard/query.rs`](../../src/shard/query.rs) |
| Graph writes | [`../../src/shard/write.rs`](../../src/shard/write.rs) and [`../../src/shard/write_pipeline.rs`](../../src/shard/write_pipeline.rs) |
| Production adapter | [`../shared/tests/conformance_support/`](../shared/tests/conformance_support/) |
| Client protocols | [`../../src/client/`](../../src/client/) |
| Shared diagnostics | [`../../crates/cypher-ast/src/failure.rs`](../../crates/cypher-ast/src/failure.rs) and [`../../src/core/error.rs`](../../src/core/error.rs) |

Follow the complete call path before editing a layer. Do not hand-edit generated parser output.

## Adding or changing compatibility

For each change:

1. Identify the first failing compatibility layer.
2. Add a canonical TCK case or a HydraDB declarative case.
3. Run the case through every applicable production adapter.
4. Implement the complete runtime path.
5. Add negative, boundary, and graph-effect assertions.
6. Keep specialized internal tests when they verify additional contracts.
7. Regenerate exact policies only for intentional reviewed differences.
8. Run the complete pinned corpus before changing compatibility claims.

A compatibility change is incomplete if it only updates grammar recognition, an isolated planner, or prose.

## Validation commands

Run builds and tests through `just`.

```bash
# Generic harness, full pinned import, migration ledger, and script regressions.
just tck-harness /path/to/openCypher/tck/features

# Checked-in HydraDB declarative cases through both production adapters.
just tck-local

# Complete isolated runs, one per engine under a fresh shared parent directory.
just tck-run legacy /path/to/openCypher/tck/features /var/tmp/tck-shards/legacy
just tck-run experimental /path/to/openCypher/tck/features /var/tmp/tck-shards/experimental
just tck-run datafusion /path/to/openCypher/tck/features /var/tmp/tck-shards/datafusion

# Strict dual-engine policy gate over the parent directory holding all three reports.
just tck-aggregate /var/tmp/tck-shards /var/tmp/tck-aggregate

# Relevant repository verification.
just fmt-check
just clippy-opencypher
just check-all-features
just test
just test-experimental-cypher
```

The aggregate searches the parent directory recursively and requires one report
and one inventory for each of the three engines, so `tck-local` stays separate.
The aggregate summary counts one verdict per step and layer, which is not the
same as fully passing cases per engine; see the
[TCK reporting guide](tck/README.md#cases-lifecycle-and-reports) for how the
two totals differ.

Generated reports include deterministic JSON, JSONL, JUnit, inventories, and summaries. CI uploads them as workflow artifacts. Do not commit generated report files.

## Pull request requirements

A Cypher compatibility pull request must state:

- the affected compatibility layers;
- the applicable runtime routes;
- the canonical cases added or changed;
- the specialized tests retained or migrated;
- the complete-corpus result for each engine;
- any exact reviewed divergence or unsupported capability change;
- the commands and public workflows that passed.

Do not claim complete Cypher, openCypher, Neo4j, or FalkorDB compatibility from selected examples. Claim only the behavior proved by the current executable evidence.
