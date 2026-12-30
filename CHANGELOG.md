# Changelog

All notable changes to HydraDB are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Breaking changes

- **Trace sampler argument.** Setting `OTEL_TRACES_SAMPLER_ARG` without
  `OTEL_TRACES_SAMPLER` no longer changes HydraDB's default 5% sampling ratio.
  To configure a ratio, explicitly select `traceidratio` or
  `parentbased_traceidratio`.

### Fixed

- **OpenTelemetry trace sampling.** Honor standard `OTEL_TRACES_SAMPLER`
  selections and apply `OTEL_TRACES_SAMPLER_ARG` to ratio-based samplers.
  Unrecognized selectors retain HydraDB's default 5% sampler and emit a warning
  instead of sampling every trace. (#543)
- **Docker quickstart on Linux without sudo.** The README `docker run` now
  runs the node as your own user with one `.hydradb` mount, so it can read the
  `0600` token and you can delete everything it writes. The README also shows
  how to stop and remove it, and what the anonymous usage report sends and how
  to turn it off.
- **Source prerequisites.** The README lists LAGraph, a path without `sudo`,
  and the `*_LIB_DIR` overrides. `just native-check` names each missing
  library (now also LAGraph) and its fix.
- **Clearer CREATE and count errors.** A `CREATE` or `MERGE` node without an
  integer `id` now says that it needs an integer `id` property and shows an
  example. A bare variable in an expression, such as `WHERE n = 1`, names
  the variable instead of listing literal forms.
- **License metadata.** `LICENSE` is the plain ELv2 text, and the image label
  `org.opencontainers.image.licenses` is `Elastic-2.0`, not `NOASSERTION`.

## [0.6.0] - 2026-12-14

### Added

- Single-statement Bolt transactions for managed Neo4j driver APIs.
- DataFusion-backed Cypher reads and mutations, with the DataFusion engine in
  the openCypher conformance matrix.
- Untyped relationship patterns, element functions, and numeric SET expressions.
- Concurrent scope writes using SlateDB transactions.
- Opt-in CORS for the HTTP query API, set with `GRAPH_HTTP_CORS_ORIGINS`.

### Changed

- Official images set `GRAPH_CYPHER_ENGINE=experimental`. Set
  `GRAPH_CYPHER_ENGINE=legacy` to retain the previous engine selection.
- The quickstart and examples connect over Bolt with a Neo4j driver. The HTTP
  query API is unchanged.
- The proxy binary, image entrypoint and crates are named `hydradb-proxy`. Proxy
  settings use the `HYDRADB_PROXY_` prefix and proxy metrics the `hydradb_proxy_`
  prefix. Bolt `tx_metadata` keys use only the `hydradb.` prefix.
- Index, planner statistics and writer lease formats changed. Stores written by
  0.5.0 are not compatible; start 0.6.0 on a fresh store and re-import.
- Bound neighbor paging and shared scan accounting for limited traversals.
- Keep bounded property-range scans when planner statistics lack a property count.
- CSC-backed experimental expansion and cursor-based hop paging.
- Batched indexer change hints and clearer indexer processing metrics.
- Correct mutation clause barriers, dependent SET assignments, integer
  aggregation, and signed numeric literals.
- Preserve Bolt parameter privacy in preparation-failure logs.
- `cypher-compat.md` documents `IN`, `IS NULL` and `IS NOT NULL` in `WHERE`, and
  the source restriction on variable-length `MATCH`.
  ([issue 375](https://github.com/hydra-db/hydradb/issues/375),
  [issue 109](https://github.com/hydra-db/hydradb/issues/109))

### Fixed

- **Freshness errors are retryable.** The HTTP API returns `503` for freshness
  errors instead of a client error, so clients can retry.
  ([issue 122](https://github.com/hydra-db/hydradb/issues/122))
- **Corruption and sparse-kernel errors are classified.** These now return a
  server error class instead of a generic client error.
  ([issue 214](https://github.com/hydra-db/hydradb/issues/214))
- **UNION with comments.** A comment next to `UNION` no longer changes how the
  query is split, and `UNION` inside a string or after `$`, `.` or `:` is not
  treated as a separator.
  ([issue 372](https://github.com/hydra-db/hydradb/issues/372))
- **Indexer environment values.** `graph-indexer` trims its environment values
  and treats an empty value as unset, like `graph-node`.
  ([issue 263](https://github.com/hydra-db/hydradb/issues/263))
- **TCK aggregation rejects blocked verdicts.** A blocked layer fails the
  aggregate unless an earlier layer of the same case already failed.
  ([issue 408](https://github.com/hydra-db/hydradb/issues/408))
- **Public justfile lists only public tests.** `just ci` no longer runs empty
  test targets.
  ([issue 406](https://github.com/hydra-db/hydradb/issues/406))
- **Thread stack default.** The image sets `RUST_MIN_STACK=33554432`. Without
  it, a node could abort with `has overflowed its stack` on a normal write.
  ([issue 177](https://github.com/hydra-db/hydradb/issues/177))
- **Local store writes after a restart.** With `CLOUD_PROVIDER=local`, a node
  that was killed while it held the writer lease, or that took longer to stop
  than `docker stop` allows, could not write again: every write failed with
  `PutMode::Update not yet implemented by LocalFileSystem`, also after more
  restarts. The local store now does conditional updates itself, so the new
  process takes over the expired lease and writes continue (#318).
- **Bearer-token comparison no longer leaks token length.** The node's mutating
  control routes and the indexer's wake endpoint now hash both the supplied and
  configured tokens with SHA-256 before the constant-time comparison, matching
  the query transport's auth path. The previous raw byte comparison
  short-circuited on a length mismatch and so leaked the configured token's
  length through timing
  ([#316](https://github.com/hydra-db/hydradb/issues/316)).

## [0.5.0] - 2026-11-18

### Added

- **Owned relationship sets.** A native path for bounded relationship sets that
  are replaced atomically, with endpoint equality enforced on native merges so a
  set stays consistent with the vertices it connects.
- **Write latency breakdown.** A Cypher write reports where its time goes, with
  standalone writes and receipt commits charged to the apply phase.
- **Stuck-write stage reporting.** A write stage that keeps waiting past a
  threshold logs a warning carrying the trace id and scope, so a stalled
  mutation names the stage it is blocked in instead of silently reaching the
  runtime limit.

### Changed

- **Bound relationship expansion.** A bound or reused relationship is checked
  between its endpoints rather than expanded again, an anchored expansion seeks
  relationship equality by source, and the source seek carries the expansion's
  work contract and declines values the indexes cannot hold.
- **Ordered source rewrites.** The experimental Cypher engine normalizes
  connected comma patterns on an UNWIND's right side and collapses ordered id
  streams before physical planning, without reordering joins or hops.
- **Filtered query budgets.** Filtered iterators charge look-ahead to the query
  budget and preserve it across adaptive seeds, ordered windows prefilter
  through property indexes, and budgets gate on backend eligibility.
- **Write path.** Guarded delete discovery reads from the writer rather than a
  trailing snapshot.

## [0.4.0] - 2026-11-06

### Added

- **ISO GQL query surface.** The standard GQL dialect is parsed and planned
  alongside OpenCypher, sharing one engine and one storage path.
- **Bolt proxy.** A standalone proxy routes Bolt 5.x traffic across query nodes
  without linking the native graph libraries.
- **DataFusion execution.** A DataFusion-backed Cypher path, including list and
  map element access.
- **FalkorDB import.** A dedicated path for importing a FalkorDB dump into an
  object-store image.
- **Query telemetry.** Per-query telemetry with OTLP export in the server
  runtime.

### Changed

- **Experimental Cypher engine.** Batched vertex identity seeks, concurrent
  UNION arms, ordered relationship seeding, and bound-edge endpoint pushdown.
- **Read path.** Owner strong reads and firmer writer fencing on takeover.
- **Graph data science.** Degree and traversal procedures exercised at
  100M-edge scale.

### Notes

Exclusions are unchanged from 0.3.0 (internal documentation, benchmark and
parity scripts, test suites, the Jepsen suite, the Quint specification models,
the Typst/interactive textbook, CI workflows, and editor/agent tooling).

## [0.3.0] - 2026-10-22

### Added

- **FalkorDB import.** A bounds-checked decoder for FalkorDB Redis `DUMP`
  payloads (`falkordb-rdb`) and a deterministic identity and scope resolver
  (`falkor-dump-import`), with `inspect` / `scan` and `plan` / `import` tools for
  migrating an existing FalkorDB graph into an object-store image.
- **Offline graph images.** A canonical key/value encoder for building a durable
  graph image out of band, emitting only durable graph state for bulk load and
  import.
- **Published planner statistics.** Per-(scope, cell) cardinality counts the
  indexer derives from index keys alone and publishes next to the store, so the
  planner can cost reads without a dedicated statistics key. Backed by a new
  lease-owned, forward-only object-publication protocol (`object-publication`).
- **Degree procedure.** `CALL algo.degree(...)` returns the relationship degree
  of every vertex with a label from compiled topology, without materialising
  each relationship record.
- **Engine capability checks.** The isolated Cypher engine can now report
  whether it can run a logical or physical plan without opening storage, so a
  router can decide before committing a request to it.
- **Create-only PUT conformance.** Object stores are checked for honouring
  create-only PUTs, the primitive WAL fencing relies on, so a non-conforming
  S3-compatible layer is reported rather than silently clobbering an
  acknowledged WAL object.

### Changed

- **Test code fully excluded.** The inline test modules that still shipped in
  0.2.0 are gone; the public tree is now source only, matching the exclusion
  policy below.

### Notes

Exclusions are unchanged from 0.2.0 (internal documentation, benchmark and
parity scripts, test suites, the Jepsen suite, the Quint specification models,
the Typst/interactive textbook, CI workflows, and editor/agent tooling). As of
this release the test suites are excluded in full.

## [0.2.0] - 2026-09-28

Initial public release of HydraDB, an object-store-native distributed graph
database written in Rust. S3-compatible object storage is the durable source of
truth; query nodes and indexers hold only disposable local state, so they can be
replaced or scaled without moving the graph.

### Added

- **Object-store durability.** Graph records, WALs, manifests, and immutable
  traversal indexes persist to S3-compatible storage on SlateDB.
- **Snapshot-consistent reads.** Every query runs against one pinned SlateDB
  snapshot; indexed traversal combines a compiled CSC generation with its
  visible WAL overlay.
- **OpenCypher queries.** A practical OpenCypher subset for graph reads and
  mutations, plus native path procedures.
- **Graph-native execution.** Planner support for property indexes, reverse
  adjacency, sparse traversal, and SuiteSparse GraphBLAS where appropriate.
- **Familiar clients.** Neo4j-compatible connectivity over Bolt 5.x and a typed
  JSON / streaming NDJSON HTTPS query API.
- **Safe writer handoff.** Object-store CAS leases select the active writer per
  cell; SlateDB writer epochs fence stale writers.
- **Independent compute.** Query nodes and indexers scale separately and rebuild
  their local caches from durable state.
- **Bounded server runtime.** Authentication, authorization, deadlines, result
  limits, backpressure, cancellation, cache budgets, metrics, and traces.
- **Deployment.** Dockerfile for the `graph-node` and `graph-indexer` images and
  a Helm chart for Kubernetes; MinIO-based local harnesses.
- **Docs.** `README.md`, `USING-HYDRADB.md`, and `architecture.md`.

### Notes

This is a public source snapshot. Internal-only material is intentionally
excluded: internal documentation (bug post-mortems, experiment/plan/review/runbook
notes, formal-methods notes), benchmark scripts, test suites, the Jepsen suite,
the Quint specification models, the Typst/interactive textbook, CI workflows, and
editor/agent tooling configuration. Full source and the three public-facing docs
above are included.

[Unreleased]: https://github.com/hydra-db/hydradb/compare/v0.6.0...HEAD
[0.6.0]: https://github.com/hydra-db/hydradb/compare/v0.5.0...v0.6.0
[0.5.0]: https://github.com/hydra-db/hydradb/compare/v0.4.0...v0.5.0
[0.4.0]: https://github.com/hydra-db/hydradb/compare/v0.3.0...v0.4.0
[0.3.0]: https://github.com/hydra-db/hydradb/compare/v0.2.0...v0.3.0
[0.2.0]: https://github.com/hydra-db/hydradb/releases/tag/v0.2.0
