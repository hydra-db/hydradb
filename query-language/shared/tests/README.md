# Query-language test index

Shared query-language integration tests live physically in this directory.
GQL-specific conformance tests live in the sibling `gql/` tree. Their owning
crate manifests declare explicit `[[test]]` targets, so Cargo and GitHub Actions
compile each test with the correct crate dependencies and feature flags.

## Conformance and feature matrix

| Test | Location | Contract |
|---|---|---|
| GQL behavior and GQLSTATUS | `query-language/gql/tests/engine/gql_conformance.rs` | Results, null behavior, syntax rules, and exception conditions by ISO GQL subclause. |
| Feature matrix generator | `query-language/gql/tests/engine/gql_features.rs` | Probe results and generation of `query-language/gql/features.md`. |
| Mandatory grammar ledger | `query-language/gql/tests/engine/gql_features/grammar.rs` | Mandatory productions and the feature row that covers each production. |
| Rules ledger | `query-language/gql/tests/engine/gql_features/rules.rs` | Syntax Rules, General Rules, diagnostics, extensions, deviations, and known gaps. |
| Shared conformance fixture | `query-language/shared/tests/engine/common/compat.rs` | Graph data used by GQL feature and conformance tests. |
| Layered openCypher TCK | `query-language/shared/tests/conformance.rs` | Parser, semantics, execution, and diagnostics verdicts for the pinned official corpus on legacy, experimental, and DataFusion. |
| HydraDB declarative cases | `query-language/cypher/cases/` | Checked-in supplemental lifecycle contracts for legacy and experimental. |

## Engine integration tests

All standalone engine integration tests live in `query-language/shared/tests/engine/`. This
includes clause, expression, planning, storage-adapter, budget, profiling, and
statistics behavior. The `common/` directory and the statistics golden file
are shared support assets for those targets.

### Declarative migration and retained ownership

The 41 shared targets declared by `crates/cypher-engine/Cargo.toml` remain
separate runnable targets. General language results and errors are candidates
for local declarative cases or equivalent official openCypher cases. Explicit
`GROUP BY`, `LET`/`FILTER`, and pattern-local `WHERE` require separately tagged
Cypher 25/GQL extension cases, not official openCypher credit. GQL's own tests
and feature/rules ledgers remain independent.

The intended `coverage-migration.json` ledger tracks the original package,
target, path, function and assertion contract, fixture and dialect, applicable
adapters and layers, retained obligations, provisional replacement namespace,
and disposition. A provisional namespace is not an executed replacement case.
Use `retained` for bespoke obligations and `dual-covered` for migration
candidates while the original remains. Mark an assertion `migrated` only after
the replacement actually executes on every required adapter and layer and
preserves query text, dialect, fixture shape, typed parameters, columns, row
multiplicity, ordering, result or error, diagnostic phase, and adapter path.
Skipped cases and accepted divergences cannot replace passing assertions.
Map actual stable case IDs and report provenance before removing an assertion.

Mixed functions must be reviewed assertion by assertion: a result case does
not replace a plan-shape, storage-request, budget, or diagnostic check in the
same function. Preserve planner/operator shape, statistics, budgets, storage
probes, hydration, copy measurements, windows, relationship identity,
profiling, runtime routing, protocol, observability, parity, and application
regression checks in their bespoke owners. In particular, retain the budget
and long-walk checks in `unbounded_variable_length`, the scaled cardinality
check in `dedup`, and the plan/backend checks in `first_query`.

Never combine the 41 targets into one corpus process: `iteration_record_copies`
declares a global allocator, and measurements and failures depend on process
isolation. Full lifecycle cases likewise need a fresh graph and session per
scenario and adapter; setup and control steps run in order within that session.

## Parser and lowering

| Test | Location | Contract |
|---|---|---|
| Cypher 25 and GQL overlay lowering | `query-language/shared/tests/parser/cypher25.rs` | Typed AST output, precedence, overlay syntax, and refusal buckets for unimplemented constructs. |

`crates/cypher-parser-antlr/build.rs` performs build-time overlay validation.
It fails the parser build when an overlay directive is invalid or its grammar
rule moves or disappears. `just test-cypher` exercises that validation while
generating the parser. GitHub Actions runs the same parser crate tests on every
pull request.

## Protocol harnesses

| Test | Location | Contract |
|---|---|---|
| Live A/B and compatibility harnesses | `query-language/shared/scripts/` | Real-node Bolt and HTTP parity, focused protocol regressions, EXPLAIN, and metrics. |

## Commands

Run all commands from the repository root:

```bash
just test-cypher                    # shared AST and parser
just test-cypher-engine             # engine tests and Clippy
just test-cypher-engine --test iteration_record_copies # isolated target
just test-experimental-cypher       # root package with server features
just test-cypher-engine-ab          # A/B client and protocol harness self-tests
just test-neo4j-oracle              # offline oracle checks
just tck-harness /path/to/tck/features
just tck-local                      # checked-in HydraDB declarative cases
just tck-run legacy /path/to/tck/features /var/tmp/tck-shards/legacy
just tck-run experimental /path/to/tck/features /var/tmp/tck-shards/experimental
just tck-run datafusion /path/to/tck/features /var/tmp/tck-shards/datafusion
just tck-aggregate /var/tmp/tck-shards /var/tmp/tck-aggregate
```

Regenerate the feature matrix after a feature-table change:

```bash
GQL_FEATURES_WRITE=1 just test-cypher-engine --test gql_features
```

This directory owns the shared standalone engine and parser targets. The sibling GQL
tree owns its standalone conformance and feature-ledger targets.
