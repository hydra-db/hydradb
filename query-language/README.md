# Query-language support assets

This directory owns language-specific tests, grammar inputs, compatibility data,
and executable support tools. Production parser, planner, executor, runtime, and
client code remains in its owning crates and modules.

## Layout

| Directory | Ownership |
|---|---|
| `gql/` | ISO GQL feature matrix, rules ledger, deviations, additive grammar overlays, and conformance tests. |
| `cypher/` | Cypher 25 grammar snapshots, compatibility guide, parity matrix, Neo4j oracle, and Cypher examples. |
| `shared/` | Engine integration tests, shared fixtures, parser lowering tests, and live A/B harnesses used across GQL and Cypher. |

GitHub workflow definitions remain under `.github/workflows/`. Crate-specific
README files remain with their owning crates.

## Cargo ownership

Tests and examples outside a package directory use explicit paths in the owning
`Cargo.toml`. Add a matching `[[test]]` or `[[example]]` entry whenever a new
standalone source file is added here.

Run the repository `just` recipes from the repository root. Do not invoke bare
Cargo commands for normal builds or tests.

## Behavioral and implementation coverage

Declarative Cypher cases should own reusable language contracts: query and
fixture, parameters, columns, typed values, multiplicity, ordering, and
expected errors. Official openCypher scenarios and local Cypher 25/GQL
extensions are separate sources of evidence; neither changes the ISO GQL
feature and rules ledgers. Parser acceptance alone is not execution evidence.

Keep implementation-specific Rust tests for plans, storage, resource budgets,
profiling, allocator measurements, protocol behavior, and regressions. A matching
declarative result does not replace those obligations. The migration rules and
focused target commands are in [the shared test index](shared/tests/README.md).
