# HydraDB

[![OpenCypher TCK](https://github.com/hydra-db/hydradb/actions/workflows/opencypher-tck.yml/badge.svg)](https://github.com/hydra-db/hydradb/actions/workflows/opencypher-tck.yml)
[![Release](https://img.shields.io/github/v/release/hydra-db/hydradb?sort=semver)](https://github.com/hydra-db/hydradb/releases)
[![License: ELv2](https://img.shields.io/badge/license-ELv2-blue.svg)](LICENSE)
[![Rust 1.99+](https://img.shields.io/badge/rust-1.99%2B-orange.svg)](rust-toolchain.toml)
[![Benchmarks](https://img.shields.io/badge/benchmarks-live-brightgreen.svg)](https://hydra-db.github.io/benchmark/)
[![Discord](https://img.shields.io/badge/Discord-join-5865F2?logo=discord&logoColor=white)](https://discord.gg/HcBKJHXmnu)

## Which HydraDB do you want?

| | Hosted HydraDB | Graph engine (this repository) |
|---|---|---|
| Use it for | Memory and document search in an app or coding agent | Running an OpenCypher graph database yourself |
| Account needed | No. Start on a claimable database and claim it later to keep it | No |
| You need | Node.js 18+ | Docker, or Rust to build from source |
| Start | `npx -y @hydradb/setup@latest init -y --agent generic --claimable --email <address>` | [Run with Docker](#run-with-docker) |

"Set up HydraDB" on its own can mean either one, so a coding agent should offer
both and let the person choose.

### Start with hosted HydraDB

Run this in your project's folder. `--agent` also takes `claude-code`, `codex`,
`cursor`, `vscode`, `gemini` and others. Use your own email address, because only
you can claim the database:

```bash
npx -y @hydradb/setup@latest init -y --agent generic --claimable --email <address>
npx -y @hydradb/setup@latest doctor   # stores a test note and finds it again
```

- **What it makes:** a **claimable database** on HydraDB's cloud, with $25 of
  usage. Its key goes in your env file. The tool also installs the HydraDB SDK
  and adds HydraDB instructions for your agent.
- **What is sent:** the database's name, a random ID for this computer, the
  `--agent` name, and the email address. After that, only what you add to the
  database and the searches you run.
- **Keeping it:** setup prints a claim link, and HydraDB emails it to you. Open it
  and sign in with that address, and the database is yours, with the same data
  and key.
- **If nobody claims it:** it is deleted with its data after 3 days.
- **Already have an account?** Use `--account` instead of `--claimable --email <address>`.
- **Restricted network?** Allow `registry.npmjs.org` and `api.hydradb.com`.

The tool is [open source](https://github.com/hydra-db/hydradb-setup), and the
[full guide](https://docs.hydradb.com/get-started/prompt.md) covers the rest.

## The graph engine

HydraDB is an object-store-native distributed graph database written in Rust.
It pairs durable graph storage on SlateDB with snapshot-consistent OpenCypher
queries, GraphBLAS traversal, Neo4j-compatible Bolt, and an HTTPS query API.
S3-compatible storage is the source of truth; query nodes and indexers hold
only disposable cache in memory and on local SSD, so they scale and restart
without moving the graph.

HydraDB is source-available under the [Elastic License 2.0 (ELv2)](LICENSE).

Join the community on [Discord](https://discord.gg/HcBKJHXmnu). Contributions
start with an approved issue; see [CONTRIBUTING.md](CONTRIBUTING.md).

HydraDB is an object storage graph database: a graph database on S3-compatible
object storage.

**Links:** [hydradb.com](https://hydradb.com) ·
[docs.hydradb.com](https://docs.hydradb.com) ·
[benchmarks](https://hydra-db.github.io/benchmark/) ·
[GitHub](https://github.com/hydra-db/hydradb)

## What HydraDB is

HydraDB stores vertices, labels, typed relationships, and properties on both,
and queries them with a practical OpenCypher subset. Clients connect with
Bolt 5.x drivers or the typed JSON and streaming NDJSON HTTP API. Traversal can
use SuiteSparse GraphBLAS on a pinned snapshot.

## How HydraDB stores a graph on S3

The durable graph lives in S3-compatible object storage. SlateDB holds the WAL,
manifests, and SSTs; writer leases and immutable CSC index generations sit in
the same object store. Graph records are SlateDB keys, not one object per vertex
or edge. `graph-node` and `graph-indexer` keep only a disposable cache in memory
and on local SSD. See [architecture.md](architecture.md).

## Quickstart

This runs the graph engine yourself. For the hosted service, see
[Start with hosted HydraDB](#start-with-hosted-hydradb).

Run the published image, `ghcr.io/hydra-db/hydradb`, with the commands in
[Run with Docker](#run-with-docker), or build from source and
[run a local node](#run-a-local-node). A local development node listens on Bolt
`127.0.0.1:7687`, HTTP `127.0.0.1:8443`, and admin `127.0.0.1:9090`.

## HydraDB at a glance

| Property | Value |
|---|---|
| Product | Object-store-native distributed graph database written in Rust |
| Durable storage | S3-compatible object storage via SlateDB |
| Compute | `graph-node` and `graph-indexer`, with disposable memory and SSD cache |
| Queries | Practical OpenCypher subset, plus `algo.SPpaths`, `algo.SSpaths`, `algo.MSpaths`, `algo.degree` |
| Clients | Bolt 5.x drivers; JSON and streaming NDJSON over HTTP |
| Reads | One pinned SlateDB snapshot per query |
| License | Source-available, Elastic License 2.0 (ELv2) |
| Source build | Rust 1.99+ |

## Why HydraDB

- **Object-store durability.** Graph records, WALs, manifests, and immutable
  traversal indexes live in S3-compatible storage.
- **Independent compute.** Query nodes and indexers scale separately and rebuild
  their local caches from durable state.
- **Safe writer handoff.** Object-store CAS leases pick the active writer per
  cell; SlateDB writer epochs fence stale writers.
- **Consistent reads.** Every query runs against one pinned SlateDB snapshot,
  combining a compiled CSC generation with its visible WAL overlay.
- **Graph-native execution.** Property indexes, reverse adjacency, sparse
  traversal, and SuiteSparse GraphBLAS.
- **Familiar clients.** Neo4j drivers over Bolt 5.x, or the typed JSON and
  streaming NDJSON HTTP API.
- **Bounded operation.** Auth, deadlines, result limits, backpressure,
  cancellation, cache budgets, metrics, and traces are part of the runtime.

## Architecture

```mermaid
flowchart LR
    C["Applications<br/>Neo4j drivers or HTTPS"]
    SVC["Service or load balancer"]

    subgraph Q["Query tier"]
        Q1["graph-node"]
        Q2["graph-node"]
        QN["graph-node"]
    end

    subgraph I["Indexing tier"]
        IX1["graph-indexer"]
        IXN["graph-indexer"]
    end

    CACHE["Disposable memory and SSD cache"]
    STORE["S3-compatible object storage<br/>WAL, SSTs, leases, CSC generations"]

    C --> SVC
    SVC --> Q1
    SVC --> Q2
    SVC --> QN
    Q1 <--> CACHE
    Q2 <--> CACHE
    QN <--> CACHE
    Q1 <--> STORE
    Q2 <--> STORE
    QN <--> STORE
    IX1 <--> STORE
    IXN <--> STORE
```

Query nodes serve reads and canonical mutations. Indexer workers build immutable
CSC generations asynchronously and publish them through atomic object-store
pointers. Readers stay correct when an index is absent or behind because the
visible WAL tail is applied to the indexed base. See
[architecture.md](architecture.md) for the full design.

## Getting Started

### Run with Docker

The published image needs no Rust toolchain or native libraries. Each release
pushes `ghcr.io/hydra-db/hydradb` for `linux/amd64` and `linux/arm64`, tagged
`latest`, the version (`0.6.0`, `0.6`, `0`), and `sha-<commit>`. Its entrypoint
is `graph-node`. Use `0.5.0` or later: a `0.4.x` node can abort with
`has overflowed its stack` on a normal write unless you pass
`-e RUST_MIN_STACK=33554432`
([issue 177](https://github.com/hydra-db/hydradb/issues/177)). A single
plaintext development node on a local directory:

```bash
mkdir -p .hydradb/store .hydradb/cache
printf '%s\n' 'local-development-token-32-bytes' > .hydradb/auth-token
chmod 600 .hydradb/auth-token

docker run -d --name hydradb --user "$(id -u):$(id -g)" \
  -p 127.0.0.1:7687:7687 -p 127.0.0.1:8443:8443 -p 127.0.0.1:9090:9090 \
  -v "$PWD/.hydradb:/hydradb" \
  -e CLOUD_PROVIDER=local -e LOCAL_PATH=/hydradb/store \
  -e GRAPH_DATA_CACHE_DIR=/hydradb/cache \
  -e GRAPH_NAMESPACE=default -e GRAPH_ID=default \
  -e GRAPH_CELL_ID=cell-0 -e GRAPH_CELLS=cell-0 -e GRAPH_NODE_ID=node-0 \
  -e GRAPH_ADVERTISED_BOLT_ADDR=127.0.0.1:7687 \
  -e GRAPH_BOLT_NODE_ADDRESSES=node-0=127.0.0.1:7687 \
  -e GRAPH_AUTH_TOKEN_FILE=/hydradb/auth-token -e GRAPH_ALLOW_PLAINTEXT=true \
  ghcr.io/hydra-db/hydradb:latest

for i in $(seq 30); do curl -fsS http://127.0.0.1:9090/readyz >/dev/null 2>&1 && break; sleep 1; done
curl -fsS http://127.0.0.1:9090/readyz >/dev/null && echo READY || docker logs hydradb
```

The node runs as your own user (`--user`), so it can read the `0600` token,
and every file it writes in `.hydradb` belongs to you. No `sudo` or `chown` is
necessary. Ports, token, and namespace match
[Run a local node](#run-a-local-node), so its `curl` examples work unchanged.
Bolt clients use any non-empty username and the token as the password. The
graph persists in `.hydradb/store` across `docker rm`.

To stop the node and remove everything it created:

```bash
docker rm -f hydradb
rm -rf .hydradb
docker image rm ghcr.io/hydra-db/hydradb:latest   # optional: the image too
```

An older version of this recipe ran the node as uid `10001`, so its
`.hydradb/store` belongs to that uid and `rm` fails with `Permission denied`.
Delete it through the image (root in the container) before `rm -rf .hydradb`:

```bash
docker run --rm -v "$PWD/.hydradb:/hydradb" --user 0:0 --entrypoint rm \
  ghcr.io/hydra-db/hydradb:latest -rf /hydradb/store
```

The token is readable only by its owner, and the ports are published on
loopback only, so nothing outside this machine can reach the node. This recipe
is for local development. For production, treat the token as a real secret:
generate a unique random value, keep it out of docs and shell history, deliver
it through a secret manager, and turn TLS back on by dropping
`GRAPH_ALLOW_PLAINTEXT`.

Keep `--user`. Without it, the container runs as uid `10001`, which on Linux
cannot read your `0600` token or write to `.hydradb`, and the node exits with
`Permission denied`. With rootless Docker, use `--user 0:0` instead: root in
the container is your own user on the host. Change `GRAPH_ADVERTISED_BOLT_ADDR` and
`GRAPH_BOLT_NODE_ADDRESSES` if clients reach the node by another address.

The same uid `10001` applies if you run without `--user` and mount a Docker or
Docker Compose named volume at `/data`. New images pre-create `/data` owned by
`10001:10001`, so Docker seeds an empty named volume with that ownership. If
you reuse an existing root-owned named volume (or an older image), writes fail
because `/data` is not writable by uid `10001`. Stop the node and fix the
ownership of the volume once, with your volume's name in place of `<volume>`:

```bash
docker run --rm -v <volume>:/data --user 0:0 --entrypoint chown \
  ghcr.io/hydra-db/hydradb:latest -R 10001:10001 /data
```

Then start the node as before.

The image also ships `graph-indexer` and `falkor-dump-import` (use
`--entrypoint`), and is built with the DataFusion engine and OTLP export. It runs
the experimental Cypher engine by default; pass `-e GRAPH_CYPHER_ENGINE=legacy`
or `-e GRAPH_CYPHER_ENGINE=datafusion` to pick another. See
[Query engines](USING-HYDRADB.md#query-engines).

### Telemetry

`graph-node` sends an anonymous usage report to
`https://telemetry.hydradb.com/v1/usage`. It is on by default. The first
report goes 10 minutes after start, then one each hour, and a last one at a
clean shutdown. To turn it off, add
`-e GRAPH_USAGE_REPORT_ENABLED=false` to `docker run` (or export it before
`cargo run`). When it is off, the node sends nothing.

A report holds:

- a random install ID (kept in the store), and a random ID for each process
- the version and commit, OS, CPU architecture, object store type, and
  default Cypher engine
- the live node count and the cell count
- counts of queries, failures by error class, and latency histograms
- per-operator totals of the experimental engine, and when the first query
  succeeded or failed

It never holds query text, parameters, labels, relationship types, property
names or values, graph, namespace, cell, node or pod names, IP addresses, or
credentials. The full list and the delivery rules are in
[crates/usage-report/README.md](crates/usage-report/README.md).

### Prerequisites

Building from source needs Rust 1.99+, a C/C++ toolchain, clang and libclang,
CMake, pkg-config, `libcypher-parser`, SuiteSparse GraphBLAS, and LAGraph.
[`just`](https://github.com/casey/just) runs the recipes
(`cargo install just --locked` if your system has no package). On Ubuntu or
WSL:

```bash
sudo apt-get install -y build-essential clang libclang-dev cmake pkg-config \
  libcypher-parser-dev libgraphblas-dev curl git python3 python3-venv
```

Ubuntu has no LAGraph package. From the repository root (see
[Build and verify](#build-and-verify)), build it into a directory that you own,
and point the build at it:

```bash
bash scripts/install_lagraph.sh "$HOME/.local/lagraph"
export LAGRAPH_LIB_DIR="$HOME/.local/lagraph/lib"
```

On macOS: `brew install just cmake pkg-config llvm suite-sparse` and
`brew install cleishm/neo4j/libcypher-parser`. Homebrew's `suite-sparse`
includes LAGraph. Install Rust from [rustup.rs](https://rustup.rs), not
Homebrew. [AGENTS.md](AGENTS.md) has the full native-dependency setup and the
common build and startup failure modes.

#### Ubuntu without sudo

If you cannot use `sudo`, but the compilers and tools in the `apt-get` line
above are already installed, unpack the two libraries into a directory that
you own:

```bash
deps="$HOME/.local/hydradb-deps"
mkdir -p "$deps"
(cd "$deps" &&
  apt-get download libcypher-parser-dev libcypher-parser8 libgraphblas-dev libgraphblas7 &&
  for deb in ./*.deb; do dpkg-deb -x "$deb" .; done)
libdir="$deps/usr/lib/$(gcc -dumpmachine)"
sed -i "s|^prefix=.*|prefix=$deps/usr|" "$libdir/pkgconfig/cypher-parser.pc"

cat > "$deps/env.sh" <<EOF
export PKG_CONFIG_PATH="$libdir/pkgconfig"
export GRAPHBLAS_LIB_DIR="$libdir" LD_LIBRARY_PATH="$libdir"
export BINDGEN_EXTRA_CLANG_ARGS="-I$deps/usr/include"
export CMAKE_PREFIX_PATH="$deps/usr"
EOF
. "$deps/env.sh"
```

Then build LAGraph as shown above. In each new shell that builds or runs
`graph-node`, run `. "$HOME/.local/hydradb-deps/env.sh"` and export
`LAGRAPH_LIB_DIR` again: `LD_LIBRARY_PATH` is also necessary at run time.

#### Library locations

The build finds each library on the default system paths, with pkg-config, or
with Homebrew. To use a library from another directory, set:

| Variable | Set it to |
|---|---|
| `GRAPHBLAS_LIB_DIR` | The directory that holds `libgraphblas` |
| `LAGRAPH_LIB_DIR` | The directory that holds `liblagraph.a` |
| `PKG_CONFIG_PATH` | The directory that holds `cypher-parser.pc` |
| `BINDGEN_EXTRA_CLANG_ARGS` | `-I<dir>`, where `<dir>` holds `cypher-parser.h` |

`just native-check` names each library that it cannot find, and tells you how
to fix it.

### Build and verify

```bash
git clone https://github.com/hydra-db/hydradb.git
cd hydradb

just native-check   # confirms cypher-parser, GraphBLAS and LAGraph are found
just check          # compiles every default-feature target
```

`bash scripts/runtime_smoke.sh` then builds `graph-node`, starts it, and
exercises Bolt and HTTP against a throwaway store, printing `runtime-smoke-ok`.

### Run a local node

A single plaintext development node on a local directory. TLS is required in
deployed environments and disabled explicitly here.

```bash
mkdir -p .hydradb/store .hydradb/cache
printf '%s\n' 'local-development-token-32-bytes' > .hydradb/auth-token

export CLOUD_PROVIDER=local LOCAL_PATH="$PWD/.hydradb/store"
export GRAPH_NAMESPACE=default GRAPH_ID=default GRAPH_CELL_ID=cell-0 GRAPH_CELLS=cell-0
export GRAPH_NODE_ID=node-0 GRAPH_BOLT_NODE_ADDRESSES=node-0=127.0.0.1:7687
export GRAPH_ADVERTISED_BOLT_ADDR=127.0.0.1:7687
export GRAPH_BOLT_ADDR=127.0.0.1:7687 GRAPH_HTTP_ADDR=127.0.0.1:8443 GRAPH_ADMIN_ADDR=127.0.0.1:9090
export GRAPH_DATA_CACHE_DIR="$PWD/.hydradb/cache"
export GRAPH_AUTH_TOKEN_FILE="$PWD/.hydradb/auth-token" GRAPH_ALLOW_PLAINTEXT=true
export RUST_MIN_STACK=33554432

cargo run --locked --features server-runtime --bin graph-node
```

It listens on Bolt `127.0.0.1:7687`, HTTP `127.0.0.1:8443`, and admin
`127.0.0.1:9090`. The node holds the foreground; from a second shell, write and
read a small graph over Bolt with the Neo4j Python driver:

```bash
python3 -m venv .hydradb/venv && .hydradb/venv/bin/pip install neo4j

.hydradb/venv/bin/python - <<'PY'
from neo4j import GraphDatabase

TOKEN = "local-development-token-32-bytes"
with GraphDatabase.driver("bolt://127.0.0.1:7687", auth=("neo4j", TOKEN)) as driver:
    driver.verify_connectivity()
    with driver.session(database="default") as session:
        session.run("MERGE (a {id: 1})-[:FOLLOWS]->(b {id: 2})").consume()
        row = session.run(
            "MATCH (a {id: 1})-[:FOLLOWS]->(b) RETURN b.id AS id"
        ).single(strict=True)
        print(row["id"])  # 2
PY
```

It prints `2`. Any Neo4j driver works the same way. JavaScript, and the HTTP
query API for clients without a driver, are in
[USING-HYDRADB.md](USING-HYDRADB.md#connecting).

## Querying

HydraDB speaks a practical OpenCypher subset for reads and mutations: typed
relationships, bounded variable-length paths, property and label predicates,
ordering, pagination, aggregation, `OPTIONAL MATCH`, `UNION`, and batched
`UNWIND` writes. Connect with a Neo4j driver over a routed URI
(`neo4j://127.0.0.1:7687`; `neo4j+s://` with a trusted certificate).

Every node that a `CREATE` or `MERGE` writes needs an integer `id` property.
The id is the node's identity. Other properties are optional. A plain
`CREATE (:Person {name: 'Ada'})` fails with `CREATE of a standalone node
requires an integer id property`. This works:

```cypher
CREATE (:Person {id: 1, name: 'Ada'})-[:WORKS_AT {since: 2021}]->(:Company {id: 10, name: 'Acme'})

MATCH (p:Person)-[w:WORKS_AT]->(c:Company)
RETURN p.name AS person, w.since AS since, c.name AS company
```

The default experimental engine accepts `MATCH (n) RETURN count(n)`. With
`GRAPH_CYPHER_ENGINE=legacy`, a node-only `MATCH` needs an id, a label, or a
property in its pattern, so count with `MATCH (p:Person) RETURN count(p)` or
`MATCH (p:Person) RETURN count(*)`. [cypher-compat.md](cypher-compat.md) lists
what the legacy engine accepts.

Snapshot-scoped native path and degree procedures (`algo.SPpaths`,
`algo.SSpaths`, `algo.MSpaths`, `algo.degree`) run over compiled GraphBLAS
topology. The query surface, worked examples, and read-consistency modes are in
[USING-HYDRADB.md](USING-HYDRADB.md) and the
[Legacy OpenCypher subset](cypher-compat.md).

## Observability

The public HTTP server exposes `GET /healthz`; graph-node and indexer admin
servers expose `GET /readyz` and `GET /metrics`. Build with `otlp` added to the
feature set to export OpenTelemetry data. Duration histograms state their unit
in the metric name (`_seconds` vs `_microseconds`); do not compare across the
two.

Trace sampling uses two standard OpenTelemetry settings:

- `OTEL_TRACES_SAMPLER` selects `always_on`, `always_off`, `traceidratio`,
  `parentbased_always_on`, `parentbased_always_off`, or
  `parentbased_traceidratio`. When unset or empty, HydraDB's default sampler
  uses a 5% ratio for ordinary root traces unless its ratio is configured and
  retains its forced-keep exceptions. An unrecognized value emits a warning,
  ignores the ratio argument, and uses the same 5% default.
- `OTEL_TRACES_SAMPLER_ARG` sets the ratio, from `0.0` to `1.0`, for HydraDB's
  default sampler when the selector is unset or empty, and for the selected
  `traceidratio` and `parentbased_traceidratio` samplers. Without a selector,
  an invalid ratio retains the 5% default. A missing or invalid ratio for an
  explicitly selected OTel ratio sampler defaults to `1.0`. The argument is
  ignored for every other sampler.

The optional failed-query telemetry sink is described in
[crates/query-telemetry/README.md](crates/query-telemetry/README.md).

## Development

Run `just` for the full command surface; recipes run from the repository root.
`just ci` runs the local CI-equivalent sequence. The openCypher TCK runner lives
under `query-language/` behind the `just tck-*` recipes. Benchmark, stress,
chaos, and deployment harnesses are maintained separately in
[hydra-db/benchmark](https://github.com/hydra-db/benchmark).

```text
src/core/           configuration, graph model, cache policy, errors
src/shard/          storage lifecycle, reads, writes, queries, path procedures
src/engine/         routing, placement, immutable indexes, index GC
src/query/          OpenCypher parsing, algebra, planning, transport types
src/client/         Bolt, HTTP, authentication, quotas, cursors
src/sparse_kernel/  Rust sparse and SuiteSparse GraphBLAS execution
crates/             placement and telemetry workspace crates
query-language/     openCypher and GQL grammar, harness, and the TCK suite
```

## Documentation

| Document | Contents |
|---|---|
| [Architecture](architecture.md) | Design, snapshots, writer ownership, query execution, indexing |
| [Using HydraDB](USING-HYDRADB.md) | Connecting, the OpenCypher dialect, path queries, query engines, consistency, operating |
| [Legacy OpenCypher subset](cypher-compat.md) | What the engine accepts and rejects at parse time |
| [Website](https://hydradb.com) | Product site |
| [Docs](https://docs.hydradb.com) | Hosted HydraDB documentation |

## Benchmarks

Published results are on the
[HydraDB benchmark site](https://hydra-db.github.io/benchmark/); the harness
lives in [hydra-db/benchmark](https://github.com/hydra-db/benchmark).

## Contributing

Issues and pull requests are welcome. Keep changes focused, add regression
coverage for behavioral changes, and run `just ci` before opening a PR. Changes
to storage, fencing, snapshots, routing, or index publication should state the
invariant they preserve and include a failure-oriented test.

## FAQ

### What is HydraDB?

HydraDB is an object-store-native distributed graph database written in Rust.
S3-compatible storage is the source of truth for the graph.

### Is HydraDB a graph database on S3?

Yes. The durable graph lives in S3-compatible object storage. Query nodes and
indexers hold only disposable cache.

### How does HydraDB store graphs in object storage?

As SlateDB keys (WAL, manifests, and SSTs), plus writer leases and immutable CSC
index generations. See
[How HydraDB stores a graph on S3](#how-hydradb-stores-a-graph-on-s3).

### How do I run HydraDB?

For hosted HydraDB, with no account needed first, see
[Start with hosted HydraDB](#start-with-hosted-hydradb). To run the graph engine
yourself, run `ghcr.io/hydra-db/hydradb` or build `graph-node` from this repository. See
[Getting Started](#getting-started).

### What query language and drivers does HydraDB use?

A practical OpenCypher subset over Bolt 5.x, so Neo4j drivers work, or over HTTP
at `POST /v1/graphs/{graph_id}/query`. See [USING-HYDRADB.md](USING-HYDRADB.md)
for the dialect and its limits.

### Is HydraDB a temporal knowledge graph library?

No. This repository is a graph database engine. Some query engines support
temporal values such as dates and durations, but valid-time and transaction-time
edges are not documented features.

### Does this repository include an MCP server for Claude or Cursor?

No. The [MCP server](https://github.com/hydra-db/hydradb-mcp),
[Claude Code plugin](https://github.com/hydra-db/hydradb-claude-code), and
[Cursor plugin](https://github.com/hydra-db/hydradb-cursor-plugin) are separate
repositories for hosted HydraDB.

### What license covers HydraDB?

HydraDB is source-available under the [Elastic License 2.0 (ELv2)](LICENSE).

### Where are HydraDB's benchmarks?

On the [HydraDB benchmark site](https://hydra-db.github.io/benchmark/). The
harness is in [hydra-db/benchmark](https://github.com/hydra-db/benchmark).

## License

HydraDB is source-available. It is licensed under the
[Elastic License 2.0 (ELv2)](LICENSE).
