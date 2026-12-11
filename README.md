# HydraDB

[![OpenCypher TCK](https://github.com/hydra-db/hydradb/actions/workflows/opencypher-tck.yml/badge.svg)](https://github.com/hydra-db/hydradb/actions/workflows/opencypher-tck.yml)
[![Release](https://img.shields.io/github/v/release/hydra-db/hydradb?sort=semver)](https://github.com/hydra-db/hydradb/releases)
[![License: ELv2](https://img.shields.io/badge/license-ELv2-blue.svg)](LICENSE)
[![Rust 1.99+](https://img.shields.io/badge/rust-1.99%2B-orange.svg)](rust-toolchain.toml)
[![Benchmarks](https://img.shields.io/badge/benchmarks-live-brightgreen.svg)](https://hydra-db.github.io/benchmark/)
[![Discord](https://img.shields.io/badge/Discord-join-5865F2?logo=discord&logoColor=white)](https://discord.gg/HcBKJHXmnu)

HydraDB is an object-store-native distributed graph database written in Rust.
It pairs durable graph storage on SlateDB with snapshot-consistent OpenCypher
queries, GraphBLAS traversal, Neo4j-compatible Bolt, and an HTTPS query API.
S3-compatible storage is the source of truth; query nodes and indexers hold
only disposable cache in memory and on local SSD, so they scale and restart
without moving the graph.

HydraDB is source-available under the [Elastic License 2.0](#license).
Join the community on [Discord](https://discord.gg/HcBKJHXmnu). Contributions
start with an approved issue; see [CONTRIBUTING.md](CONTRIBUTING.md).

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
`latest`, the version (`0.5.0`, `0.5`, `0`), and `sha-<commit>`. Its entrypoint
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
it through a secret manager (the [Helm chart](#kubernetes) mounts it from a
Kubernetes Secret), and turn TLS back on by dropping `GRAPH_ALLOW_PLAINTEXT`.

Keep `--user`. Without it, the container runs as uid `10001`, which on Linux
cannot read your `0600` token or write to `.hydradb`, and the node exits with
`Permission denied`. With rootless Docker, use `--user 0:0` instead: root in
the container is your own user on the host. Change `GRAPH_ADVERTISED_BOLT_ADDR` and
`GRAPH_BOLT_NODE_ADDRESSES` if clients reach the node by another address.

The image also ships `graph-indexer` and `falkor-dump-import` (use
`--entrypoint`), and is built with the DataFusion engine and OTLP export. For
production, use the [Helm chart](#kubernetes), which defaults to this image.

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
export GRAPH_DATA_CACHE_DIR="$PWD/.hydradb/cache"
export GRAPH_AUTH_TOKEN_FILE="$PWD/.hydradb/auth-token" GRAPH_ALLOW_PLAINTEXT=true
export RUST_MIN_STACK=33554432

cargo run --locked --features server-runtime --bin graph-node
```

It listens on Bolt `127.0.0.1:7687`, HTTP `127.0.0.1:8443`, and admin
`127.0.0.1:9090`. The node holds the foreground; from a second shell, write and
read a small graph over HTTP:

```bash
TOKEN='local-development-token-32-bytes'

curl -sS http://127.0.0.1:8443/v1/graphs/default/query \
  -H "Authorization: Bearer $TOKEN" -H 'X-Graph-Namespace: default' \
  -H 'Content-Type: application/json' \
  --data '{"cell_id":"cell-0","query":"CREATE (a {id: 1})-[:FOLLOWS]->(b {id: 2})"}'

curl -sS http://127.0.0.1:8443/v1/graphs/default/query \
  -H "Authorization: Bearer $TOKEN" -H 'X-Graph-Namespace: default' \
  -H 'Content-Type: application/json' \
  --data '{"cell_id":"cell-0","query":"MATCH (a {id: 1})-[:FOLLOWS]->(b) RETURN b.id AS id"}'
```

The second call returns one row with `{"type":"vertex_id","value":2}`.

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

A node-only `MATCH` needs an id, a label, or a property in its pattern, so count
with `MATCH (p:Person) RETURN count(*)` and not `MATCH (n) RETURN count(n)`.
[cypher-compat.md](cypher-compat.md) lists what the engine accepts.

Snapshot-scoped native path and degree procedures (`algo.SPpaths`,
`algo.SSpaths`, `algo.MSpaths`, `algo.degree`) run over compiled GraphBLAS
topology. The query surface, worked examples, and read-consistency modes are in
[USING-HYDRADB.md](USING-HYDRADB.md) and the
[OpenCypher subset](cypher-compat.md).

## Kubernetes

The Helm chart deploys query nodes, indexer workers, services, cache volumes,
network policies, disruption budgets, TLS, authentication, and optional
Prometheus integration.

```bash
helm upgrade --install hydradb charts/hydradb \
  --namespace hydradb --create-namespace \
  --values charts/hydradb/examples/values-eks.yaml \
  --atomic --timeout 15m
```

Copy and edit the example values first; credentials, buckets, image references,
TLS, and advertised Bolt addresses are environment-specific. See the
[Helm chart guide](charts/hydradb/README.md).

## Observability

The public HTTP server exposes `GET /healthz`; graph-node and indexer admin
servers expose `GET /readyz` and `GET /metrics`. Build with `otlp` added to the
feature set to export OpenTelemetry data. Duration histograms state their unit
in the metric name (`_seconds` vs `_microseconds`); do not compare across the
two. The optional failed-query telemetry sink is described in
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
charts/hydradb/     Kubernetes Helm chart
query-language/     openCypher and GQL grammar, harness, and the TCK suite
```

## Documentation

| Document | Contents |
|---|---|
| [Architecture](architecture.md) | Design, snapshots, writer ownership, query execution, indexing |
| [Using HydraDB](USING-HYDRADB.md) | Connecting, the OpenCypher dialect, path queries, query engines, consistency, operating |
| [OpenCypher subset](cypher-compat.md) | What the engine accepts and rejects at parse time |
| [Helm chart guide](charts/hydradb/README.md) | Kubernetes configuration, TLS, auth, upgrades |

## Benchmarks

Published results are on the
[HydraDB benchmark site](https://hydra-db.github.io/benchmark/); the harness
lives in [hydra-db/benchmark](https://github.com/hydra-db/benchmark).

## Contributing

Issues and pull requests are welcome. Keep changes focused, add regression
coverage for behavioral changes, and run `just ci` before opening a PR. Changes
to storage, fencing, snapshots, routing, or index publication should state the
invariant they preserve and include a failure-oriented test.

## License

HydraDB is source-available under the [Elastic License 2.0 (ELv2)](LICENSE)
(SPDX `Elastic-2.0`).
