<h1 align="center">HydraDB</h1>

<p align="center">
  <strong>A distributed graph database for agents, built on object storage.</strong><br>
  Rust · S3-compatible storage · OpenCypher over Bolt and HTTP<br>
  Source available under the <a href="LICENSE">Elastic License 2.0</a>
</p>

<p align="center">
  <a href="#quickstart">Quickstart</a> ·
  <a href="USING-HYDRADB.md">Query guide</a> ·
  <a href="architecture.md">Architecture</a> ·
  <a href="#benchmarks">Benchmarks</a> ·
  <a href="https://github.com/hydra-db/selfgraph">SelfGraph</a> ·
  <a href="https://docs.hydradb.com">Cloud docs</a> ·
  <a href="https://discord.gg/HcBKJHXmnu">Discord</a>
</p>

<p align="center">
  <a href="https://github.com/hydra-db/hydradb/releases"><img alt="Latest release" src="https://img.shields.io/github/v/release/hydra-db/hydradb?sort=semver&amp;style=flat-square"></a>
  <a href="https://github.com/hydra-db/hydradb/actions/workflows/opencypher-tck.yml"><img alt="OpenCypher compatibility tests" src="https://github.com/hydra-db/hydradb/actions/workflows/opencypher-tck.yml/badge.svg"></a>
</p>

---

**Why did we disable retries on checkout?** A coding agent can see the setting
in the repo. The reason lives in an incident report. Link the service to the
decision and the decision to its evidence, and the next agent can fetch both
in one query.

```cypher
MATCH (s:Service {name: 'checkout'})-[:HAS_DECISION]->(d)-[:BASED_ON]->(i)
RETURN d.summary AS decision, i.cause AS reason, i.ticket AS source
```

| decision | reason | source |
|---|---|---|
| Disable automatic retries | A timeout after payment capture caused duplicate charges | INC-42 |

HydraDB stores this context graph across sessions. Each query reads one
snapshot, even as other agents update the graph.

If you already have structured data, write nodes and relationships directly.
For text, [SelfGraph](https://github.com/hydra-db/selfgraph)
can extract entities and relationships from documents or conversations,
track changes, and store the graph in HydraDB.

## Quickstart

Use Docker, Python 3 and a fresh working directory. The example runs locally
without a cloud account, an S3 bucket or an LLM.

### Run with Docker

<details>
<summary><strong>Start a local node</strong> (expand for the Docker command)</summary>

Use the published `ghcr.io/hydra-db/hydradb` image for Linux on AMD64 or ARM64.
This configuration binds only to localhost and
disables TLS for development. Anonymous [usage reports](crates/usage-report/README.md)
are on by default. Add `-e GRAPH_USAGE_REPORT_ENABLED=false` to opt out.

```bash
mkdir -p .hydradb/store
printf '%s\n' 'local-development-token-32-bytes' > .hydradb/auth-token
chmod 600 .hydradb/auth-token
```

On Linux with the default container user, run
`sudo chown -R 10001:10001 .hydradb/store .hydradb/auth-token` now. Skip this step on Docker Desktop.

```bash

docker run -d --name hydradb \
  -p 127.0.0.1:7687:7687 -p 127.0.0.1:8443:8443 -p 127.0.0.1:9090:9090 \
  -v "$PWD/.hydradb/store:/data" \
  -v "$PWD/.hydradb/auth-token:/run/secrets/auth-token:ro" \
  -e CLOUD_PROVIDER=local -e LOCAL_PATH=/data \
  -e GRAPH_NAMESPACE=default -e GRAPH_ID=default \
  -e GRAPH_CELL_ID=cell-0 -e GRAPH_CELLS=cell-0 -e GRAPH_NODE_ID=node-0 \
  -e GRAPH_ADVERTISED_BOLT_ADDR=127.0.0.1:7687 \
  -e GRAPH_BOLT_NODE_ADDRESSES=node-0=127.0.0.1:7687 \
  -e GRAPH_AUTH_TOKEN_FILE=/run/secrets/auth-token -e GRAPH_ALLOW_PLAINTEXT=true \
  ghcr.io/hydra-db/hydradb:latest

curl -fsS http://127.0.0.1:9090/readyz && echo READY
```

Ports, token, and namespace match [Run a local node](#run-a-local-node), so its
Bolt example works unchanged. Bolt clients use any non-empty username and the
token as the password. The graph persists in `.hydradb/store` across
`docker rm`; delete the directory to start over.

The token is readable only by its owner, and the ports are published on
loopback only, so nothing outside this machine can reach the node. This recipe
is for local development. In production, generate a unique random token,
deliver it through a secret manager and turn TLS back on by dropping
`GRAPH_ALLOW_PLAINTEXT`.

The container runs as uid `10001`. Docker Desktop maps bind-mount ownership for
you. On Linux, hand both mounts to that uid first, or the node exits with
`Permission denied` on the store or the `0600` token:

```bash
sudo chown -R 10001:10001 .hydradb/store .hydradb/auth-token
```

Don't use `--user` instead: the image's cache directory is owned by `10001`,
and the node exits with `Permission denied`. Change `GRAPH_ADVERTISED_BOLT_ADDR`
and `GRAPH_BOLT_NODE_ADDRESSES` if clients reach the node by another address.

</details>

Wait for `READY`. If the node is still starting, run
`curl -fsS http://127.0.0.1:9090/readyz && echo READY` again.
If it still fails, check `docker logs hydradb`.

### Write a decision and retrieve its source

Run this in the same directory. The first session records a decision. The
second starts with only the service name and follows two relationships to
the incident.

```bash
python3 -m venv .venv
.venv/bin/python -m pip install neo4j

.venv/bin/python - <<'PY'
from neo4j import GraphDatabase

uri = "bolt://127.0.0.1:7687"
auth = ("neo4j", "local-development-token-32-bytes")

with GraphDatabase.driver(uri, auth=auth) as driver:
    with driver.session(database="default") as writer:
        writer.run("""
            MERGE (s:Service {id: 101, name: 'checkout'})
                  -[:HAS_DECISION]->
                  (d:Decision {id: 102, summary: 'Disable automatic retries'})
        """).consume()
        writer.run("""
            MERGE (d:Decision {id: 102})-[:BASED_ON]->(i:Incident {
                id: 103, ticket: 'INC-42',
                cause: 'A timeout after payment capture caused duplicate charges'
            })
        """).consume()

    with driver.session(database="default") as reader:
        row = reader.run("""
            MATCH (s:Service {name: 'checkout'})-[:HAS_DECISION]->(d)-[:BASED_ON]->(i)
            RETURN d.summary AS decision, i.cause AS reason, i.ticket AS source
        """).single(strict=True)
        print(f"{row['decision']}. {row['reason']} ({row['source']}).")
PY
```

Expected output

```text
Disable automatic retries. A timeout after payment capture caused duplicate charges (INC-42).
```

The two writes share decision `102`. HydraDB uses the integer `id` you supply
as the node's identity. You can rerun these `MERGE` statements without adding
duplicate edges. Repeating the same `CREATE` would add parallel edges.

Stop the container with `docker stop hydradb` and restart it with
`docker start hydradb`. The graph stays in `.hydradb/store`.

[JavaScript](USING-HYDRADB.md#bolt-javascript) ·
[HTTP and streaming results](USING-HYDRADB.md#http-query-api) ·
[Batch writes](USING-HYDRADB.md#batch-writes) ·
[Path queries](USING-HYDRADB.md#path-queries)

### Set up a coding agent

For a running node, give your agent the [application guide](USING-HYDRADB.md).
It covers connections, parameters, result types and query limits.
For a temporary hosted database, paste this into your coding agent and claim
the database later to keep it.

```text
Set up HydraDB in this project by following https://docs.hydradb.com/get-started/prompt.md
```

Hosted integrations include the [MCP server](https://github.com/hydra-db/hydradb-mcp),
[Claude Code plugin](https://github.com/hydra-db/hydradb-claude-code) and
[Cursor plugin](https://github.com/hydra-db/hydradb-cursor-plugin).

## How HydraDB stores a graph on S3

HydraDB is a distributed graph database written in Rust. In production,
[SlateDB](https://github.com/hydra-db/slatedb) stores graph records as keys
in S3-compatible object storage. The local example uses a directory instead.

```mermaid
flowchart TD
    A["Agent or application"] -->|Bolt or HTTP| Q["graph-node"]
    Q -->|Commit writes| S["Object storage"]
    S -->|Snapshot reads| Q
    S -->|Read graph records| I["graph-indexer"]
    I -->|Publish traversal indexes| S
```

| Engineering question | How the engine handles it |
|---|---|
| Can a query mix two versions of the graph? | Each query pins one [snapshot](architecture.md#read-consistency) for the entire traversal. |
| What if an index is behind? | The reader applies visible writes from the write-ahead log to the indexed graph or reads the snapshot directly. [Indexing](architecture.md#indexer-architecture) |
| What happens when a node restarts? | Memory and SSD caches refill from object storage. Query nodes and indexers can scale independently. [Cache hierarchy](architecture.md#cache-hierarchy) |
| Can two nodes write the same cell? | A lease admits one writer per cell. SlateDB writer epochs fence out a stale writer after failover. [Writer ownership](architecture.md#writer-ownership-and-mutations) |

## Before you deploy

HydraDB supports a subset of OpenCypher over Bolt 5.x and HTTP. The official
image defaults to the experimental engine. Check the [engine differences](USING-HYDRADB.md#query-engines)
before porting queries.

- **Read after a write.** When another node handles the read, pass the write's
  bookmark. Use a [strong read](USING-HYDRADB.md#read-consistency) when you
  need all writes committed before the request.
- **Transactions.** Each statement commits independently. Bolt transactions
  support a [single statement](USING-HYDRADB.md#transactions). A rollback
  cannot undo a committed write.

## Benchmarks

The [depth test](https://github.com/hydra-db/benchmark/blob/main/docs/data/minio.json)
measures how long it takes to return rows along paths up to a given depth.
The graph has 200,000 edges in synthetic layers.

| Traversal depth | Warm cache (p50) | Cold cache (p50) |
|---|---:|---:|
| 1 hop | 0.91 ms | 51 ms |
| 5 hops | 3.2 ms | 55 ms |
| 10 hops | 5.8 ms | 56 ms |
| 15 hops | 8.4 ms | 60 ms |
| 20 hops | 11.1 ms | 63 ms |

The harness called the engine in process, one query at a time, with MinIO
on the same 15-core Apple Silicon machine. These figures come from one depth
sweep and exclude Bolt, server overhead and network latency to remote S3.

[Results](https://hydra-db.github.io/benchmark/) ·
[Methodology](https://github.com/hydra-db/benchmark/blob/main/METHODOLOGY.md) ·
[Reproduce the measurements](https://github.com/hydra-db/benchmark#reproducing)

## Docker image and source builds

Use `--entrypoint` to run `graph-indexer` or `falkor-dump-import` from the
same image. It includes DataFusion and OTLP export. To switch from the
experimental Cypher engine, pass `-e GRAPH_CYPHER_ENGINE=legacy`
or `-e GRAPH_CYPHER_ENGINE=datafusion` to pick another. See
[Query engines](USING-HYDRADB.md#query-engines).

### Prerequisites

Building from source needs Rust 1.99+, a C/C++ toolchain, `libcypher-parser`,
and SuiteSparse GraphBLAS. [`just`](https://github.com/casey/just) runs the
recipes. On Ubuntu or WSL:

```bash
sudo apt-get install -y build-essential clang libclang-dev cmake pkg-config \
  libcypher-parser-dev libgraphblas-dev curl git python3 python3-venv
```

On macOS: `brew install just cmake pkg-config llvm suite-sparse` and
`brew install cleishm/neo4j/libcypher-parser`. Install Rust from
[rustup.rs](https://rustup.rs), not Homebrew. [AGENTS.md](AGENTS.md) has the full
native-dependency setup and the common build and startup failure modes.

### Build and verify

```bash
git clone https://github.com/hydra-db/hydradb.git
cd hydradb
# Linux and WSL only. Homebrew includes LAGraph in suite-sparse.
if [ "$(uname -s)" = Linux ]; then
  bash scripts/install_lagraph.sh "$HOME/.local/lagraph"
  export LAGRAPH_LIB_DIR="$HOME/.local/lagraph/lib"
fi

just native-check   # confirms cypher-parser and GraphBLAS are discoverable
just check          # compiles every default-feature target
```

To test both protocols, follow the [runtime smoke test](AGENTS.md#6-full-runtime-smoke)
with the Neo4j Python driver installed. A successful run prints `runtime-smoke-ok`.

### Run a local node

Use a fresh directory for the store. This starts a single development node
with TLS disabled. Keep TLS enabled in deployed environments.

```bash
mkdir -p .hydradb/store .hydradb/cache
printf '%s\n' 'local-development-token-32-bytes' > .hydradb/auth-token

chmod 600 .hydradb/auth-token
export CLOUD_PROVIDER=local LOCAL_PATH="$PWD/.hydradb/store"
export GRAPH_NAMESPACE=default GRAPH_ID=default GRAPH_CELL_ID=cell-0 GRAPH_CELLS=cell-0
export GRAPH_NODE_ID=node-0 GRAPH_BOLT_NODE_ADDRESSES=node-0=127.0.0.1:7687
export GRAPH_ADVERTISED_BOLT_ADDR=127.0.0.1:7687
export GRAPH_DATA_CACHE_DIR="$PWD/.hydradb/cache"
export GRAPH_AUTH_TOKEN_FILE="$PWD/.hydradb/auth-token" GRAPH_ALLOW_PLAINTEXT=true
export RUST_MIN_STACK=33554432

cargo run --locked --features server-runtime --bin graph-node
```

The node runs in the foreground. In a second terminal, follow
[the Python example](#write-a-decision-and-retrieve-its-source) from the repo root.

## Querying

HydraDB supports typed relationships, bounded variable-length paths, property and label predicates,
ordering, pagination, aggregation, `OPTIONAL MATCH`, `UNION`, and batched
`UNWIND` writes. Connect with a Neo4j driver over a routed URI
(`neo4j://127.0.0.1:7687`; `neo4j+s://` with a trusted certificate).

Snapshot-scoped native path and degree procedures (`algo.SPpaths`,
`algo.SSpaths`, `algo.MSpaths`, `algo.degree`) run over compiled GraphBLAS
topology. The query surface, worked examples, and read-consistency modes are in
[USING-HYDRADB.md](USING-HYDRADB.md) and the
[Legacy OpenCypher subset](cypher-compat.md).

## Observability

Check `/healthz` on the HTTP port (`8443`) and `/readyz` and `/metrics` on the
admin port (`9090`). Build with the `otlp` feature for OpenTelemetry export.
See [observability](architecture.md#observability) and
[failed-query telemetry](crates/query-telemetry/README.md).

## Development

| Follow a request through the code | Source |
|---|---|
| Connect and authenticate | [Bolt and HTTP adapters](src/client) |
| Parse and plan Cypher | [Query layer](src/query) · [Graph plans](crates/graph-plan) |
| Read or mutate a graph | [Graph shard](src/shard) · [Routing and indexes](src/engine) |
| Traverse a snapshot | [Sparse kernels](src/sparse_kernel) |
| Check query compatibility | [Test suite](query-language) · [Legacy dialect](cypher-compat.md) |

## Contributing

Start with an issue and wait for maintainer approval before opening a pull
request. See [CONTRIBUTING.md](CONTRIBUTING.md) for the review process.
Run `just ci` to check your changes. Ask questions on [Discord](https://discord.gg/HcBKJHXmnu).

## License

HydraDB is **source available** under the [Elastic License 2.0 (ELv2)](LICENSE).
