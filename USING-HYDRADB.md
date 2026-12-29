# Using HydraDB

Instructions for building an application against a **running** HydraDB
instance. Hand this file to a coding agent and it should be able to connect,
model data, and query without further explanation.

This is not the contributor guide. Nothing here requires the source tree — if
you also have the HydraDB repository and need to build or start the database
yourself, its `README.md` and `AGENTS.md` cover that. If this file reached you
on its own, everything you need is below.

Three values parameterise every example: the address, the bearer token, and the
`cell_id`. The literals used throughout — `127.0.0.1` with ports 7687/8443/9090,
token `local-development-token-32-bytes`, graph `default`, `cell-0` — are the
local-development defaults and work as-is against a locally started instance.
Against a deployed instance, get the real values from whoever runs the server;
nothing lets you discover them from the API.

The Cypher subset and query restrictions below describe the legacy engine
unless a section names another engine. Official v0.6.0 images default to the
experimental engine. Set `GRAPH_CYPHER_ENGINE=legacy` to retain the previous
query surface; see [Query engines](#query-engines) for engine selection.

## What HydraDB is, in one paragraph

A graph database: you store **nodes** (vertices) and **typed, directed
relationships** between them, and query with **OpenCypher**. It speaks the
**Bolt** protocol, so official Neo4j drivers work unmodified, and it also has an
HTTP query API for anything that can send JSON. Treat it as "Neo4j-shaped," but
read [Identity and idempotency](#identity-and-idempotency) and
[The dialect](#the-dialect-what-is-rejected) before writing anything. Those two
sections are where the time goes.

## Connecting

A local development instance listens on the addresses below. A deployed one
will differ — ask the operator.

| Purpose | Address | Endpoints |
|---|---|---|
| Bolt (Neo4j drivers) | `127.0.0.1:7687` | — |
| HTTP query API | `127.0.0.1:8443` | `POST /v1/graphs/{graph_id}/query`, `POST /v1/graphs/{graph_id}/queries/{query_id}/cancel`, `GET /healthz` |
| Admin | `127.0.0.1:9090` | `GET /readyz`, `GET /metrics` |

**The two health endpoints are on different ports and are not
interchangeable.** `GET /healthz` lives on the query port (8443) and answers
`{"status":"ok"}`. `GET /readyz` and `GET /metrics` live on the admin port
(9090). Asking 9090 for `/healthz` returns **404**.

`GET /readyz` returns **200 with an empty body** — check the status code, not
the payload, or a silent failure looks identical to readiness.

Bolt with a Neo4j driver is the default way to connect, and the examples below
start there. The HTTP query API is the fallback for clients that cannot install
a driver.

Authentication is a **bearer token**, supplied by whoever runs the server. Over
Bolt it goes in the password field, with any username (`neo4j` by convention).

Deployed instances require TLS: use `neo4j+s://` for a publicly trusted
certificate, `neo4j+ssc://` for a self-signed one, and `https://` for the query
API. Plaintext `bolt://` and `http://` are local development only.

`cell_id` selects a partition within a graph. There is **no API to enumerate
cells** — the operator tells you which exist. A wrong `cell_id` fails with an
opaque HTTP 500 (`{"error":{"code":"internal",...}}`), not a helpful message, so
check it first when a query fails inexplicably.

### Bolt, Python

Requires the driver (`pip install neo4j` — use a virtualenv on Homebrew or
Debian Python, which refuse a bare install under PEP 668). If you cannot install
anything, the HTTP API below needs only the standard library.

```python
from neo4j import GraphDatabase

TOKEN = "local-development-token-32-bytes"
driver = GraphDatabase.driver("bolt://127.0.0.1:7687", auth=("neo4j", TOKEN))
driver.verify_connectivity()

with driver.session(database="default") as session:
    session.run("MERGE (a {id: 1})-[:FOLLOWS]->(b {id: 2})").consume()
    row = session.run(
        "MATCH (a {id: $src})-[:FOLLOWS]->(b) RETURN b.id AS id", src=1
    ).single(strict=True)
    print(row["id"])          # 2
```

`database="default"` is the graph id. Prefer `neo4j://` (routing) over `bolt://`
against a cluster; a direct `bolt://` address pins you to one node.

Use auto-commit `session.run`, as above. Explicit and managed transactions
hold one statement that commits on its own, so `ROLLBACK` cannot undo a write.
See [Transactions](#transactions).

### Database selection and Neo4j compatibility

An unresolved database name fails with
`Neo.ClientError.Database.DatabaseNotFound` on both graph-node and the Bolt
proxy, for routing and query requests. It is not a routing outage. Supply a
string name, or omit `database` to use the configured default.

The default database is `default` (`GRAPH_DATABASE`), not Neo4j's `neo4j`. An
app configured for Neo4j with `database="neo4j"` gets this refusal, and its
message names the database to use:

```
unknown graph database neo4j (this server's default database is "default")
```

HydraDB also accepts tenant names of the form
`<base>.scope1.<tenant>.<sub-tenant>`, with each identity encoded as URL-safe,
unpadded base64 and `_` for no sub-tenant. For example,
`default.scope1.YWNtZQ._` selects tenant `acme`. A canonical name addresses a
scope even before its first write; an empty scope reads as empty. This is a
HydraDB extension, not a Neo4j catalog database. An incomplete name such as
`default.scope1.YWNtZQ` is unknown. Names are limited to 255 UTF-8 bytes.

The following compatibility gaps remain follow-up work, not Neo4j parity:

- **Case and whitespace:** names are case-sensitive and surrounding whitespace
  is trimmed. Neo4j 5 accepts `DEFAULT` for `default` but refuses ` default `;
  HydraDB does the reverse. Use the exact configured spelling. Case handling
  needs a separate fix that preserves the case-sensitive encoded tenant IDs.
- **Non-string routed requests through the proxy:** passing an integer, float,
  or boolean as the driver's `database` can surface `SessionExpired` instead
  of Neo4j 5's `Neo.ClientError.Request.Invalid`. The proxy's routing decoder
  currently treats these values as an omitted name. Rejecting them there is
  a separate follow-up; graph-node and direct proxy queries already return
  `Request.Invalid`.
- **Cypher syntax error codes:** syntax failures still use
  `Neo.ClientError.Statement.InvalidSyntax`, rather than Neo4j 5's
  `Neo.ClientError.Statement.SyntaxError`. Aligning those codes is separate
  from reporting an unknown database.

### Bolt, JavaScript

Requires the driver: `npm install neo4j-driver`.

```javascript
import neo4j from 'neo4j-driver'

const driver = neo4j.driver(
  'bolt://127.0.0.1:7687',
  neo4j.auth.basic('neo4j', 'local-development-token-32-bytes'),
)
const session = driver.session({ database: 'default' })
const result = await session.run(
  'MATCH (a {id: $src})-[:FOLLOWS]->(b) RETURN b.id AS id', { src: 1 },
)
console.log(result.records.map((r) => r.get('id')))
await session.close(); await driver.close()
```

### Bolt summaries

Consume the result to get its completed summary. Reads report `query_type="r"`,
writes without result columns report `"w"`, and writes with result columns
report `"rw"`, including a write whose `RETURN` matches no rows. Intermediate
pulls do not carry final statistics; final pulls and discards do.

**Mutation accounting is still partial compared with Neo4j.** HydraDB forwards
the statement totals its execution path records, rather than counting returned
rows. A standalone `CREATE (n {id: 1})` reports one created node, and
`CREATE (a {id: 1})-[:R]->(b {id: 2})` reports one created relationship. An
unmatched `MATCH ... SET` reports no updates. Ordinary node and relationship
deletes report their recorded deletion counts.

The following differences were checked against Neo4j 5.26.33 on the legacy,
experimental and DataFusion engines:

| Statistic | Remaining difference from Neo4j |
|---|---|
| `properties_set`, `labels_added`, `labels_removed` | These counts are not emitted. A successful property update can have `contains_updates=True` but `properties_set=0`; changed-entity counts are not property counts. Neo4j counts property creation and removal too. |
| Nodes implicitly created as relationship endpoints | Legacy and experimental writes do not count these in `nodes_created`; DataFusion reports its provider's count. Neo4j reports the endpoint nodes and their properties. |
| Specialized bulk vertex upsert/delete and constrained MERGE | These paths can lack an aggregate snapshot, so their summaries can still omit updates. Do not use summary counters as a complete mutation audit across all write shapes. |

**Follow-up:** complete property, label, endpoint and specialized-batch
accounting at the write outcome, then preserve it through receipts and
summaries. Missing counts above are gaps, not intentional Neo4j semantics.
HTTP's response envelope does not expose these Bolt counters, the Bolt proxy
forwards summaries, and PostgreSQL/import results use their own formats.

A count outside Bolt's signed 64-bit integer range fails the final summary
instead of being silently clamped. The non-retryable
`Neo.ClientError.Statement.ArithmeticError` names the counter and limit.
A failed summary does not undo an already committed auto-commit write, so do
not automatically retry it. Split future oversized writes into smaller batches.

### HTTP query API

```bash
TOKEN=local-development-token-32-bytes

curl -sS -X POST http://127.0.0.1:8443/v1/graphs/default/query \
  -H "Authorization: Bearer $TOKEN" \
  -H 'Content-Type: application/json' \
  --data '{
    "cell_id": "cell-0",
    "query": "MATCH (a {id: $src})-[:FOLLOWS]->(b) RETURN b.id AS id",
    "parameters": {"src": 1}
  }'
```

Send `Accept: application/x-ndjson` to stream rows instead of buffering them.
An `X-Graph-Namespace` header is accepted and required in some deployments; when
the server is configured with a single namespace it is optional.

#### From a browser

By default the node sends no CORS headers, so a web page served from any other
origin cannot use the API. The browser blocks any request that carries the
token before sending it, and will not let the page read the response to any
other. To allow an origin, set `GRAPH_HTTP_CORS_ORIGINS` on the node to a
comma-separated list of origins:

```bash
GRAPH_HTTP_CORS_ORIGINS=https://app.example.com,http://localhost:5173
```

With the `docker run` recipe in the README, pass it as one more `-e` flag.

Each entry is `scheme://host[:port]`, exactly what the browser puts in its
`Origin` header. The node refuses to start on an entry with a path, a wildcard
host, or anything other than `http` or `https`, since none of those can ever
match. `*` on its own allows every origin. That is safe to use because the API
authenticates with a bearer token the page has to supply itself, never a cookie.

The page sends the token in `Authorization` like any other client. The node
allows that header along with `Content-Type`, `Accept`, `X-Graph-Namespace`,
`X-Graph-Access`, `X-HydraDB-Correlation-Id`, and `X-HydraDB-Caller-Step`, and
lets the page read `WWW-Authenticate` and `X-Graph-Owner` from the response.

Two things to know when a page misbehaves:

- **Errors from the proxy look like network errors.** Behind `hydradb-proxy`,
  a node's responses keep their CORS headers, but an error the proxy generates
  itself does not have them: `400 missing_namespace`, or a `502` or `503` when
  it cannot reach or route to a node. The page's `fetch` rejects without a
  status or body. The browser's network tab still shows the real response.
- **Removing an origin is not immediate.** The node reads the list at startup,
  and browsers cache a preflight for an hour. After a restart without the
  origin, its pages can no longer read responses, but a browser holding a cached
  preflight keeps sending requests, writes included, for up to an hour. CORS
  only decides what a page can read. To cut a page off, rotate the token.

## Verify the connection before building anything

Use ids you are willing to throw away, and clean up afterwards — a reachable
port is not proof the database works, but neither is polluting your real id
range with test data.

```python
from neo4j import GraphDatabase

TOKEN = "local-development-token-32-bytes"
with GraphDatabase.driver("bolt://127.0.0.1:7687", auth=("neo4j", TOKEN)) as driver:
    driver.verify_connectivity()
    with driver.session(database="default") as session:
        session.run("MERGE (a {id: 999999})-[:SMOKE]->(b {id: 999998})").consume()
        row = session.run(
            "MATCH (a {id: 999999})-[:SMOKE]->(b) RETURN b.id AS id"
        ).single(strict=True)
        assert row["id"] == 999998
        session.run("MATCH (a {id: 999999}) DETACH DELETE a").consume()
        session.run("MATCH (a {id: 999998}) DETACH DELETE a").consume()
```

The `MATCH` must return exactly one row with `id` 999998.

Without a driver, the same check over HTTP:

```bash
TOKEN=local-development-token-32-bytes
Q=http://127.0.0.1:8443/v1/graphs/default/query
run() { curl -sS -X POST $Q -H "Authorization: Bearer $TOKEN" \
  -H 'Content-Type: application/json' --data "{\"cell_id\":\"cell-0\",\"query\":\"$1\"}"; }

run 'MERGE (a {id: 999999})-[:SMOKE]->(b {id: 999998})'
run 'MATCH (a {id: 999999})-[:SMOKE]->(b) RETURN b.id AS id'
run 'MATCH (a {id: 999999}) DETACH DELETE a'
run 'MATCH (a {id: 999998}) DETACH DELETE a'
```

The second call must return one row containing
`{"type":"vertex_id","value":999998}`.

## Identity and idempotency

**This is the section that catches people.** HydraDB does not behave like
Neo4j here.

### A node exists while it has a record, labelled or not

Every node HydraDB stores has a record, and the record is what makes it exist.
A node keeps its record when you remove its last label or property, so an empty
node is still a node. Writing an edge creates a record for any endpoint that
has none. Only `DELETE` / `DETACH DELETE` removes a node.

An id in a pattern only names a candidate, so `MATCH (n {id: X})` finds node `X`
exactly when it exists:

```text
MATCH (n {id: 777001}) RETURN n.id AS id         -> []    (never created, or deleted)
MATCH (n {id: 777001}) RETURN count(n.id) AS total -> [0]
MATCH (n {id: 20}) RETURN n.id AS id             -> [20]  (written only as an edge endpoint)
```

Bare-node existence checks, id-range checks and node counts are therefore safe
without a label anchor. A `MATCH`-driven write against an absent id, such as
`MATCH (n {id: X}) SET n.name = 'x'`, matches nothing and writes nothing.

To clear an id range you own before seeding, delete by id:

```cypher
UNWIND $rows AS row MATCH (n {id: row.id}) DETACH DELETE n
```

**`id` is an upsert key, not an ordinary property.** Writing
`CREATE (a {id: 1})-[:FOLLOWS]->(b {id: 2})` and then
`CREATE (a {id: 1})-[:FOLLOWS]->(b {id: 3})` produces **one** node `1` with two
outgoing edges — not two separate nodes that happen to share a property. Node
identity is the `id` you supply. There is no auto-generated node id to fetch.

**Plain `CREATE` deduplicates nodes but creates parallel relationships.** Running the *same*
`CREATE (a {id: 1})-[:FOLLOWS]->(b {id: 2})` three times leaves one node `1`,
one node `2`, and **three parallel edges** between them. Every `count(*)` you
compute afterwards is silently inflated. This is the single easiest way to get
wrong numbers.

Choose a write form deliberately:

| Form | Re-running it | Use for |
|---|---|---|
| `CREATE (a {..})-[:R]->(b {..})` | **duplicates the edge every time** | One-shot writes you know run once |
| `MERGE (a {..})-[:R]->(b {..})` | idempotent — 3 runs, 1 edge | Anything that might re-run |
| `UNWIND … CREATE (a {id: …})-[:R]->(b {id: …})` | 3 runs, 1 edge | Bulk seeding without relationship properties |
| `UNWIND … MATCH … CREATE (a)-[:R {id: …}]->(b)` | 3 runs, 3 edges | One-shot writes with a relationship ID |

The bare edge batch deduplicates on **(source, destination, relationship type)**.
When you match the endpoints and supply an `id` on the relationship, `CREATE`
adds another edge on every run, even if the ID stays the same.

**For retryable writes with a relationship ID**, match the endpoints, then use
`MERGE (s)-[r:RELATES {id: row.relationship_vertex}]->(d)` and `SET` the other
properties as in [Batches with UNWIND](cypher-compat.md#batches-with-unwind).
If you must use plain `CREATE`, make your seed script delete first.

The practical defence is to **verify your id range is empty before seeding**, or
have the script clear the ids it owns. A single stale edge left by an earlier
run silently inflates every count you compute afterwards, and on legacy you
cannot fall back on `count(DISTINCT …)` — that is rejected. `DETACH DELETE` on
an id that does not exist is a harmless no-op returning `[]`.

### Numeric id comparisons and open parity gaps

The legacy engine retains whole, finite, non-negative floats as id candidates:
`MATCH (n:P) WHERE n.id IN [1, 2.0] RETURN n.id` returns nodes 1 and 2 when
both exist with label `P`. Literal and parameter lists use the same numeric
comparison; duplicates do not duplicate a node. Fractional, negative and
out-of-range numbers, strings (including Unicode strings), and booleans do
not name an integer id. Negative zero compares equal to id 0. Matching writes
use this same candidate rule.

The following are **unresolved compatibility gaps**, not alternative intended
semantics. They were measured against Neo4j 5.26.33 over Bolt and HTTP on
2026-11-19. Replacing the experimental engine's string-backed floats with
parsed numeric values is planned.

- **Experimental float identities:** with `:P` nodes 1 and 2,
  `WHERE n.id IN [1, 2.0]` and `WHERE n.id = 1 OR n.id = 2.0` return only 1,
  rather than both nodes. A float-only list returns no node; `n.id = 2.0`
  (including reversed equality and a float parameter) is rejected as requiring
  an integer. `MATCH (n:P {id: 2}) RETURN n.id = 2.0 AS hit` returns `false`,
  not Neo4j's `true`. Negating membership or inequality incorrectly keeps
  node 2. Boolean-wrapped membership still omits the float match, and an
  additional residual condition can leave an empty result. Literal signed
  and nested-list elements are rejected, although negative float parameters
  are accepted. These gaps remain separate from the legacy candidate fix.
- **Legacy expression and literal-list limits:** comparison projections such
  as `RETURN n.id = 2.0 AS hit` and boolean-wrapped membership such as
  `WHERE (n.id IN [1, 2.0]) = true` are rejected. Literal `IN` lists containing
  `null` or a nested list are also rejected. Neo4j accepts these forms; for
  example `[1, 2.0, null]` keeps nodes 1 and 2, and `[1, [2]]` keeps node 1.
- **Null list parameters:** all three engines' public Bolt and HTTP adapters
  reject `$ids = [1, 2.0, null]`. Neo4j accepts it and keeps nodes 1 and 2.
- **DataFusion ordering:** the unordered mixed numeric list returns both
  nodes, but adding `ORDER BY id` is rejected as unimplemented. Neo4j sorts
  and returns both.
- **Signed integer boundary:** for a stored id `9223372036854775807` (the
  largest signed 64-bit integer), Neo4j's id-property comparison matches the
  float `9223372036854775808.0` (two to the power of 63); all three HydraDB
  engines omit that node. This boundary discrepancy remains open. Values
  above Neo4j's signed integer storage range cannot be seeded as identical
  integer properties in both databases.
- **Overflow literals:** Neo4j rejects `n.id IN [1, 1e309]` as a numeric
  overflow. Legacy and DataFusion accept it and keep node 1. Experimental
  rejects the float but its diagnostic is syntax error `42000` rather than
  Neo4j's numeric out-of-range `22003`. Public parameters reject non-finite
  floats before any engine runs.

## Response shape

Success:

```json
{
  "query_id": "http-query-01KA3X9M7Q2B8C4D6E8F0G1H2J",
  "columns": ["id"],
  "rows": [[{"type": "vertex_id", "value": 2}]],
  "read_epoch": 1,
  "next_cursor": null,
  "bookmark": "sgk:1:64656661756c74:64656661756c74:63656c6c2d30:1"
}
```

Cells are **typed**: `{"type": ..., "value": ...}`. The response serializer
supports the following tags, depending on the query engine:

| Engine | Cell types |
| --- | --- |
| Shared result conversion (all engines) | `null`, `vertex_id`, `integer`, `float`, `boolean`, `string`, `date`, `list`, `path` |
| LEGACY, inside entity collections | `node`, `relationship` |
| EXPERIMENTAL and DATAFUSION, additionally | `node`, `relationship`, `record`, `local_time`, `zoned_time`, `local_datetime`, `zoned_datetime`, `duration`, `decimal`, `bytes` |
| DATAFUSION, additionally | `map`, `big_integer`, `graph_value` |

`integer` carries both signed and unsigned 64-bit JSON integers, including
negative values. `big_integer` carries an integer outside those ranges as a
string when it reaches the serializer; query-engine protocol validation may
reject such values before serialization. `date` and the other temporal tags
carry strings; `decimal` carries an exact decimal literal as a string, and
`bytes` carries uppercase hexadecimal. `record` and `map` carry objects whose
values are typed cells. `node` and `relationship` carry identity fields and
typed property cells. `graph_value` is the fallback for canonical DataFusion
values without a dedicated HTTP shape (such as points); its value is an array
of bytes in the graph-value encoding, not a plain JSON object for that value.
DataFusion canonical nodes use `node` and canonical paths use `graph_value`;
shared results can still use `vertex_id` and `path`. Clients should handle
unsupported tags explicitly rather than assuming the common types above are
the complete response vocabulary.

Note that reading a node's `id` yields **`vertex_id`, not `integer`** — a
decoder keyed on `type == "integer"` silently skips every id. Aggregates go the
other way: `count(*)` returns `integer`, even when counting nodes.

**A null cell is `{"type": "null"}` with no `value` key at all.** Reading
`cell["value"]` unconditionally raises `KeyError` the first time a property is
absent — which `OPTIONAL MATCH` produces routinely. Always:

```python
value = cell.get("value")        # None when cell["type"] == "null"
```

Nesting is not consistent, so check per type. A `list` cell contains **typed
cells**:

```json
{"type": "list", "value": [{"type": "vertex_id", "value": 2002},
                           {"type": "vertex_id", "value": 2003}]}
```

A `path` cell uses a **third encoding of its own** (partly plain, partly tagged
with capitalised names) — see [Path queries](#path-queries).

A mutation without `RETURN` returns `"columns": []`, `"rows": []`,
`"read_epoch": null`. That is success, not an empty result. Supported mutation
`RETURN` clauses produce their declared columns and rows.

`read_epoch` is the storage sequence the read was pinned to. It grows with
database activity — a few thousand on a lightly used instance — and the `1` in
the example above is simply an early value. Use `bookmark` for consistency
reasoning; `read_epoch` is diagnostic only.

Errors use a different envelope:

```json
{"error": {"code": "invalid_request", "message": "OpenCypher parse error: Invalid input 'R': expected ')'"}}
```

| Status | `code` | Meaning |
|---|---|---|
| 400 | `invalid_request` | Parse error, unsupported construct, missing parameter |
| 401 | `unauthenticated` | Missing or wrong bearer token |
| 422 | *(none)* | The body could not be deserialized at all — see below |
| 4xx | `resource_exhausted` | An admission-control limit was exceeded — batch items (1024) or `page_size` (4096). Both name their limit in the message |
| 500 | `internal` | Server-side failure — an unknown `cell_id` surfaces here |

**A third envelope exists.** If the request body is malformed — most commonly a
missing `cell_id`, which is **mandatory on every request** — the server answers
**422** with a bare framework string and *neither* `rows` nor `error`:

```text
Failed to deserialize the JSON body into the target type: missing field `cell_id` at line 1 column 49
```

The `at line 1 column N` suffix varies with the request body; match on the
prefix, as with every other error.

A client that branches only on `rows` versus `error` reads this as zero rows.
Guard explicitly:

```python
if "error" in payload:  raise ...
if "rows" not in payload:  raise ...   # 422, or anything unexpected
```

## Result-column names

Legacy read queries reject repeated result-column names with HTTP 400. This
includes each `UNION` arm and the parameterized neighbor-read batch. An `AS`
alias is decoded as an identifier; an unaliased column keeps its written
expression. For example, `RETURN 1, 1.0` names two different columns, as do
`RETURN true, TRUE` and `` RETURN a.age, `a`.`age` ``. Names are case-sensitive;
different names may return the same value.

### Open parity gaps: result names and refusals

The following are known bugs or missing features, not intended differences.
They were checked against Neo4j 5.26.33 over Bolt and against HydraDB over
both HTTP and Bolt. Preserving display-name metadata across the other engines
is planned; until it lands, use explicit, distinct aliases.
The examples below use `MATCH (a:ColumnProbe {id: 1})` before the shown
`RETURN`, with `a.age = 30`.

| Engine | Query or shape | Current difference from Neo4j |
|---|---|---|
| Experimental, DataFusion | `RETURN a.age, a.age`, or `` RETURN a.age, a.id AS `a.age` `` | Returns duplicate names instead of refusing the query. A leading comment before a repeated expression does not prevent this gap. |
| Experimental, DataFusion | `RETURN true, TRUE` | Returns names `["true", "true"]`; Neo4j returns `["true", "TRUE"]`. |
| Experimental, DataFusion | `RETURN '\u00e9', 'é'` | Names both columns after the decoded value; Neo4j preserves the escape in the first name. Experimental also drops the quotes. |
| Experimental, DataFusion | `` RETURN a.age, `a`.`age` ``, `RETURN (a.age), a.age`, or `RETURN a /*hi*/ . age, a.age` | Canonicalizes both names to `a.age`; Neo4j preserves quoting, parentheses, and internal comments in each name. |
| Experimental, DataFusion | `` MATCH (`名`:ColumnProbe {id: 1}) RETURN 'é', `名`.age `` | Both remove the binding's backticks from the second name. Experimental also names the first column `é` rather than `'é'`. |
| Legacy | ``` RETURN a.id AS `a``b`, a.age AS y ``` | Refuses the escaped-backtick alias; Neo4j, experimental and DataFusion return names ``["a`b", "y"]``. Experimental can also report a legacy parse error, rather than a duplicate-name error, when this escaped alias is repeated. |
| All | `RETURN 9223372036854775808 AS x, 0 AS x` | Refuses the duplicate name; Neo4j reports that the integer is too large first. |
| Experimental | A `UNION` arm has both duplicate names and a different column count | May report incompatible arm column names before the duplicate-name error. |
| DataFusion | `RETURN count(1), count(1.0)`, `count(*)`, `WITH`, `UNION`, or the neighbor-read `UNWIND $rows` batch with a list of maps | These forms are currently unsupported in this engine. A refusal here does not prove that duplicate-name validation ran; Neo4j accepts the corresponding distinct-name forms. |
| Bolt, all engines | Duplicate-name and other preparation refusals above | Uses `Neo.ClientError.Statement.InvalidSyntax`; Neo4j uses `Neo.ClientError.Statement.SyntaxError`. HTTP uses 400 with `invalid_request`; diagnostic wording differs by engine. |

## The dialect: what is rejected

Valid Neo4j that at least one HydraDB engine rejects. **Check the "Rejected by"
column first**: official images default to the experimental engine, which runs
many of these reads. See [Query engines](#query-engines) for engine selection.

Experimental lowers most mutations through the legacy frontend, so a pattern it
accepts in a read can still be rejected in a write.

The messages below are the distinctive part of what legacy returns, and what
experimental returns for the writes it rejects. Most arrive **wrapped** as
`OpenCypher query is not supported yet: <text> in Query engine`. Match on a
substring, never on the whole string. DataFusion words its rejections
differently.

| You wrote | Rejected by | Rejected with | Write instead |
|---|---|---|---|
| `RETURN *` | Legacy, DataFusion | `RETURN * is not executable in Query engine` | Name every column: `RETURN b.id AS id` |
| `(a)-[:FOLLOWS*1..2]-(b)` | Legacy, DataFusion | `variable-length undirected relationships are not executable` | Pick a direction: `-[:FOLLOWS*1..2]->`. A one-hop `(a)-[:FOLLOWS]-(b)` read works on every engine |
| `MERGE (a {id: 1})-[:FOLLOWS]-(b {id: 2})` | All | `undirected relationships are not executable` | Pick a direction: `-[:FOLLOWS]->`. DataFusion rejects relationship `MERGE` in either form |
| `[:FOLLOWS*]`, `[:FOLLOWS*2..]` | Legacy, DataFusion | `unbounded variable-length MATCH requires an explicit …` | Bound it: `[:FOLLOWS*1..3]` |
| `(a)-->(b)`, `(a)-[r]->(b)` in a read | Legacy | `relationship pattern must have exactly one type` | Name the type: `-[:FOLLOWS]->` |
| `-[:FOLLOWS\|LIKES]->`, `-[*1..2]->` in a read | Legacy, DataFusion | same message | Name one type. For one-hop patterns, run one query per type; for variable-length patterns that misses paths mixing types |
| `MATCH (a)-[r]->(b) DELETE r`, or `SET r.w = 1` | Legacy, experimental | same message | Name the type: `-[r:FOLLOWS]->` |
| `MATCH (a) RETURN a.id` | Legacy | `node-only MATCH requires an id, label, or property predicate` | Anchor it: `MATCH (a:Person)` or `MATCH (a {id: 1})` |
| `WITH b.id AS x` | Legacy | `WITH pass-through supports only bare identifiers` | `WITH` cannot reshape; project in `RETURN` |
| `MERGE (n {id: 1}) SET n.name = 'x'` | Legacy, experimental | `MERGE with following clauses is not executable` | Two statements: `MERGE`, then `MATCH … SET` |
| `RETURN p` (any path binding) | Legacy, DataFusion | `RETURN currently supports <binding>.<property> or count(*)` | Return properties, or use `CALL algo.SPpaths … YIELD path` |
| `RETURN b.id + 100` | Legacy, experimental | same message on legacy | Compute client-side. Experimental rejects arithmetic only on the native `id`: `RETURN b.age + 100` works there |
| `UNWIND [7,8] AS n RETURN n` | Legacy | `row execution currently supports MATCH/WITH clauses` | Compute the list client-side |
| `UNWIND [7,8] AS n CREATE …` | Legacy, experimental | `UNWIND batch input must be a parameter` | Pass a parameter — see below |
| `UNWIND $rows AS row MERGE (a)-[:R]->(b)` | All | `UNWIND vertex upsert requires MERGE by id` | Use bare `CREATE` for edges without properties, or `MATCH` the endpoints before `MERGE … SET` for edges with IDs |
| `UNWIND $rows AS row MERGE (n {id: row.id}) SET n.name = row.name` | Legacy, experimental | `UNWIND vertex upsert requires exactly one SET label` | Add the label: `SET n:Person, n.name = row.name` |
| `UNWIND $rows AS row CREATE (a:Person {..})-[:R]->(b:Person {..})` | Legacy, experimental | `UNWIND batch node patterns do not …` | Labels cannot go in the batch *pattern* — see the two batch shapes below |
| `count(DISTINCT b.id)` | Legacy | `DISTINCT aggregate arguments are not executable` | `DISTINCT` works as a row projection, not inside an aggregate |
| `EXPLAIN …` | Legacy, DataFusion; experimental for writes | `EXPLAIN, PROFILE and CYPHER statement options are not supported` | Send the statement without the prefix. Experimental returns a plan for reads. Nothing runs when it is refused, so `EXPLAIN` in front of a write changes no data |
| `PROFILE …` | All | same message | Send the statement without the prefix |
| `CYPHER 5 …` | All | `OpenCypher parse error: Invalid input …` | Send the statement without the prefix |

Standalone `CREATE (n {id: 1})` is supported and creates an edgeless node.

**The bulk seeding example uses two batch shapes:**

| Shape | What it does | Labels | Properties |
|---|---|---|---|
| `UNWIND $rows AS row CREATE (a {id: row.src})-[:R]->(b {id: row.dst})` | creates edges and their endpoint nodes | **no** — a label in the pattern is rejected | no |
| `UNWIND $rows AS row MERGE (n {id: row.id}) SET n:Person, n.name = row.name` | creates edgeless nodes **and labels/updates existing ones** | exactly **one**, via `SET` | **yes** — after the label |

Two consequences of the second shape, and the second is easy to miss:

- It can create **edgeless** nodes in a batch; a standalone `CREATE` can also
  create an edgeless node.
- Run it over ids that **already exist** and it attaches the label to all of
  them in a single request, leaving their edges untouched. That is what makes
  the two-request bulk recipe possible — see
  [Batch writes](#batch-writes).

**Properties batch too, as long as the label assignment comes first.** Exactly
one `SET n:Label` is required; property assignments may follow it in the same
`SET`:

```cypher
UNWIND $rows AS row MERGE (n {id: row.id})
SET n:Person, n.name = row.name, n.city = row.city
```

Dropping the label half is what fails (`UNWIND vertex upsert requires exactly
one SET label`) — not the properties. So a bulk load is **two requests**: this
node batch carrying labels and properties, then an edge batch. Write the
**labels first** — the reverse order leaves a window in which the nodes exist
unlabelled and undetectable. See [Batch writes](#batch-writes) for the full
recipe and why the ordering matters.

On legacy, `shortestPath(...)` itself **parses and executes**. What fails is
returning the path binding — and that fails identically for any path binding, shortest or not.
Use `algo.SPpaths` when you need the path itself; `shortestPath` is fine if you
only return properties of its endpoints.

**`RETURN` is narrow on legacy.** It accepts `<binding>.<property>`, aliases, and
aggregates (`count`, `sum`, `avg`, `collect`) — no arithmetic, no expressions, no
bare entity columns. Inside an aggregate, `count(n)` / `count(r)` count non-null
node / relationship bindings, and `collect(n)` / `collect(r)` return entity
lists. Legacy `sum` and `avg` reject graph entities, including on an empty match.
See [Aggregate arguments and engine differences](#aggregate-arguments-and-engine-differences)
for the remaining restrictions; an aggregate argument is not a bare `RETURN` column.

Integer-property `sum` and `avg` accept negative values. An integer `sum`
returns an integer when its final total fits signed 64-bit INTEGER, otherwise
a FLOAT; `avg` returns FLOAT when at least one non-null value contributes,
otherwise null. Both retain a widened exact integer total until
finalization.

**Aggregate parity follow-ups.** The signed-integer fix does not close the
following gaps, verified against Neo4j 5.26.33. `SUM` and `AVG` below mean
`MATCH (n:L) RETURN sum(n.value)` and `avg(n.value)` over the listed stored
values; `MAX` is `2^63 - 1` and `MIN` is `-2^63`.

| Case | Neo4j 5 | HydraDB legacy and experimental |
|---|---|---|
| `SUM [MAX, 1, -1]` or `[MIN, -1, 1]` | FLOAT at the corresponding boundary | INTEGER `MAX` or `MIN` |
| `SUM [MAX, 1, -MAX]` | FLOAT `0.0` | INTEGER `1` |
| `SUM [MAX, MAX, MIN, MIN]` | FLOAT `0.0` | INTEGER `-2` |
| `SUM [MAX, 1025]` | `9.223372036854778e18` | `9.223372036854776e18` |
| `AVG [MIN, MAX]` or `[MAX, MAX, MIN, MIN]` | `0.0` | `-0.5` |
| `AVG [MAX, 1, -MAX]` | `0.0` | `0.3333333333333333` |
| `AVG [2^53 + 1, 1]` | `4503599627370496.0` | `4503599627370497.0` |
| `AVG [MAX, 1, -1]` or `[MAX, -1, 1]`; the negative-boundary counterpart behaves similarly | `3.074457345618259e18` | `3.0744573456182584e18` |

Neo4j switches an integer SUM to floating-point accumulation at the first
signed overflow and keeps it floating point; HydraDB classifies only the
exact final total. Reordering the values can therefore change Neo4j's type
and rounding without changing HydraDB's. This also affects experimental
`sum(DISTINCT n.value)` and literal-`UNWIND` aggregates. AVG retains an exact
integer total before dividing, unlike Neo4j's floating-point averaging;
experimental mixed-float AVG can also differ in the last digit, for example
`[MAX, 1, 0.5]` gives the same pair of positive results in the last table row.
Intermediate-promotion and averaging parity remain follow-up work.

The nearby input, expression, and error differences are follow-ups too:

| Shape | Neo4j 5 | HydraDB |
|---|---|---|
| Float or mixed integer/float properties, such as `[1.5, 2.5]`, `[1, 2.5]`, `[-7, 0.5]`, or `[MAX, 1, 0.5]` | Numeric SUM/AVG, e.g. `4.0`/`2.0` for the first pair | **Legacy still rejects both aggregates with `requires integer values`.** Experimental accepts them, subject to the rounding and non-finite limits here |
| String or boolean inputs, including mixed numbers/strings, mixed numbers/booleans, and Unicode strings | Bolt `Neo.ClientError.Statement.TypeError` | Both engines reject them with Bolt `Neo.ClientError.Statement.InvalidSyntax`; experimental's message carries `22G03`. The error-code mapping is not yet compatible |
| `[1e308, 1e308]` | SUM is Infinity over Bolt; AVG is finite `1e308` | Legacy rejects float inputs. Experimental rejects both results with `non-finite floating-point values are not supported`; its total overflows before AVG divides |
| `UNWIND [MAX, 1] AS x RETURN sum(x) = MAX` with the boundary literals substituted | `true` | Experimental returns `false`: its mixed numeric comparison retains exact magnitudes rather than rounding the integer to FLOAT |
| `UNWIND [MAX, 1] AS x RETURN toInteger(sum(x))` | INTEGER `MAX` | Experimental rejects the out-of-range FLOAT with `22003` rather than clamping it |
| Literal `UNWIND ... RETURN sum(x)` and `sum(DISTINCT n.value)` | Supported | Legacy refuses these shapes. Experimental supports them, with the accumulation differences above |
| SUM/AVG with the DataFusion engine | Supported | Refused with `function lowering is not implemented` |
| A stored property named `値`, even backtick-quoted | Can be written and aggregated | Legacy and experimental reject its write with `invalid property key component: 値`; DataFusion returns Bolt `Neo.DatabaseError.General.UnknownError`. The fixture cannot reach aggregation until key-name parity is implemented |

Historical or native/imported unsigned integer properties above `MAX` can
still reach aggregation, although public HTTP integer parameters now reject
them and legacy scalar literals are range-checked (see
[Integer inputs and known numeric compatibility gaps](#integer-inputs-and-known-numeric-compatibility-gaps)).
The Neo4j Bolt driver cannot encode these inputs as INTEGER. These are not
Neo4j-compatible aggregate cases: legacy and experimental return FLOAT for
`SUM [2^63]` and `SUM [2^64 - 1, -1]`, but INTEGER `MAX` for
`SUM [2^63, -1]`. Stored unsigned inputs are not narrowed or rewritten.

**On legacy, a relationship pattern must name exactly one type**: `-[r]->` and
`-[:A|B]->` are both rejected. Experimental accepts both in reads, and
DataFusion accepts `-[r]->` but not `-[:A|B]->`. In writes, experimental has the
same one-type rule as legacy.

No engine enumerates the types present (`CALL db.relationshipTypes()` fails). To
count every relationship in the graph, use `MATCH ()-[r]->() RETURN count(r)` on
experimental or DataFusion. On legacy, your application must already know which
types it wrote: scan once per known type and sum.

**Legacy has no unanchored node scan**: a node-only `MATCH (a)` needs an id,
label, or property predicate. Experimental applies the same rule in writes, but
not in reads. A typed relationship pattern needs no anchor on any engine, so
`MATCH ()-[:FOLLOWS]->() RETURN count(*)` counts every `FOLLOWS` relationship.
Add a label to count only those whose source carries it:

```cypher
MATCH (a:Person)-[:FOLLOWS]->(b) RETURN count(*) AS total
```

**The labelled count is only complete if every source node carries the label.**
The anchor constrains the *source* of the edge, so an edge whose source was never
labelled is invisible to it — and the result is silently too low, with no error.
Verified: two edges created, one source labelled, `count(*)` returned **1**.

That is exactly the state the two-request bulk recipe passes through — edges
first, labels second. **If the label batch fails or is interrupted, every
label-anchored count is permanently wrong**, and the orphaned nodes cannot be
found by any query (see
[An id-anchored MATCH does not prove the node exists](#an-id-anchored-match-does-not-prove-the-node-exists)).

So: label your nodes when you create them, treat the label batch as part of the
write rather than a follow-up, and reconcile the count against the number of
edges you believe you wrote before trusting it.

An undefined parameter fails fast with `missing OpenCypher query parameter
$missing` rather than binding null. **Binding a parameter to `null` is also
currently rejected**, over both HTTP and Bolt; it is not the same as writing a
literal `null`. This affects ordinary `MATCH` queries as well as procedures.
Neo4j accepts a null binding, for example returning no rows for
`MATCH (n:Entity) WHERE n.name = $v RETURN n.id` with `v = null`.

The current Bolt code for a missing parameter is
`Neo.ClientError.Statement.InvalidSyntax`, rather than Neo4j's
`Neo.ClientError.Statement.ParameterMissing`. When several bindings are absent,
the native path parser reports the first, not all their names. Null binding and
missing-parameter error parity remain follow-up gaps.

### Engine-specific differences checked with Bolt summaries

These neighbouring cases were compared with the same queries on real Neo4j
5.26.33. They remain compatibility gaps; the summary fix does not add new
Cypher forms or change parameter semantics.

| Query or input | HydraDB compared with Neo4j |
|---|---|
| `CREATE (n {id: $id}) RETURN n.id AS id` | DataFusion returns the id like Neo4j; legacy and experimental reject CREATE with following clauses. |
| `MATCH (a {id: $a})-[r:R]->(b) DELETE r RETURN count(r) AS deleted` | Legacy and experimental return the deletion count, including zero. DataFusion rejects `count` in mutation RETURN; Neo4j accepts it. |
| `MERGE (a {id: $a})-[:R]->(b {id: $b})` | Legacy and experimental support the relationship pattern. DataFusion rejects multi-entity MERGE; Neo4j accepts it. |
| `UNWIND $rows AS row MATCH (n {id: row.id}) SET n.name = row.name` and the corresponding edge CREATE batch | Legacy and experimental accept row-map batches. DataFusion rejects these forms, including the empty SET batch; Neo4j accepts them. |
| `MATCH (a {id: $a}), (b {id: $b}) CREATE (a)-[:R]->(b)` | All three engines reject this matched-CREATE shape; DataFusion reports that one path pattern per MATCH is supported. Neo4j accepts repeated execution and creates parallel relationships. |
| `MATCH (n {id: $id}) DETACH DELETE n` | Legacy and experimental accept it. DataFusion currently refuses the DETACH DELETE provider capability; Neo4j accepts it. |
| `MATCH (n {id: $id}) SET n.name = null` | DataFusion removes the property like Neo4j. Legacy and experimental reject the null literal in a property assignment. |
| A driver parameter set to `null`, including `RETURN $value AS value` | All three engines reject it with a parameter TypeError. Neo4j accepts null parameters and omits null properties on CREATE. |
| `RETURN $value AS value` without MATCH | Experimental and DataFusion return booleans, signed integers, finite floats, strings and flat integer lists like Neo4j. Legacy rejects this row-query shape. |
| Unicode property values, such as `雪` | Supported on all three engines, including empty strings and signed-integer boundaries. Unicode labels, such as `` CREATE (n:`例` {id: 1}) ``, are rejected: legacy/experimental report invalid syntax, DataFusion currently reports an internal error. Neo4j accepts both. |
| `CREATE (n {id: $id})` with negative id | All three engines reject it; legacy/experimental use InvalidSyntax and DataFusion uses TypeError. Neo4j accepts negative `id` properties. Zero and the maximum signed 64-bit id are accepted on all three engines. |
| `RETURN 9223372036854775807 + 1 AS value` | Neo4j reports ArithmeticError. Legacy rejects the row-query shape; experimental reports numeric range failure and DataFusion reports a protocol integer-range failure, both currently encoded as InvalidSyntax. |

The `id` identity rules also affect batches: repeating an endpoint id reuses a
HydraDB node, whereas Neo4j's CREATE makes another node with that property.
See [Identity and idempotency](#identity-and-idempotency).

### Integer inputs and known numeric compatibility gaps

For portable Cypher properties, use signed 64-bit integers:
`-9223372036854775808` through `9223372036854775807`. Ordinary HTTP integer
parameters and typed `integer`/`unsigned` parameters outside that interval are
rejected before query dispatch on **all three engines**, including integers
inside lists, maps and later `UNWIND` batch rows. Integer-spelled JSON tokens
are checked before conversion can round them into floats. The refusal is HTTP
400 `invalid_request`, naming the parameter and its exact integer. The typed
`unsigned` label does not grant a wider Cypher parameter range.

The **legacy** frontend also rejects oversized scalar integer literals in
predicates, projections, property maps, property lists and mutations, including
unary-plus forms. A relationship's `id` property is an ordinary scalar here;
only a node-pattern identity map has the exception described below. Signed
boundaries remain exact through HTTP writes and Bolt reads. Explicit floating
tokens such as `9223372036854775808.0` and `1e19` remain floats, and numeric
strings remain strings. An explicitly typed `float` parameter also keeps float
semantics when its payload is spelled as an integer; it may round, as any
binary64 conversion can. Use integer parameters for exact integers.

The following are **known gaps from Neo4j 5, not intended compatibility
semantics**. They need follow-up fixes; rejecting an input in one route does
not make the other routes safe. Here, `B` means `9223372036854775808`, one past
the signed maximum, and `U` means `18446744073709551615`, the unsigned maximum.

- **Alternate literal frontends are still wider.** Experimental and DataFusion
  reads can accept `B` in comparisons, membership lists, aggregate arguments
  and property maps that Neo4j rejects with `SyntaxError: integer is too
  large`. Experimental HTTP can even project `B` or `U`; Bolt cannot encode
  those results. DataFusion rejects oversized projected integers at its output
  boundary, rather than rejecting
  the literal before evaluation. Experimental mutations use legacy lowering
  and reject these scalar literals, but **DataFusion literal mutations can
  persist them without `RETURN`**. For example,
  `SET n.value = 2, n.other = 9223372036854775808` succeeds there and changes
  both properties, where Neo4j rejects the statement without changes. This
  affects `CREATE`, `MERGE`, `SET`, lists and relationship properties,
  including a relationship property named `id`. Use signed parameters rather
  than out-of-range literals; a successful DataFusion acknowledgement is not
  proof of Neo4j semantics. Experimental `+9223372036854775808` and
  `sum(9223372036854775808)` fail numeric evaluation with GQL `22003`, rather
  than Neo4j's refusal of the positive literal during parsing.
  Aligning frontend range validation is follow-up work.
- **Parentheses lose a literal-boundary distinction.**
  `MATCH (n {id: 1}) RETURN -(9223372036854775808) AS value` returns the signed
  minimum in HydraDB, and `SET n.x = -(9223372036854775808)` can store it.
  Neo4j rejects the positive literal inside the parentheses as too large.
  Unparenthesized `-9223372036854775808` is legal in both. Preserving this
  syntax distinction is a follow-up.
- **Negation overflow has the wrong error class.** Negating the signed
  minimum again, for example `--9223372036854775808`, `-(-9223372036854775808)`
  or `SET n.x = -$v` with `$v` equal to the signed minimum, gives Neo4j's
  `ArithmeticError: long overflow`. Legacy lowering instead reports a parse
  error (Bolt `Neo.ClientError.Statement.InvalidSyntax`, HTTP 400
  `invalid_request`). Experimental numeric evaluation uses GQL status `22003`
  but also exposes Bolt `InvalidSyntax`. DataFusion can persist the unsigned
  result of a parameter negation. Checked arithmetic and consistent error
  classification need a follow-up.
- **Non-decimal and leading-zero spellings are not aligned.** Neo4j accepts
  `0x10`, `0o17`, `0x7FFFFFFFFFFFFFFF` and `-0x8000000000000000` as integers.
  Legacy scalar lowering rejects these, even reporting a small `0x10` as
  "integer is too large"; experimental mutations inherit that refusal.
  Alternate read frontends accept more spellings, including the oversized
  positive `0x8000000000000000` that Neo4j rejects. Conversely, leading-zero
  decimal spellings such as `0123` and `09223372036854775807` can be accepted
  where Neo4j rejects them. Radix decoding, lexical validation and accurate
  error messages need follow-ups.
- **Node identity is not a portable scalar integer domain.** Legacy and
  experimental node-pattern maps such as `{id: B}` or `{id: U}` can address
  unsigned identities that Neo4j refuses as oversized literals. HTTP can
  return those identities as exact `vertex_id` values, but Bolt cannot return
  an identity above the signed maximum; DataFusion `CREATE` with identity `U`
  fails with HTTP 500 instead, although identity `B` succeeds. Negative
  pattern identities such as `{id: -1}` are refused by HydraDB, while Neo4j
  permits negative `id` property predicates and creates. Legacy/experimental
  also refuse `SET n.id = 3`, where Neo4j permits updating an ordinary `id`
  property. The unsigned identity
  exception does not apply to `WHERE n.id = B`, relationship properties or
  oversized HTTP ID parameters. Cross-engine identity and Bolt compatibility
  remain follow-ups; use non-negative signed identities for portable clients.
- **Oversized windows do not consistently fail at parsing.** For
  `MATCH (n {id: 1}) RETURN n.id SKIP 9223372036854775808`, legacy and
  experimental can return no rows rather than Neo4j's too-large syntax error.
  With the same `LIMIT`, legacy reports HTTP 429 `resource_exhausted` and
  experimental can return rows. DataFusion refuses these pagination forms
  even with a small valid window. Window literal validation and error
  classification need a follow-up.
- **Float range and mixed comparisons still differ.** `SET n.inf = 1e400`
  succeeds and persists infinity on all three Hydra engines, although Neo4j
  rejects the statement as an oversized float. Legacy Bolt can return the
  infinity, but HTTP cannot represent it; experimental/DataFusion also refuse
  subsequent reads through their own adapters. A legacy literal projection
  can likewise return infinity over Bolt while HTTP fails serialization.
  Conversely, an ordinary HTTP parameter spelled `1e400` is refused with HTTP
  400 `invalid_parameter`, while Neo4j's HTTP endpoint accepts infinity.
  Comparing an integer property equal to `9223372036854775807` with the float
  literal `9223372036854775808.0` can produce no match in HydraDB where Neo4j
  matches. Float parsing, comparison and transport policy need follow-ups.
- **HTTP null and negative zero retain older differences.** An ordinary
  parameter with JSON `null` is refused with HTTP 400, where Neo4j accepts
  null. A raw JSON parameter `-0` becomes a floating negative zero rather than
  Neo4j's integer zero; Cypher literals `-0` and `0` are integer zero in both,
  and `-0.0` is a float. Null support and JSON negative-zero decoding need
  follow-ups.
- **Some neighboring query forms are unsupported regardless of range.**
  Legacy direct parameter projections such as `RETURN $v` or `RETURN -$v`,
  and comparison projections such as `RETURN n.big = 1.0`, are refused even
  for small valid values. Legacy and experimental also refuse the tested
  `CREATE (...) SET ...` form and `MERGE` with a list-valued node constraint;
  DataFusion refuses the tested relationship `MERGE` property-map form and
  `sum(1)`/`count(1)`. Neo4j accepts those forms. These support gaps need
  follow-ups; an unsupported-form refusal does not establish integer-range
  validation. Use supported stored-property reads when testing parameter
  precision.

Historical unsigned properties and native/imported data are not rewritten by
the ingress checks. Such properties remain readable through legacy HTTP, but
an unsigned value outside the signed range still cannot cross Bolt. Computed
values and copies of historical properties also need a common Cypher value
policy; the current ingress checks are not a guarantee that every stored
property is Bolt-readable.

### Unicode string literals

Standard Cypher string literals decode `\uXXXX` escapes, including UTF-16
surrogate pairs: `'\u00e9'` is `é` and `'\uD83D\uDE00'` is `😀`. Malformed
hex escapes and unpaired surrogates are rejected before mutation effects.
This is stricter than Neo4j 5.26, which accepts lone surrogates. An escaped
backslash is literal text (`'\\uD800'` is the six characters `\uD800`), and
parameters are data, never escape-decoded.

HTTP string parameters containing unpaired JSON surrogate escapes are also
refused; Neo4j's HTTP endpoint instead accepts them and returns replacement
`?` characters. This is another compatibility gap requiring a follow-up.
Over Bolt, the official Python driver refuses those unpaired-surrogate
strings before sending them to either server.

These rules cover the legacy, experimental and DataFusion Cypher frontends,
not the separate native-procedure argument lexer; prefer parameters for
Unicode in native-procedure arguments. The ANTLR frontend also recognizes
eight-digit `\UXXXXXXXX` escapes; the legacy frontend leaves `\U` as text.

### Unicode identifiers and remaining Neo4j 5 gaps

Unquoted variables, result aliases, parameter names and row-map fields can use
Unicode names: `MATCH (straße:P) RETURN straße.id AS größe`, `$größe` and
`row.größe` preserve their exact spelling. Composed `é` and decomposed `é`
remain different names. As in Neo4j 5.26, unquoted names use the Unicode 13
alphabet in the Basic Multilingual Plane; a newer letter such as `Ᲊ` or an
astral letter such as `𐐀` needs backticks. Digits and combining marks may
continue a name but cannot start it. Invalid numeric tails such as `1e+é`
remain errors. LF, CRLF and lone CR terminate line comments without hiding
the next clause.

The following are **remaining compatibility gaps**, verified against Docker
Neo4j 5.26.33 over Bolt and against HydraDB over both Bolt and HTTP. They need
follow-up work; Unicode identifier support does not resolve them. Engine
selection applies to the whole request, including parameter admission.

| Query shape | Neo4j 5.26 | HydraDB difference |
|---|---|---|
| A doubled backtick inside an existing quoted name, such as ```MATCH (`a``straße`:P {id: 1}) RETURN `a``straße`.id``` | Accepts the name `a` + backtick + `straße` | Legacy refuses it during parsing. Experimental and DataFusion accept it. |
| Deprecated unquoted identifier characters, such as `UNION$größe`, `a¢` and `ⸯ` | Accepts them, with deprecation warnings | Legacy accepts them. Experimental and DataFusion use the Cypher 25 alphabet and refuse them; quote the whole name with backticks. |
| Missing Unicode labels or properties: `MATCH (n:Größe) RETURN n.id` or `MATCH (n:P {größe: 1}) RETURN n.id` | Returns no rows | Legacy and experimental refuse these persisted-name components. DataFusion returns no rows for these read shapes. Unicode relationship types are also refused by legacy and experimental. This is separate from variable, parameter and row-field spelling. |
| A null parameter, including `$größe`, or a null inside a row-map parameter | Accepts it and applies Cypher null semantics | All three engines refuse null at the public parameter boundary. The literal `null` is supported; passing a null is not equivalent. |
| `MATCH (n:P {id: 1}) RETURN $größe AS value` with an integer, float, string or boolean parameter | Returns the supplied value | Legacy refuses parameter expressions in `RETURN`. The same scalar parameters work in supported predicates; experimental and DataFusion return them. |
| Arithmetic on the native ID, such as `MATCH (straße:P {id: 1}) RETURN 0x1e+straße.id AS größe` | Returns `31`; `0o7+straße.id` returns `8` | Legacy refuses the projection. Experimental reports a non-number operand, and DataFusion reports a planning/coercion error. Identifier parsing does not make the native ID an arithmetic number. |
| `ORDER BY`, `UNION`, comma-separated patterns in one `MATCH`, or labels on an expanded target, such as `MATCH (a:P)-[:LINK]->(b:P)` | Executes these forms | DataFusion's current query slice refuses them before execution. This includes the ordered `MATCH (straße:P) RETURN straße.id AS id ORDER BY id` example; the anchored query without ordering works. |
| A list of row maps consumed by `UNWIND`, such as `UNWIND $rows AS row MATCH (n {id: row.id}) SET n.v = row.größe` | Writes the supplied field value | Legacy and experimental execute the batch. DataFusion refuses the composite parameter before the write, so a subsequent read retains the previous value. |
| Unaliased read columns ``RETURN é.id, `é`.id`` | Preserves distinct written names `é.id` and `` `é`.id `` | Legacy preserves both names. Experimental and DataFusion report both as `é.id`; use distinct explicit aliases when consuming these engines' columns. |
| `MATCH (é:P {id: 1}) RETURN count(é)` | Returns the matching row count | Legacy refuses this binding argument; experimental accepts it, while DataFusion refuses the function. This is separate from `count(*)` and supported property counts. |
| `MATCH (é:P {id: 1}) SET é.v = 2 RETURN count(é)` | Returns the count under the written name `count(é)` | Legacy and experimental preserve the name and count. DataFusion refuses the mutation's count expression, including when it has an explicit alias. |

Refusal diagnostics also remain different. For the invalid syntax above, Bolt
reports `Neo.ClientError.Statement.InvalidSyntax` rather than Neo4j's
`Neo.ClientError.Statement.SyntaxError`. A missing `$größe` is likewise
reported as `InvalidSyntax`, not Neo4j's `ParameterMissing`. HTTP reports
these failures as `invalid_request`; null parameter admission instead returns
`invalid_parameter`. These classifications need a separate protocol follow-up.

### Comparison compatibility follow-ups

In the legacy engine, an ordered `WHERE` comparison between unrelated property
types is null, so the row is dropped even under `NOT`. Numbers compare by value
across integer and float representations; booleans, strings and dates compare
within their own domains. Lists compare lexicographically only while their
elements are comparable. An empty list is comparable to every list. This is
predicate ordering, not the total ordering used by `ORDER BY`.
Experimental-mode mutations that use the shared legacy mutation route follow
the same rule; experimental reads have the separate gap below.

The following are unresolved compatibility gaps observed against Neo4j
Community 5.26.33, not intended alternative semantics:

| Area | Current difference from Neo4j 5 |
|---|---|
| Experimental reads | Cross-type ordered predicates can use sort-type ranks instead of null. With `v = 27` and `v = 'x'`, `WHERE a.v > 26` can retain both instead of only the number. This also affects list element domains and projected comparison truth values. |
| DataFusion reads | Ordered predicates also use sort-type ranks. The same no-sort query can retain the string. Queries using `ORDER BY` or `LIMIT` are rejected rather than returning Neo4j's ordered result; the checked `WITH`-before-`DELETE` shape is rejected too. |
| DataFusion mutations | Plain `MATCH (a:Sample) WHERE a.v > 26 SET a.selected = true` or `DELETE a` can also select strings, dates and lists instead of only qualifying numbers. Do not use DataFusion for matched mutations over mixed-type properties until this correctness gap is fixed. Legacy and experimental's legacy mutation route select only the qualifying numbers. |
| Legacy list bounds | Literal list bounds such as `WHERE a.v > [1]`, `[]` or `[date('1970-01-01')]` are rejected by the frontend, although Neo4j executes them. |
| Legacy projections | `RETURN a.v > 26` and other projected comparison expressions are rejected; Neo4j returns a boolean or null for each row. |
| Negative-zero bounds | Legacy and experimental numeric predicates treat `0` and `0.0` as equal to a `-0.0` bound. In the checked Neo4j query, `WHERE a.v > -0.0` includes positive zero, while these engines omit it. |
| Overflow literals | Neo4j rejects `9223372036854775808` and `1e309` with an out-of-range syntax error. Legacy accepts these bounds and can return no rows; experimental accepts the oversized integer bound and rejects the float with a different diagnostic. |
| Mutation result shapes | Legacy rejects the checked `SET ... RETURN ... ORDER BY` shape and `WITH a, a.id AS id DELETE a RETURN id ORDER BY id`. Experimental rejects ordered mutation returns and the aliased `WITH` before deletion. Neo4j executes both. |
| Heterogeneous sorting | `ORDER BY a.v, a.id` uses a different cross-type order in legacy and experimental. For the checked types, Neo4j places lists, dates, strings, booleans, then numbers; legacy places booleans, numbers, strings, dates, then lists. Experimental places lists, booleans, numbers, strings, then dates. Element-domain ordering within heterogeneous lists also differs. |

The experimental cross-type predicate correction is separate from the legacy
fix. Shared engine comparison semantics, the remaining frontend shapes,
negative-zero/overflow behavior, DataFusion mutation safety and heterogeneous
sorting need follow-up work.
Do not assume switching engines removes these gaps.

### What is supported

Verified against a running instance:

- `MATCH` over node patterns and typed, directed relationships; multi-edge paths
  in one `MATCH`; **comma-joined patterns** (`MATCH (a)-[:R]->(b), (c)-[:R]->(b)`)
- `OPTIONAL MATCH`
- Bounded variable-length: `[:FOLLOWS*1..3]`
- Node labels, node and relationship properties, id constraints
- `WHERE` with `=`, `<>`, `<`, `>`, `<=`, `>=` and boolean combinations
- `ORDER BY`, `SKIP`, `LIMIT`, aliases, parameters, `DISTINCT`
- Aggregates: `count(*)`, `count(expr)`, `sum`, `avg`, `collect`; `count` and
  `collect` accept node and relationship bindings as well as scalar arguments
- **Grouped aggregation** — non-aggregated columns act as an implicit
  `GROUP BY`, and **more than one is allowed**:
  `RETURN a.id AS id, a.name AS name, count(*) AS n ORDER BY n DESC LIMIT 10`
  returns id, name and degree together in one request.
  **It emits no row for a node with no matches**, so a person who follows nobody
  is absent from the result rather than present with `0`. Either query each node
  individually (a single-node `count(*)` does return `0`), or default the missing
  ids to `0` client-side.
- `ORDER BY` on an aggregate's alias — `RETURN a.id AS id, count(*) AS n
  ORDER BY n DESC LIMIT 10` (the top-N-by-degree shape) works, and **multiple
  sort keys are accepted**: `ORDER BY n DESC, id ASC`. Use a secondary key
  whenever a top-N can tie, or the winners are non-deterministic
- `UNION` and `UNION ALL`
- Mutations: `CREATE`, `MERGE`, `DELETE`, `DETACH DELETE`, `SET`, `REMOVE`
- `WITH`, only as a pass-through preserving every binding

### Aggregate arguments and engine differences

The Neo4j **5.26.33** baseline was first recorded on **2026-11-19** in Docker.
All **49 read queries** were rerun on **2026-11-27** after merging main
(`a1193f46`), using identical reads on the legacy, experimental and DataFusion
engines over Bolt and the HydraDB HTTP API. The fixture has
three `Entity` nodes, two `RELATES` edges from node 1 to nodes 2 and 3, and two
distinct parallel `PARALLEL` edges from
node 1 to node 2. `count(binding)` counts every non-null occurrence, including
repeated identities; `count(*)` also counts null-extended outer rows.

```cypher
MATCH (n:Entity) RETURN count(n)
-- Neo4j, legacy, experimental: 3

MATCH (n:Entity) OPTIONAL MATCH (n)-[r:RELATES]->(m)
RETURN count(n), count(m), count(r), count(*)
-- Neo4j, legacy, experimental: 4, 2, 2, 4

MATCH (n:Entity) OPTIONAL MATCH (n)-[r:MISSING]->(m)
RETURN count(n), count(m), count(r), count(*)
-- Neo4j, legacy, experimental: 3, 0, 0, 3
```

Legacy `collect` skips null bindings and retains repeated identities. It returns
real graph entities with labels, stored properties, and relationship identity,
type and endpoints, not integer IDs. Bolt uses native driver entities; HTTP
uses typed `node` / `relationship` values inside a `list`. Metadata comes from
the matched read view. Missing pinned metadata is an error, not an empty
entity. Collected entity bytes share the query's result-byte allowance across
aggregate columns and groups.

HydraDB's reserved `id` is virtual: collected nodes carry it as their entity
identity, not as an additional stored property. The equivalent Neo4j fixture
stores `id` in its property map, so Neo4j's collected nodes include that key
too. Do not assume that driver-side `node['id']` works on HydraDB collections;
use the entity identity. Database-local wire IDs and element IDs also differ
between the two stores. Collection order is unspecified without ordering the
input, so the optional-match collections may have different orders.

Experimental entity results now materialize full canonical entities too,
including entities nested in collections and results of entity `min` / `max`.
They are no longer integer-ID substitutes. Bare entity `RETURN` columns remain
unsupported by legacy; accepting a binding inside an aggregate does not enable
that separate projection form.

The table includes supported behavior and **remaining compatibility gaps**, not
alternative Cypher semantics. Remaining aggregate work:

| Argument or query | Neo4j 5 | Legacy | Experimental | DataFusion |
|---|---|---|---|---|
| `count(n)` / typed `count(r)`, including optional and empty matches | Counts non-null bindings, retaining multiplicity | Same | Same | Refuses aggregate lowering |
| `collect(n)` / typed `collect(r)` | Full entities, excluding nulls | Full stored entities | Full stored entities | Refuses aggregate lowering |
| Entity `sum` / `avg` | Rejects during preparation, even on empty matches | Same rejection rule | Rejects nonempty input, but empty input incorrectly returns `0` / `null` | Refuses aggregate lowering |
| Entity `min` / `max` | Returns entity values | Unsupported | Returns entity values | Refuses aggregate lowering |
| `count(DISTINCT n)`, `collect(DISTINCT n)` | Supported | Unsupported | Count works; collection returns full entities | Refuses DISTINCT function lowering |
| `count(unknown)` | Rejects an unbound name | Rejects an unbound name | Incorrectly returns `0` | Refuses aggregate lowering |
| Counting a binding dropped by `WITH` | Rejects the name | Rejects the name | Rejects the name | `WITH` lowering is unsupported |
| A name used as both node and relationship, e.g. `MATCH (n)-[n:RELATES]->() RETURN count(n)` | Rejects conflicting types | Rejects conflicting types | Rejects conflicting types | Rejects the repeated binding |

**Scalar-argument comparison (rerun 2026-11-27).** These remaining differences
also reproduce on the merged tree.

| Argument or query | Neo4j 5 | Legacy | Experimental | DataFusion |
|---|---|---|---|---|
| `count([1,2])`, `collect([1,2])` | Supported | Inline list aggregate arguments are unsupported | Same values as Neo4j | Refuses aggregate lowering |
| `count(date('2024-01-01'))`, `collect(date('2024-01-01'))` | `3` and three date values | Inline date function is unsupported | HTTP returns those values; Bolt needs explicit aliases | Refuses aggregate lowering |
| `count(duration('P1D'))`, `collect(duration('P1D'))` | `3` and three one-day durations | Inline duration function is unsupported | HTTP returns those values; Bolt needs explicit aliases | Refuses aggregate lowering |
| `sum(duration('P1D'))`, `avg(duration('P1D'))` | Three days and one day | Unsupported | Refuses non-numeric input | Refuses aggregate lowering |
| `sum(true)` / `avg('é😀')` | Rejects before reading, including empty input | Rejects nonempty input; empty input incorrectly returns `0` / `null` | Same empty-input validation gap | Refuses aggregate lowering |
| Unquoted Unicode binding, `MATCH (é:Entity) RETURN count(é)` | Returns `3` | Returns `3` | Returns `3` | Refuses aggregate lowering |

DataFusion also refuses these `OPTIONAL MATCH` shapes before aggregation. This
does not mean the query has zero matches; callers must handle the refusal.
Quoted Unicode bindings, literal Unicode strings, `\u00e9`, boolean and numeric
`count` arguments, null exclusion, and scalar property collections agreed on
legacy and experimental in the rerun. Unquoted Unicode bindings now agree too,
preserving the original `count(é)` column name over Bolt and HTTP.

In the rerun, experimental unaliased date/duration aggregate columns failed over
Bolt with an internal error (`result columns changed between cursor pages`); the generated
HTTP column names also included an internal timestamp. Explicit aliases, such
as `count(date('2024-01-01')) AS total` and
`collect(date('2024-01-01')) AS values`, returned the same values as Neo4j over
both protocols. The same workaround worked for the duration example.

Compared with the original 2026-11-19 run, legacy `sum` / `avg` now
accept signed integer inputs and use a widened exact total; integer SUM
promotes to FLOAT when the final total is outside the signed 64-bit range.
Legacy still rejects float and mixed integer/float inputs. Experimental
supports those inputs, with the rounding and non-finite limitations documented
in the aggregate parity tables under
[The dialect](#the-dialect-what-is-rejected). Duration aggregation remains
unsupported. Legacy now rejects the oversized scalar aggregate literal
`9223372036854775808`; experimental and DataFusion retain the alternate-frontend
range gaps described under
[Integer inputs and known numeric compatibility gaps](#integer-inputs-and-known-numeric-compatibility-gaps).
DataFusion refuses the aggregate forms above. Empty scalar
`sum(null), avg(null), collect(null), count(null)` returns `0, null, [], 0`
on Neo4j, legacy and experimental.

### Comparison compatibility depends on the query engine

The legacy and experimental engines treat an ordered comparison between unrelated
scalar types as **null**, not as a comparison of their sort ranks. On experimental,
`RETURN 1 < 'x' AS result` returns null, and on either engine
`MATCH (n:P) WHERE n.age < 'x' RETURN n.id` keeps no integer-valued ages.
`NOT (1 < 'x')` is still null. Numbers remain mutually comparable, booleans
compare with booleans, dates with dates, and strings with strings. Lists compare
lexicographically: an unknown pair is decisive only after an equal prefix;
`[1,null] < [1,2]` is null but `[0,null] < [1,2]` is true.
Experimental record predicates also compare their fields recursively, so
`{a:1} < {a:'x'}` is null; this does not change their total `ORDER BY` order.

This does **not** establish full Neo4j compatibility. The following differences
were measured against Docker Neo4j Community **5.26.33**, selecting `legacy`,
`experimental`, and `datafusion` explicitly on the same HydraDB store. HTTP
queries and auto-commit Bolt queries use the same engine selection. Applications
must know which engine their server selects; the supported forms above are not
a promise that every engine implements every form.

Fixture creation also differs: Neo4j can connect existing nodes with
`MATCH (a {id:1}), (b {id:2}) CREATE (a)-[:SCORED {score:30}]->(b)`;
HydraDB's canonical mutation engine rejected that form. The comparison fixture
used `CREATE (a {id:1})-[:SCORED {score:30}]->(b {id:2})` instead, preserving
the existing endpoint properties. The compared read queries were identical.

**Predicates and query shapes.** These differences remain:

| Engine | Observed difference from Neo4j 5 |
|---|---|
| Legacy | Bare `RETURN` expressions are rejected because row execution requires `MATCH ... RETURN`. The scalar, list, date, map, numeric-boundary, and decimal examples in this section therefore cannot be evaluated as standalone legacy projections. `WITH toFloat('NaN') AS n RETURN ...` also fails because `WITH` requires preceding bindings, and the tested standalone `UNWIND` form is rejected. Type-test predicates such as `n.age IS :: INTEGER` and scoped `CALL (k) { ... }` subqueries are rejected by the parser; the tested property comparison conjoined with literal `true`, `false`, or `null` is also refused. |
| DataFusion | With numeric ages `30,25,40,-1,0,9007199254740993` and one missing age, `WHERE n.age < 'x'` returns all six numeric rows rather than none. `WHERE n.age < 'x' OR n.id = 2` also returns all six instead of only id 2. String properties compared with `> 25` or `> true` kept every tested string row instead of none. With ages `20,'unknown'`, `WHERE n.age > 18 AND true` keeps both rows instead of only the numeric one. |
| DataFusion | Standalone number/string comparisons fail in Arrow casting, and string/boolean or number/boolean comparisons fail during type inference, rather than returning null. `[1] < ['x']` returns true rather than null; `[null] < [1]` and `[1,null] < [1,2]` return false rather than null. For all four ordered operators, the latter null-element pairs return `(false,false,true,true)` rather than four nulls. |
| DataFusion | `date('2026-01-01')` compared with the string `'2026-01-01'` returns `(false,false,true,true)` for `<, <=, >, >=` rather than four nulls. Comparisons between two dates did agree. |
| DataFusion | The tested `ORDER BY ... LIMIT ...` forms, `WITH`, `UNWIND`, `CALL` subqueries, type-test predicates such as `n.age IS :: INTEGER`, labels on expanded relationship targets, record-comparison projections such as `{a:1} < {a:2}`, nested map comparisons, and decimal `M` literals are rejected by the current frontend or result-type inference. These are feature gaps, not empty result sets. |
| Experimental | `42 STARTS WITH 'A'` raises `22G03` (invalid value type), whereas Neo4j 5 returns null. With nodes `(age,name)=(20,'Ada'),('unknown',42)`, `WHERE n.age > 18 AND n.name STARTS WITH 'A'` raises the same error with or without `ORDER BY n.age LIMIT 10`; Neo4j 5 and legacy return the Ada row. DataFusion rejects `STARTS WITH`. |
| Experimental | Reusing an imported endpoint in an ordered relationship window remains unsupported: `MATCH (a:Review546) WHERE a.id = 101 CALL (a) { MATCH (a)-[r:REVIEW546]->(b) WHERE r.score > 18 RETURN r.score AS value ORDER BY r.score LIMIT 1 } RETURN value` is rejected with a correlated-input error, while Neo4j 5 returns `20` when the outgoing edge has score `20`. This existing execution limitation is separate from a residual reading an imported scalar. |

Experimental declines an ordered window with a potentially failing residual,
and a statistics-ranked range whose predicate can fail. These queries use the
generic filter and may read more candidates, preserving errors such as division
by zero rather than turning them into empty results.
Direct-property type tests and boolean/null literals remain eligible for bounded
access; type tests over potentially failing arithmetic operands do not.
An ordered scan also cannot evaluate a residual or sort key that reads bindings
outside its own row. Such `CALL` scalar-import queries retain the generic filter
and sort so their imported values remain visible; candidate budgets still apply.
For `WHERE n.age > 9223372036854775807 AND 1 / 0 > 0 RETURN n.id`, both
experimental and Neo4j 5 raise division by zero with or without
`ORDER BY n.age LIMIT 1` on the numeric-age fixture above.
Legacy rejects the arithmetic predicate; DataFusion raises division by zero
without the ordering and rejects the ordered form. Do not assume these engines
share the same diagnostics.

**Sorting is separate from predicate comparability.** For a property containing
integers, floats, strings, and booleans, ascending `ORDER BY` puts booleans,
then numbers, then strings on legacy and experimental. Neo4j 5 put strings,
then booleans, then numbers. An experimental mixed-domain disjunction can keep
the correct rows but still return them in a different order: for values
`1, 'x', true, false, 1.0, -0.0, 2.5` on ids 1 through 7,
`WHERE n.v >= 1 OR n.v >= 'x' ... ORDER BY n.v ASC, n.id` returned
ids `[1,5,7,2]`, versus Neo4j's `[2,1,5,7]`; descending returned
`[2,7,1,5]`, versus `[7,1,5,2]`. Do not use heterogeneous sort keys for portable
pagination. DataFusion rejected these ordered forms.
The same retained sort policy applies inside experimental records:
`UNWIND [{a:'x'}, {a:1}] AS r RETURN r.a ORDER BY r` returns `1, 'x'`,
whereas Neo4j 5 returns `'x', 1`.

**Numeric limits and diagnostics.** In the table below, each tuple lists the
results of `<, <=, >, >=`, in that order. These are the measured literal
expressions, not inferred mathematical equivalences.

| Left operand | Right operand | Neo4j 5 | Experimental and DataFusion |
|---|---|---|---|
| `9223372036854775807` | `9223372036854775808.0` | `(false,true,false,false)` | `(true,true,false,false)` |
| `-9223372036854775808` | `-9223372036854775808.0` | `(false,false,false,true)` | `(false,true,false,true)` |
| `-0.0` | `0.0` | `(false,true,false,false)` | `(false,true,false,true)` |

With **Bolt float parameters** containing negative and positive zero, Neo4j 5
instead returned `(true,true,false,false)`; experimental and DataFusion still
returned `(false,true,false,true)`. By contrast, the precision-boundary control
`9007199254740993 > 9007199254740992.0` agreed on true.

For Bolt parameters at the negative signed-64-bit endpoint, Neo4j returned
`(false,false,true,true)` for integer `-9223372036854775808` versus float
`-9223372036854775808.0`; experimental and DataFusion returned
`(false,true,false,true)`. The positive endpoint parameter comparison agreed
on `(true,true,false,false)`, unlike the literal result above.

Neo4j rejects `RETURN 9223372036854775808` as an oversized integer literal;
experimental accepts it over HTTP, while DataFusion rejects it at the public
protocol's signed-64-bit boundary. `RETURN 9223372036854775807 + 1` is rejected
by Neo4j, experimental, and DataFusion, but with different diagnostics:
Neo4j reports arithmetic overflow, experimental reports GQLSTATUS `22003`, and
DataFusion reports an out-of-range protocol integer. Keep portable integer
inputs and results within the signed 64-bit range; do not rely on matching
exception classes across engines. Experimental also accepts the decimal
extension `RETURN 1 < 1.5M` and returns true, whereas Neo4j 5 rejects that syntax.

**Parameter restrictions and nonfinite values.** All three HydraDB engines
rejected a null Bolt read parameter and a list parameter containing null,
where Neo4j evaluated their ordered comparisons as null. Null/list literals
in a query and driver-supplied parameters therefore aren't interchangeable.
All three HydraDB engines also reject Bolt parameters
containing NaN or infinity with `float must be finite`, before evaluation.
Experimental rejects the public `toFloat` function; DataFusion rejects the
tested `toFloat` projections or their result-type inference. Neo4j accepts
`toFloat('NaN')`: scalar ordered comparisons are false, while an encountered NaN
list element makes the list comparison null. Its positive infinity compares
above finite integers. These Neo4j forms are not portable HydraDB queries,
even though the experimental engine's internal typed comparisons distinguish
NaN from null. Use finite parameters rather than relying on a NaN fallback.

**Unicode parameters.** Literal comparisons of the character `U+E000` with `'😀'` and of
decomposed `'é'` with `'é'` agreed on less-than in experimental, DataFusion,
and Neo4j 5. With the first pair supplied as Bolt string parameters instead,
Neo4j returned `(false,false,true,true)` and experimental/DataFusion returned
`(true,true,false,false)`. Legacy rejected the standalone projection. Do not
assume that replacing Unicode literals with parameters preserves portable
ordering, or that these strings are normalized before comparison.

### Variable-length traversal differences by engine

Node revisits alone are not a Neo4j difference: a cycle of three distinct
relationships can return to its start at `*3..3` in Neo4j too. Neo4j counts
[relationship-unique paths](https://neo4j.com/docs/cypher-manual/5/patterns/reference/#variable-length-relationships),
so a relationship cannot be used twice in the same path, and different paths
can produce duplicate endpoint rows.

The **legacy** engine currently computes distinct endpoints of walks for its
compiled variable-length shortcut. It can reuse a relationship and collapses
different paths ending at the same vertex. The **experimental** engine agrees
with Neo4j on the following examples, run against Neo4j 5.26.33. With `H` edges
`1 → 2`, `1 → 3`, `3 → 2`, and a separate self-loop `5 → 5`:

| Query | Neo4j and experimental | Legacy |
|---|---|---|
| `MATCH ({id: 1})-[:H*2..2]->(v) RETURN v.id` | `[2]` | `[2]` |
| `MATCH ({id: 1})-[:H*1..2]->(v) RETURN v.id ORDER BY v.id` | `[2, 2, 3]` | `[2, 3]` |
| `MATCH ({id: 1})-[:H*1..2]->(v) RETURN count(*)` | `3` | `2` |
| `MATCH ({id: 5})-[:H*1..1]->(v) RETURN v.id` | `[5]` | `[5]` |
| `MATCH ({id: 5})-[:H*2..2]->(v) RETURN v.id` | `[]` | `[5]` |
| `MATCH ({id: 5})-[:H*2..2]->(v) RETURN count(*)` | `0` | `1` |

The **DataFusion** engine currently refuses these variable-length probes. Its
provider reports unsupported graph traversal; projections with `ORDER BY` or
`DISTINCT`, and `count(*)`, also encounter unsupported lowering forms. This
was checked through a `GraphCluster`-owned shard, the same route the server
uses, rather than a standalone shard that cannot run DataFusion.

These are unresolved compatibility gaps, not intended alternatives to Neo4j.
Path multiplicity, relationship reuse, and the additional boundary
differences below remain open. The overlay-frontier fix does not resolve them.

### Zero-hop anchors and traversal boundaries

For an existing start in the indexed graph, `*0..0` includes that start and
`*0..N` includes it alongside reachable endpoints. There is a separate legacy
zero-hop defect: an isolated existing vertex omitted from the `H` index is
omitted from `*0..0` until a later write selects the overlay path. Conversely,
that path can emit a nonexistent numeric start. In the comparison, isolated
vertex `8` returned `[]` before a tail write and `[8]` afterward; missing
vertex `42` returned `[]` before and `[42]` afterward. Neo4j and experimental
consistently returned `[8]` and `[]`, respectively. This defect remains
open; do not use legacy zero-hop results as an existence check.

The same live comparison checked these neighbouring inputs on a graph with
`6 -[:H]-> 7`. They are also unresolved gaps:

| Input in a variable-length pattern | Neo4j 5 | Legacy and experimental |
|---|---|---|
| `{id: null}` or an absent `{id: -1}` anchor | No rows | Refused id anchor |
| `[:H*2..1]` | No rows | Refused reversed bounds |
| `[:H*256..256]` from `6` | No rows | Bounds above `255` are refused; configured traversal limits also apply |
| An absent `{id: 9223372036854775808}` anchor | Integer literal out of range | Accepted unsigned id, no rows |

The signed-integer boundary `9223372036854775807` can be read as an endpoint
in legacy and experimental. Missing projected properties return `null`, and
a Unicode result alias such as ``AS `終点` `` is preserved by both engines.
Non-ASCII relationship types are a different gap: storage refuses a type
such as `連結`, so the equivalent Neo4j graph cannot be loaded. A legacy read
of that type is refused, while experimental returns no rows for the absent
type. DataFusion refuses the variable-length queries as described above.

### Projecting a source property fans out

`MATCH (n:Person {id: X})-[:FOLLOWS]->(b) RETURN n.name AS name` returns **one
row per edge**, not one row per node — 45 identical rows for a node with 45
out-edges — and **no rows at all** if it has none. To read a property of a
single node, match the bare node and anchor on a label:

```cypher
MATCH (n:Person {id: 1}) RETURN n.name AS name
```

### Hop counts are inclusive

`[:FOLLOWS*1..2]` returns one-hop **and** two-hop neighbours. For *exactly* two
hops use `[:FOLLOWS*2..2]`. Verified: from a node with a 1-hop and a 2-hop
neighbour, `*1..2` returned both and `*2..2` returned only the far one.

### Bounded traversal compatibility gaps

The corpus in `query-language/cypher/parity/wal-tail-read-parity.json` was
compared with a real Neo4j **5.26.33** instance, using managed numeric `id`
values on HydraDB. On the chain `1 -> 2 -> 3`, Legacy and Experimental return
`2, 3` for `*1..2`, `3` for `*2..2`, and a count of `2`, including while a
large disconnected WAL tail is waiting for the indexer. Falling back to
canonical storage can be slower; it does not waive the query's own scan cap.

These remaining differences are known gaps, not the intended Neo4j contract.
The overlay's zero-hop case is fixed; canonical zero-hop fallback remains
open.

| Case | Neo4j 5 | Legacy | Experimental |
|---|---|---|---|
| `*0..0` from node `1` | Returns `1` | Returns no row with a nonempty WAL overlay or canonical fallback; returns `1` after reindexing | Returns `1` |
| `count(*)` over `*1..1` with two parallel relationships | `2` | `1`, because this shortcut counts distinct endpoints | `2` |
| `{id: null}` or `{id: -1}` as the traversal anchor | No rows when no such node exists | Refuses the anchor | Refuses the anchor |
| `{id: 9223372036854775808}` as the traversal anchor | Rejects the integer literal above the signed 64-bit maximum | Accepts the unsigned managed id; no rows when absent | Same as Legacy |
| A relationship type named `ÉTÉ` | Can store and traverse it | Storage rejects this key component; traversal reports the invalid component | Storage also rejects it; the read returns no rows, so it cannot represent the Neo4j fixture |
| `MATCH (n:Entity)-[r:CHAIN]->() RETURN n.id, count(r) ORDER BY n.id` | Groups the relationship count by source | Refuses this aggregate form | Returns the grouped count |

Unicode **property values**, such as `name: 'café'`, and absent projected
properties match Neo4j on this corpus. The latter produce nulls, not dropped
rows. The signed-64-bit maximum itself is accepted by Neo4j and both older
HydraDB engines.

The optional **DataFusion** route currently refuses this corpus's
variable-length traversals, ordered/aggregate forms, and `CALL algo.degree`;
it does not share the compiled-topology selector changed by the tail fix.
These refusals are recorded for every query in the corpus, rather than
silently switching engines.

`algo.degree` and `algo.MSpaths` are HydraDB extensions, not procedures supplied
by an unmodified Neo4j 5 installation. On the small chain `algo.MSpaths` returns
the path `1 -> 2 -> 3` on Legacy and Experimental, while DataFusion refuses the
procedure. `algo.degree` returns `(id: 1, degree: 1)` on
Legacy and Experimental, matching Neo4j's grouped relationship-count query.
Its canonical fallback currently scans the whole relationship type before
filtering the requested label. A large disconnected live graph can therefore
exhaust `native_degree_scan_edges` even when the labelled answer is small;
this access-path gap remains open. Ordinary traversals that actually
exceed their own scan cap also remain rejected, whereas Neo4j has no matching
HydraDB scan-cap setting.

HydraDB's native `gds.graph.project` keeps its separate generation contract:
an oversized tail produces `index_behind`, including the observed affected-pair
count and limit, rather than an unchecked graph. DataFusion refuses the
procedure. The bare Neo4j 5 image used here has no GDS plugin and reports
`ProcedureNotFound` for the same call.

## Worked examples

Seed with `MERGE` so re-running is safe:

```cypher
MERGE (a:Person {id: 1, name: 'alice'})-[:FOLLOWS]->(b:Person {id: 2, name: 'bob'})
MERGE (a:Person {id: 1})-[:FOLLOWS]->(b:Person {id: 3, name: 'carol'})
MERGE (a:Person {id: 2})-[:FOLLOWS]->(b:Person {id: 5, name: 'erin'})
```

```cypher
-- direct neighbours
MATCH (a {id: 1})-[:FOLLOWS]->(b) RETURN b.id AS id ORDER BY id

-- one and two hops
MATCH (a {id: 1})-[:FOLLOWS*1..2]->(b) RETURN b.id AS id ORDER BY id

-- exactly two hops
MATCH (a {id: 1})-[:FOLLOWS*2..2]->(b) RETURN b.id AS id ORDER BY id

-- filter and count
MATCH (a {id: 1})-[:FOLLOWS]->(b) WHERE b.id > 2 RETURN count(*) AS n

-- out-degree of one person. Returns 0 correctly when they follow nobody.
MATCH (a:Person {id: 1})-[:FOLLOWS]->(b) RETURN count(*) AS n

-- distinct set (legacy rejects count(DISTINCT ...), so count client-side)
MATCH (a {id: 1})-[:FOLLOWS*1..2]->(b) RETURN DISTINCT b.id AS id ORDER BY id

-- aggregate into a list
MATCH (a {id: 1})-[:FOLLOWS]->(b) RETURN collect(b.id) AS ids

-- common neighbours: two patterns joined by a comma, sharing binding b
MATCH (x {id: 1})-[:FOLLOWS]->(b), (y {id: 2})-[:FOLLOWS]->(b)
RETURN b.id AS id ORDER BY id

-- OPTIONAL MATCH on a node with no outgoing edges yields one row of NULL,
-- not zero rows -- so count(*) here returns 1, not 0. Count the binding instead.
MATCH (a:Person {id: 5}) OPTIONAL MATCH (a)-[:FOLLOWS]->(b) RETURN b.id AS id
MATCH (a:Person {id: 5}) OPTIONAL MATCH (a)-[:FOLLOWS]->(b) RETURN count(b) AS n

-- combine two shapes
MATCH (a {id: 1})-[:FOLLOWS]->(b) RETURN b.id AS id
UNION ALL
MATCH (a {id: 2})-[:FOLLOWS]->(c) RETURN c.id AS id
```

**`count(*)` counts rows, so the way you wrote the match decides the answer for
an empty result.** All three of these are consistent once you see that:

| Query | Rows matched | `count(*)` |
|---|---|---|
| `MATCH (a:Person {id: 5})-[:FOLLOWS]->(b)` | none | **0** — aggregate over an empty set |
| `MATCH (a:Person {id: 5}) OPTIONAL MATCH (a)-[:FOLLOWS]->(b)` | one null row | **1** — use `count(b)` for **0** |
| `MATCH (a:Person)-[:FOLLOWS]->(b) RETURN a.id, count(*)` (grouped) | no group emitted | **absent from the result entirely** |

Mutations:

```cypher
MATCH (a {id: 1})-[r:FOLLOWS]->(b {id: 3}) DELETE r
MATCH (a {id: 2}) SET a.name = 'beta'
MATCH (a {id: 21}) DETACH DELETE a
```

**Parameters work in write property maps**, which is the shape most application
code needs:

```json
{"query": "MERGE (a:Person {id: $src, name: $sn})-[:FOLLOWS]->(b:Person {id: $dst, name: $dn})",
 "parameters": {"src": 1, "sn": "alice", "dst": 2, "dn": "bob"}}
```

Repeating the same properties on every mention of a node is safe: `MERGE`
deduplicates on `id` alone, so writing `{id: 1, name: 'alice'}` in ten different
statements still yields one node. You do not need to carry properties only on a
node's first appearance.

Set node and relationship properties inline in the write — that is the cheapest
way, and it works with both `CREATE` and `MERGE`:

```cypher
MERGE (a:Person {id: 1, name: 'alice'})-[:FOLLOWS {since: 2020}]->(b:Person {id: 2, name: 'bob'})
```

To change a property later, `MERGE` cannot be followed by another clause, so use
a separate `MATCH … SET`:

```cypher
MATCH (n:Person {id: 2}) SET n.nickname = 'bobby'
```

### Batch writes

Batch input is always a **parameter** whose elements are maps, read via field
access on the loop variable. The bare edge batch below uses `CREATE` without
relationship properties. For a retryable batch with relationship IDs, use
[the matched-endpoint `MERGE … SET` form](cypher-compat.md#batches-with-unwind).

```json
{
  "cell_id": "cell-0",
  "query": "UNWIND $rows AS row CREATE (a {id: row.src})-[:FOLLOWS]->(b {id: row.dst})",
  "parameters": {"rows": [{"src": 1, "dst": 30}, {"src": 1, "dst": 31}]}
}
```

Use this for bulk ingestion rather than one request per edge. Within and across
batches it deduplicates on **(src, dst, relationship type)** — the same pair
twice in one batch still creates one edge, but the same pair with two different
types correctly creates one edge of each. Loading several relationship types
between the same nodes is safe.

**A batch is capped at 1024 items.** Beyond that, admission control rejects the
whole request:

```text
client_query_batch_items rejected by admission control: actual 5000 exceeds limit 1024
```

The message states the limit, so chunk to 1000 and you are safely inside it.
The error code is `resource_exhausted`. `page_size` is governed the same way
(`client_query_page_size … exceeds limit 4096`); the other budgets in
[Limits that look like bugs](#limits-that-look-like-bugs) do not name numbers.

**Batched `DETACH DELETE` obeys the same 1024 cap** — chunk id-range cleanups
too.

Two more batch shapes exist, both rigidly shaped:

```cypher
-- batched delete: clears up to 1024 ids per request (the batch cap)
UNWIND $rows AS row MATCH (n {id: row.id}) DETACH DELETE n

-- batched read: exactly these two projections and no others --
-- first must be the source field, second must be <binding>.id
UNWIND $rows AS row MATCH (a {id: row.id})-[:FOLLOWS]->(b)
RETURN row.id AS src, b.id AS dst
```

Any other projection list on the batched read is rejected. **There is no batch
shape that writes properties**: `UNWIND … MATCH … SET` is rejected with
`UNWIND MATCH must end in RETURN or DELETE` — that shape reads and deletes, it
does not write. Use the `MERGE … SET n:Label, n.prop = …` shape above to batch
property writes.

**The edge-batch shape cannot write labels or node properties** — a label in
its pattern is rejected (`UNWIND batch node patterns do not …`). Nodes it
creates therefore have no label, and every `MATCH` needs an id, label, or
property anchor. The fix is a second batch:

```cypher
-- 1. labels AND properties for every node id you are about to connect
UNWIND $rows AS row MERGE (n {id: row.id}) SET n:Person, n.name = row.name

-- 2. the edges
UNWIND $rows AS row CREATE (a {id: row.src})-[:FOLLOWS]->(b {id: row.dst})
```

**Write the labels first.** Either order produces the same end state, but
edges-first passes through a window in which the nodes exist *unlabelled*: they
are found by id and by an unlabelled `MATCH (n)`, but not by any label-anchored
match. Crash in that window and you are left with unlabelled nodes to find and
re-label. Labels-first has no such window: at every instant the graph is either
missing nodes entirely or fully labelled.

This is safe because **the edge batch does not clobber labels or properties on
ids that already exist** — verified: a node labelled `:Person` with
`name: 'alice'` still has both after an edge batch touches it as an endpoint.
Same two requests, strictly safer ordering.

The second shape works on ids that **already exist**, leaving their edges
intact, so a full bulk load costs **two requests, not N** — chunked to 1024
items each. Per-edge `MERGE` remains fine when the edge count is small.

**The two batches take differently-shaped `$rows`.** The edge batch consumes
`{src, dst}` per element; the node batch consumes `{id, name}`. Build them
separately — derive the node list from your edge list yourself:

```python
edges = [{"src": a, "dst": b} for a, b in pairs]
nodes = [{"id": i, "name": names[i]} for i in {x for e in edges for x in (e["src"], e["dst"])}]
```

## Path queries

- `algo.SPpaths` — bounded paths between one source and one target
- `algo.SSpaths` — bounded paths from one source
- `algo.MSpaths` — many sources and targets resolved in one request
- `algo.degree` — rank vertices of one label by relationship degree

```cypher
CALL algo.SPpaths({
  sourceNode: 1,
  targetNode: 5,
  relTypes: ['FOLLOWS'],
  relDirection: 'outgoing',
  maxLen: 3,
  pathCount: 1
})
YIELD path
RETURN path
```

`sourceNode` and `targetNode` are non-negative vertex ids. `relDirection` is
`outgoing`, `incoming`, or `both`. `relTypes` accepts **several types at once**
(`relTypes: ['FOLLOWS', 'KNOWS']`) — unlike `MATCH` patterns, which take exactly
one; the procedures are the only way to traverse across types in one request. **`maxLen` counts edges, not nodes** — a
three-edge path needs `maxLen: 3`; at `maxLen: 2` it returns no rows, which is
indistinguishable from "no path exists". `pathCount: 0` returns every path tied at the
minimum weight; a positive value caps the count. Paths are simple — no vertex is
revisited. With weights, add `weightProp`, `costProp`, and `maxCost`.

`algo.MSpaths` replaces client-side fan-out: give it a label, a property, and a
list of values, and it evaluates all pairs server-side. Use `pairwise: true` to
drop self and symmetric duplicates, and `resultLimit` to bound the response.
Note the consequence on a directed graph: with `pairwise: true` each unordered
pair is evaluated once, so N values yield at most C(N,2) results and A→B and
B→A are not distinguished. Pass `pairwise: false` — and set it explicitly, since
the default is unspecified — to evaluate ordered pairs in both directions.
Self-pairs (A→A) are dropped either way, so five values yield **at most** 20
ordered results rather than 25 — fewer when some pairs have no path.

A complete call — `sourceLabel` and `sourceProperty` are **required**, and the
value lists are inlined because list parameters are rejected (see below):

```cypher
CALL algo.MSpaths({
  sourceLabel: 'Person', sourceProperty: 'name',
  sourceValues: ['alice', 'bob', 'carol'],
  targetValues: ['alice', 'bob', 'carol'],
  relTypes: ['FOLLOWS'], relDirection: 'outgoing',
  maxLen: 3, pathCount: 1, pairwise: true, resultLimit: 200
})
YIELD path
RETURN path
```

A missing key surfaces as `missing OpenCypher query parameter $sourceLabel` —
misleadingly phrased, since these are map keys, not `$parameters`.

**`sourceValues` and `targetValues` must be lists of strings.** Passing numbers
fails with `sourceValues must be a list of strings`, so `MSpaths` selects by a
string property (a name or key), not by numeric node id. Use `algo.SPpaths` or
`algo.SSpaths` when you have ids.

Selector semantics, verified:

- A value matching **no node** contributes zero paths **silently** — a typo'd
  name is indistinguishable from "no path exists". Validate your values against
  a label-anchored lookup first if that distinction matters.
- A value matching **several nodes** (duplicate property values) fans out to
  every matching node.
- `pathCount` applies **per source-target pair**; `resultLimit` caps the
  **total** paths in the response.
- **A pair with no path within `maxLen` is simply absent** from the results —
  not an empty entry. So N values do not guarantee N×(N−1) rows: verified, four
  values whose twelve ordered pairs include only four reachable ones returned
  **4** paths. Never index the response by pair position; join the returned
  paths back to your pairs by their endpoint ids.

A `path` cell uses **a third encoding**, and it is the most confusing part of
the API:

```json
{"type": "path", "value": {
  "nodes": [{"id": 3001, "labels": ["Person"], "properties": {"name": {"String": "alice"}}},
            {"id": 3002, "labels": ["Person"], "properties": {"name": {"String": "bob"}}}],
  "relationships": [{"id": null, "edge_type": "FOLLOWS", "src": 3001, "dst": 3002,
                     "properties": {}}]
}}
```

- `id` and `labels` are **plain values** — read them directly.
- `properties` are **tagged with a capitalised type name**: `{"String": "alice"}`,
  not `{"type": "string", "value": "alice"}`. This is a different convention
  from every other cell in the API. Unwrap with
  `next(iter(prop.values()))` or match on the capitalised key.
- `relationships[].id` is **`null` in practice**. Do not build anything on edge
  ids obtained from a path; use `src`, `dst`, and `edge_type`.

Over Bolt the same result arrives as a native `PATH` object and none of this
applies.

**Non-null scalar** parameters work inside these native path procedures' literal
argument maps:

```json
{"query": "CALL algo.SPpaths({sourceNode: $s, targetNode: $t, relTypes: ['FOLLOWS'], relDirection: 'outgoing', maxLen: $m, pathCount: 1}) YIELD path RETURN path",
 "parameters": {"s": 1, "t": 5, "m": 3}}
```

For `algo.MSpaths`, `sourceLabel`, `sourceProperty`, `targetLabel`, and
`targetProperty` accept string parameters. `pairwise` and
`fairRelationshipVariants` accept actual boolean parameters: `true` and `false`,
not strings such as `"true"`, integers, or other coercions. Omitted target label
and property names inherit the resolved source names. The same mode guards
apply to parameters and literals: pairwise mode needs target values, and fair
variants require unweighted pairwise mode.

### Current native-path parameter compatibility gaps

`algo.SPpaths`, `algo.SSpaths`, and `algo.MSpaths` are HydraDB procedures, not
Neo4j 5 procedures: Neo4j returns
`Neo.ClientError.Procedure.ProcedureNotFound` for the same calls. HydraDB's
Legacy and Experimental engines execute them through the same native parser;
DataFusion currently rejects these calls even with literal arguments. These
are current gaps and restrictions, not a claim of Neo4j procedure parity:

- **Null bindings differ from literal null.** The HTTP and Bolt adapters reject
  bound null before native argument binding. When `targetValues` is supplied,
  literal `targetLabel: null` and `targetProperty: null` inherit the source
  selector; without target values, including either key still requires
  `targetValues`. Literal null boolean options use their false default. A
  required source label or property cannot be omitted by setting it to literal
  null. In Neo4j, a null parameter and
  literal null carry the same value. Follow-up: support null bindings through
  the shared parameter representation and native option defaults.
- **Scalar type errors have different codes.** A bound integer, float, or
  string cannot stand in for a boolean, and non-string selector names are
  rejected. The native parser currently maps these failures to Bolt's
  `Neo.ClientError.Statement.InvalidSyntax`; HTTP returns `invalid_request`.
  Neo4j reports its standard `SyntaxError` for a string bound to `WHERE $flag`,
  and `TypeError` for a number used as a dynamic node label. These comparable
  typed operations do not define a Neo4j contract for HydraDB's procedure
  options. Non-finite float parameters are rejected by the transports.
  Integers outside the signed 64-bit range can fail in the Bolt driver before
  transmission, while a raw HTTP number can reach the native type check
  instead. Follow-up: preserve Neo4j's parameter-error categories.
- **A list bound to a scalar option is misleadingly called missing.** For
  example, `pairwise: $v` with `v = [true]`, or `sourceLabel: $v` with
  `v = ['Entity']`, reports `missing OpenCypher query parameter $v` even though
  the binding exists. Neo4j accepts a list as a bound value, for example in
  `RETURN $v`. Scalar lists are kept separately from scalar bindings
  and the native parser does not receive them. This also affects older scalar
  options such as `maxLen` and `relDirection`. Follow-up: distinguish a bound
  value of the wrong type from an absent parameter.
- **The outer map and lists must be literal syntax.** `CALL
  algo.MSpaths($config)`, map-valued options, `$config.sourceLabel`, and computed
  expressions such as `$label + ''` are unsupported. Maps and nested composite
  bindings can be rejected with `composite parameter $config is only supported
  as an UNWIND input`, even when unused; an unused scalar or flat scalar-list
  binding is accepted. Neo4j accepts map parameters and expressions in
  procedure configurations. Follow-up: use shared typed expression binding
  rather than extending the native grammar one expression at a time.
- **Parameter names use a smaller alphabet.** Names are case-sensitive and
  native references accept ASCII letters, digits, and underscores (`$0` and
  `$_l` work). Supply the map key without `$`. Neo4j also accepts quoted names
  such as ``$`my label` `` and Unicode names such as `$étiquette`; these fail
  with `expected identifier` in native path calls. Follow-up: share Cypher's
  parameter-name parsing.
- **Selector names are storage components, not arbitrary Neo4j token names.**
  Both literal and bound labels/properties must be nonempty strings using only
  `[A-Za-z0-9_.-]`. Names are case-sensitive; an unknown valid name, including
  a 300-character name, selects no vertices. Neo4j permits names such as
  `Entité`, `实体`, `My Entity`, `invalid/name`, and `näme`, while HydraDB rejects
  them as invalid key components. HydraDB also rejects empty and NUL-containing
  component names. Neo4j rejects such labels with `TokenNameError`, but property
  lookups using empty/NUL keys returned no rows on the reference graph.
  Follow-up: separate public schema names from their storage encoding.
- **Native string escapes are not full Cypher escapes.** The lexer removes a
  backslash and copies the following character; it does not decode `\uXXXX`,
  `\n`, or `\t`. For example, `'E\u006Etity'` is `Entity` in Neo4j but
  `Eu006Etity` in a native path selector. The quote/backslash recipe below
  works for this lexer, but arbitrary Neo4j string literals are not equivalent.
  Follow-up: share Cypher's string-literal decoding.

A standalone comparison such as
`RETURN {sourceLabel: $label, pairwise: $pairwise} AS config` also depends on
the selected engine: Experimental returns the map, Legacy requires a supported
`MATCH ... RETURN` row query, and DataFusion currently cannot lower that map
expression. This is not a way to establish procedure support on all engines;
those expression-support gaps remain separate follow-ups.

### Passing value lists

**List parameters do not** — `sourceValues: $names` is rejected with
`sourceValues must be a list of strings` for a flat scalar-list binding.
`targetValues` and `relTypes` have the same literal-list restriction, and
`sourceValues: [$name]` is unsupported too. The composite-parameter error above
applies to maps and nested composites, not every list. This bites exactly where
lists matter most: `MSpaths` takes lists of values, and they must be **inlined as
Cypher literals**, with quotes escaped by hand:

```python
def cypher_strings(values):
    return "[" + ", ".join(
        "'" + v.replace("\\", "\\\\").replace("'", "\\'") + "'"
        for v in values) + "]"
```

Escape backslashes **before** quotes, as above; the reverse order corrupts a
value containing both. Verified against the server, selecting nodes whose stored
names came from parameters (so the names themselves are ground truth):

| Value | Literal produced | Selects the node |
|---|---|---|
| `plain` | `['plain']` | yes |
| `o'brien` | `['o\'brien']` | yes |
| `back\slash` | `['back\\slash']` | yes |
| `evil\'quote` | `['evil\\\'quote']` | yes |

Treat the inputs as untrusted when you do this — inlining is exactly the
injection surface parameters exist to avoid.

### Degree ranking

`algo.degree` ranks the vertices of one label by relationship degree from the
same compiled topology, without expanding relationships through Cypher:

```cypher
CALL algo.degree({
  label: 'Entity',
  relTypes: ['RELATES'],
  relDirection: 'both',    // 'outgoing' | 'incoming' | 'both' (default) | 'undirected'
  neighborLabel: 'Entity', // optional: count only relationships to this label
  minDegree: 50,           // default 0
  limit: 100               // default and maximum: max_query_result_vertices
})
YIELD node, degree
RETURN node.entity_id AS entity_id, node.name AS name, degree
```

It matches `MATCH (n:Entity)-[r:RELATES]->() RETURN count(r)` plus its incoming
mirror: each parallel relationship counts, and a self-loop counts twice under
`both`; `undirected` counts every relationship touching the vertex once. Rows
are ordered by degree descending, then vertex id. `minDegree`, `limit`, `label`,
`neighborLabel`, and `relDirection` accept `$parameters`.

## Query engines

`GRAPH_CYPHER_ENGINE=legacy|experimental|datafusion` selects the engine at
node startup, not a storage backend; all three share the same SlateDB graph, so
switching needs no migration. Official images default to `experimental`. A binary
built without `experimental-cypher-engine` defaults to `legacy`. Set
`GRAPH_CYPHER_ENGINE=legacy` explicitly to preserve the v0.5.0 default route.
This choice affects which queries succeed; an application running against a
`datafusion` node should know its limits:

- A binary built without the `datafusion-cypher-engine` feature rejects
  `datafusion` at startup.
- DataFusion does not yet support every shape: `DETACH DELETE` and multi-row
  mutations that need clause-major execution are rejected before any durable
  effect, rather than falling back mid-statement.
- `GRAPH_CYPHER_MUTATION_ATOMICITY=legacy_chunked|statement` (default
  `legacy_chunked`) selects mutation atomicity. Earlier chunk checkpoints can
  survive a failed statement and must be resumed on their originating engine.

## Read consistency

| Mode | Behaviour | Use when |
|---|---|---|
| `causal` (default) | Serves from the node's current durable view; refreshes only if your bookmark needs it | Almost always |
| `strong` | Refreshes from object storage before pinning the snapshot | You must observe every write committed before this call |

Over HTTP set `"consistency": "causal"` or `"strong"` in the body. Over Bolt,
pass `consistency` in `RUN` metadata or `hydradb.consistency` in transaction
metadata.

`strong` costs an object-store round trip on every call. Do not reach for it by
default, and it is meaningless on a mutation — a write's acknowledgement is
already its commit point.

**Read-your-writes across nodes** is what bookmarks are for: keep the `bookmark`
string from a write response and send it back in the next read's **`bookmark`**
field (singular — `bookmarks` is silently ignored, see
[Pagination](#pagination)):

```json
{"cell_id": "cell-0", "query": "MATCH …", "bookmark": "sgk:1:…"}
```

The reader waits until it has caught up to that position. Cheaper than
`strong`. A malformed bookmark is rejected, so a garbage value fails loudly —
only the wrong *field name* fails silently. `bookmark` and
`consistency: "strong"` may be combined in one request, but you rarely need
both: a bookmark guarantees you see *that specific write*, while `strong`
guarantees you see *everything committed before the call*. Use the bookmark when
you are chasing your own write, `strong` when you need a global fresh read, and
both only when you need both guarantees at once.

Two differences from Neo4j, both checked against Neo4j 5.26:

- **A read with no bookmark can miss a write you just made, when it lands on
  another node.** A single Neo4j server always shows the write to the next read.
  HydraDB behaves like a
  [Neo4j cluster](https://neo4j.com/docs/python-manual/current/bookmarks/):
  only the bookmark makes the other node wait for the write. With two nodes and
  the read sent to the node that did not take the write, one run had 15 of 200
  reads without a bookmark miss their write, and other runs had none; with the
  bookmark, no read missed. Neo4j drivers
  pass bookmarks between the transactions of one session for you, so this only
  shows when you read in a new session, or over HTTP without the `bookmark` field.
- **Over Bolt, a malformed bookmark fails with
  `Neo.ClientError.Statement.InvalidSyntax`**, and the message says
  `invalid bookmark`. Neo4j fails with
  `Neo.ClientError.Transaction.InvalidBookmark`. Code that matches on the Neo4j
  code will not recognise the failure.

## Pagination

Set `page_size` in the request. The **default is 1024** and the **maximum is
4096**; `0` is rejected. 64 is a reasonable starting point for interactive work. A non-null `next_cursor` means more rows
remain.
To fetch the next page, **resend the entire original request** — `cell_id`,
`query`, `parameters`, and `page_size` — plus `cursor` (the `next_cursor` you
received) and `query_id` (from the same response):

```json
{"cell_id": "cell-0", "query": "MATCH (a:Person)-[:FOLLOWS]->(b) RETURN a.id AS src, b.id AS dst",
 "page_size": 64, "cursor": 12, "query_id": "http-query-01KA3XA2N5R7T9V1W3X5Y7Z9AB"}
```

**Resend `page_size` on every page, and keep it constant.** It is not remembered
from the first request: omit it and the server silently falls back to its
**default of 1024**, not to the size you used on page one. The request still
succeeds with a **200**, so nothing tells you the page boundaries changed.

Verified on a 1500-row scan started at `page_size: 5` — dropping `page_size` on
page two returned **1024 rows**, with `next_cursor` still set. On a scan smaller
than 1024 the same mistake returns every remaining row at once, which looks like
pagination simply not working. Either way you get a page you did not ask for.

Varying `page_size` mid-scan is otherwise untested; hold it fixed.

**Resend `parameters` too.** Omitting them fails loudly with
`missing OpenCypher query parameter $src`, so this one at least cannot pass
unnoticed.

`cursor` alone is rejected with `result cursor does not belong to this query`;
the pair identifies the server-held cursor.

`query_id` is also stable across pages — resend the one from any page of the
same scan.

**`next_cursor` is a consuming iterator, not a position. Read this before
writing any retry logic.**

The *value* does not change between pages of one scan — a twelve-row scan paged
at four returned `8` on every page — but **each use advances the server's
iterator by one page**. The number itself is an opaque handle: it is not a row
offset or a page index, it is unrelated to `page_size`, and the same query run
twice gets different values (`1`, then `2`). Never compute with it. Sending the same cursor value twice does not re-fetch a
page; it fetches the *next* one:

```text
page 1              -> rows 1-4    next_cursor = 8
send cursor 8       -> rows 5-8    next_cursor = 8
send cursor 8 again -> rows 9-12   next_cursor = null   <- NOT rows 5-8 again
```

Three consequences:

- **A page fetch is not idempotent and not retryable.** If a request times out
  or you retry it for any reason, you silently skip a page and your total comes
  up short with no error. Fetch each page exactly once; to recover from a
  failure, restart the scan from the beginning.
- Do **not** treat a repeated cursor value as a stuck loop — that is normal, and
  a guard built on it fails on the second page of every scan.
- Loop until `next_cursor` is `null`. If you want a stall check, compare page
  **contents**, or bound the page count.

Two different scans get different handles, so the value is per-scan and carries
no meaning across scans.

**The last page carries rows and a null cursor together** — there is no trailing
empty page to fetch.

**A drained or dead cursor fails with yet another message**:
`result cursor is unknown or expired`. You will see it if you keep a cursor
after its scan completed — including when a dropped `page_size` silently drained
the scan in one response (see below).

Paged reads stay pinned to one storage snapshot, so rows do not shift underneath
a long pagination.

**Misspelled request fields fail silently.** Unknown top-level fields —
`page_token`, `offset`, `bookmarks`, anything — are ignored with a **200**, not
rejected. A wrong guess at the pagination field therefore re-serves page 1
forever: an infinite loop with no error. The same applies to the bookmark field.
(`consistency` is the exception — an invalid value is rejected.) The symptom is
**identical page contents**, not a repeated cursor value; check the field
spelling against the example above.

For large result sets prefer `Accept: application/x-ndjson`, which streams a
header, typed row records, and a final summary.

## Limits that look like bugs

Queries run under enforced budgets: scanned edges, intermediate rows, result
vertices, response bytes, and a wall-clock deadline. **Fewer rows than expected
may mean a budget was hit, not that the data is missing.**

- Bound variable-length traversals as tightly as the task allows; `*1..3` and
  `*1..10` can differ by orders of magnitude in work.
- Prefer one `algo.MSpaths` call over N client-side path queries.
- Cancel long queries with
  `POST /v1/graphs/{graph_id}/queries/{query_id}/cancel`, using the `query_id`
  from the response. It only affects a query that is still running; against a
  finished or unknown id it returns **400** with
  `no active query with id … was cancelled`.

## Transactions

HTTP requests and standalone Bolt `RUN` statements commit independently.
Bolt also supports transactions containing one statement, including Neo4j
managed transaction APIs. `BEGIN` captures the transaction metadata; the one
statement executes with auto-commit semantics, and `COMMIT` returns its bookmark.
A second statement in the transaction is rejected. `ROLLBACK` succeeds before
any statement or after a read; after a write it is rejected because the write
has already committed. Use idempotent writes when a driver may retry.

## Benchmarks

Published latency and throughput numbers are on the
[HydraDB benchmark site](https://hydra-db.github.io/benchmark/). The benchmark
harness, its workloads, and the scripts that drive them live in a separate
repository, [hydra-db/benchmark](https://github.com/hydra-db/benchmark). Clone
it and follow its `README.md` and `METHODOLOGY.md` to reproduce the measurements
locally or against S3; the harness drives a `graph-node` built from this tree.

## Checklist before you ship

- `id` is an upsert key; nodes with the same `id` are the same node
- Use `MERGE` for retryable relationship writes with IDs. Only rely on
  `UNWIND … CREATE` deduplication for the bare edge batch shown above.
- Read cells with `.get("value")` — a null cell has no `value` key
- Treat `"rows": []` on a mutation as success
- Relationship patterns name exactly one type on legacy, and in experimental
  writes; experimental and DataFusion reads also accept untyped patterns
- One-hop undirected reads work on every engine; variable-length undirected
  patterns need experimental, and relationship writes should name a direction
- Every variable-length pattern has an upper bound, except in experimental
  reads; `*1..2` includes one hop
- On legacy, every node-only `MATCH` has an id, label, or property predicate
- No `RETURN *` on legacy or DataFusion; name your columns
- No `PROFILE` prefix on any engine; `EXPLAIN` works only for experimental reads
- A single-statement `MERGE` cannot be followed by `SET` (use `MATCH … SET`);
  the `UNWIND` node batch is the opposite — it **requires** `MERGE … SET n:Label`
- Single-statement writes are one-hop edge patterns only; an edgeless node needs
  the `UNWIND … MERGE … SET n:Label` batch shape
- Set properties inline in the write; relationship properties work too
- `/healthz` is on the query port, `/readyz` and `/metrics` on the admin port
- Branch on `error` versus `rows`, **and** guard the 422 case where neither is
  present
- `cell_id` is mandatory on every request
- `count(DISTINCT …)` is rejected on legacy; keep your id range clean instead
- Path `properties` use a capitalised tag (`{"String": "x"}`), unlike every
  other cell; path relationship ids are `null`
- Reading a node id gives `vertex_id`, not `integer`
- A node exists while it has a record: clearing its labels keeps it, writing an
  edge creates its endpoints, and only `DELETE` removes it
- `count(*)` after `OPTIONAL MATCH` counts the null row; use `count(binding)`
- Grouped aggregation omits zero-count nodes entirely — default them client-side
- `maxLen` in the path procedures counts edges
- `[:R*a..b]` revisits nodes through cycles — exclude the start node yourself
- Parameters work in write property maps, not just in `MATCH`; in procedure
  maps **scalars only** — lists must be inlined as escaped literals
- Page by resending the **whole** request — `query`, `parameters` and
  `page_size` included — plus `cursor` and `query_id`; dropping `page_size`
  silently falls back to the server default of 1024, not the size you started
  with
- `next_cursor` is constant across pages **but each use consumes a page** — a
  page fetch is not retryable; on failure restart the scan. Never use a repeated
  cursor as a stuck-loop signal; compare page contents instead
- Give any top-N a secondary `ORDER BY` key, or ties make it non-deterministic
- `MSpaths` omits pairs with no path — join results back by endpoint id
- Batches are capped at **1024 items**; chunk to 1000
- Batch dedup is on (src, dst, **type**) — multiple relationship types are safe
- Clear an id range with batched `DETACH DELETE`; unlabelled nodes cannot be
  detected any other way
- Batch the labels **first**, then the edges — two requests, and no window in
  which nodes exist unlabelled and undetectable
- Unknown request fields are silently ignored — a misspelled `cursor` or
  `bookmark` degrades to defaults with a 200
- The read-your-writes field is `bookmark`, singular
- Batch labels **and** properties together: `SET n:Person, n.name = row.name`;
  the label half is mandatory, the properties are not
- `RETURN` takes properties and aggregates only — no arithmetic, no path bindings
- Label your nodes at seed time if you will ever need graph-wide counts
