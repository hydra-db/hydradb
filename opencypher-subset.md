# Supported OpenCypher subset constraints

This page lists four OpenCypher modeling constraints enforced by HydraDB's
query engine. For the full legacy clause reference, see
[cypher-compat.md](cypher-compat.md).

| Constraint | Example rejected query | Error message | Workaround |
|---|---|---|---|
| Node-only `MATCH` requires an id, label, or property predicate | `MATCH (n) RETURN count(*)` | `node-only MATCH requires an id, label, or property predicate` | Filter by an id, label, or property, for example `MATCH (n:Person) RETURN count(*)` or `MATCH (n {id: 1}) RETURN n.id`. |
| Relationship patterns accept exactly one relationship type — no alternation | `MATCH (f:Fact)-[:RESTS_ON|IN_SPACE*1..3]->(s:Source) RETURN s.space` | `relationship pattern must have exactly one type in Query engine` | Use a single relationship type per pattern (collapse distinct edge kinds into one type with a property if you need to traverse them together). |
| Variable-length `MATCH` requires a fixed source id | `MATCH (m:Principal)-[:MANAGES*1..6]->(r:Principal) RETURN m.eid, r.eid` | `variable-length MATCH requires a fixed source id` | Drive multi-hop traversal from a bound source id (one starting node at a time on the client). |
| Node labels and non-id properties require a named node | `MATCH (:Principal)-[:MEMBER_OF]->(:Space) RETURN count(*)` | `node labels and non-id properties require a named node` | Bind a variable name to any node that carries a label or non-id property, for example `MATCH (p:Principal)-[:MEMBER_OF]->(s:Space) RETURN count(*)`. |

## Details

### 1. Node-only `MATCH` requires a predicate

A `MATCH` that contains only a node pattern cannot scan every node in the
graph without a predicate. Add an `id`, a label, or a property predicate to
scope the lookup.

### 2. Single relationship type per pattern

Relationship patterns accept exactly one type. Alternation such as
`[:TYPE_A|TYPE_B]` is rejected.

### 3. Variable-length `MATCH` requires a fixed source id

Variable-length traversals (`*min..max`) must anchor their source node to a
fixed integer `id`. Matching the source node only by label or non-id
properties is rejected.

### 4. Node labels and non-id properties require a named node

Anonymous nodes (`()`) cannot carry labels or non-id properties. Give the node
a variable name whenever you attach a label or non-id property to it.
