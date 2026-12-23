# Neo4j Cypher grammar snapshot

These grammar files were supplied for HydraDB's Rust Cypher frontend from:

<https://github.com/neo4j/cypher-language-support/tree/main/packages/language-support/src/antlr-grammar>

The upstream revision of the supplied copy was not recorded. At the time the
`hydradb-cypher-parser-antlr` crate was introduced, the two grammar inputs it uses had these
SHA-256 digests:

```text
6c63d11607650b802a9a072b9345d452e45ab8228b55199b6377ab2f06db77a7  Cypher25Lexer.g4
75d44444576a77ed288b490778e8eeed2a8080b1c1b7c196b7d623003ffdce7d  Cypher25Parser.g4
```

The copyright and Apache-2.0 license notice is retained in each Neo4j grammar
file. `crates/cypher-parser-antlr/build.rs` does not rewrite these sources. It
applies its documented Rust-generator compatibility transforms and the
additive files from `query-language/gql/overlays/` to a copy in Cargo's `OUT_DIR`.

`CypherPre*` and `CypherCmd*` remain with the upstream snapshot for provenance.
The Rust parser crate currently generates only the Cypher 25 language lexer and
parser.
