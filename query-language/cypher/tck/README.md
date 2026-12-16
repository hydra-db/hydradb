# Official openCypher TCK

The official corpus is not vendored. `upstream.lock.json` pins the upstream
repository, full commit, corpus path, license and inventory. Verify or fetch
it outside this workspace (Python 3 and Git required):

```sh
python3 query-language/cypher/scripts/fetch_opencypher_tck.py fetch /tmp/openCypher-tck
python3 query-language/cypher/scripts/fetch_opencypher_tck.py check /tmp/openCypher-tck
```

Fetch refuses an existing destination. Check requires detached HEAD at the
locked commit; both modes reject missing, added, or modified corpus files.
The SHA-256 input is the sorted UTF-8 feature-relative POSIX paths, each
followed by its exact file bytes. Each path and file content is preceded by its
length as an unsigned 8-byte big-endian integer. Inventory includes file count,
byte count, and `Scenario:`/`Scenario Outline:` definition count; expanded
Examples cases are counted separately by the importer, not by this lock.

## Updating the pin

Review the upstream commit and Apache-2.0 license, use a full immutable commit
SHA, checkout detached, and recompute the inventory and digest using the
algorithm above. Update *all* lock provenance, count, and digest fields together.
Review changed steps, fixtures, expanded case inventories, and affected exact
divergences. Run the importer and all three corpus jobs, then validate the
aggregate against the reviewed policies before accepting the update.

## Cases, lifecycle and reports

A stable case ID identifies namespace, corpus revision, feature-relative path,
scenario source location, and Examples block/row identity; display names are
not unique IDs. Each expanded case uses an isolated graph/session per engine.
Background, fixtures, setup, parameters, tested queries, control queries,
results, errors, and side effects execute in source order. Unknown steps and
fixture/import errors are harness failures, not skipped scenarios or accepted
product divergences.

The runner emits versioned `report.json`, deterministic `report.jsonl`,
JUnit XML, and `summary.txt`. Reports preserve independent Parser,
Semantics, Execution and Diagnostics verdicts, source and corpus provenance,
actual adapter path, evidence and divergence disposition. Counts distinguish
scenario definitions, expanded and attempted cases, passes, unexpected failures,
accepted divergences, unsupported and blocked outcomes, and exclusions. Official
and local cases are separate. CI runs `legacy`, `experimental`, and `datafusion`
independently and retains partial artifacts. The aggregate requires one report
and one complete inventory per engine. It checks corpus and source provenance,
unique case and execution identities, and all four verdict layers. Harness
failures, timeouts, and skipped verdicts fail the aggregate for every engine.

Use `just tck-run <engine> <corpus> <report-dir>` to execute one engine and
`just tck-aggregate <shards-dir> <report-dir>` to validate the three reports. The
runner builds the Rust test executable once and runs bounded process shards. It
bisects a failed shard to one case and records evidence for the remaining cases.

For a local RustFS run, start RustFS and create a bucket. Set
`TCK_RUSTFS_ENDPOINT` to an HTTP loopback address with a port, such as
`http://127.0.0.1:19000`. Set `AWS_BUCKET` to the bucket name and supply the
local RustFS credentials in `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY`.
`AWS_DEFAULT_REGION` defaults to `us-east-1`. Run the same `just tck-run`
command with those variables in its environment.

## Capability policy

`capabilities.json` records exact capability refusals for legacy and experimental.
Each entry identifies the immutable case, applicable engines, missing capability,
observed refusal, owner, reference, and review date. For those engines, the
aggregate rejects unlisted refusals, stale entries, changed evidence, and
unexpected new support. Capability gaps keep the `unsupported` verdict.
DataFusion capability refusals appear in the report with their adapter evidence.

## Divergence policy v1

`divergences.schema.json` defines the structural schema; semantic validation also
checks identity, revision, expiry and observed signatures. `divergences.json` is a versioned object with exactly `schema_version: 1` and
`divergences`. Each entry must have exact
`corpus_revision`, `case_id`, `engine` (`legacy` or `experimental`), `layer`
(`parser`, `semantics`, `execution` or `diagnostics`), `expected_signature`,
`reason`, `owner`, `reference`, and `review_by` (ISO date). Signatures must
identify the specific mismatch, not a wildcard. The runner must reject unknown,
duplicate, expired, stale, overbroad or wrong-revision entries, mismatch
signatures and unexpected passes as well as unexpected failures. An accepted
divergence remains a visible upstream failure, never a conformance pass.
Review each record with its owner and issue/reference before expiry or a pin
update; delete it once fixed. Neo4j parity divergences are a separate policy.

### Divergence review

Review signatures against a complete aggregate with all three reports. Inspect
the case, failed layer, expected evidence, and actual evidence for the gated
engine before changing a record. Accept exact product verdicts at the pinned
corpus revision. A signature change fails until a maintainer reviews the new
behavior. Keep downstream `blocked` verdicts visible under the causal failure.

## DataFusion regression baseline

`datafusion-baseline.json` records the pinned corpus revision, the source run,
fully passing case IDs, and exact setup errors observed on known cases. A case
enters the passing set when it has at least one `pass` execution verdict and
every verdict is `pass` or `not_applicable` across all of its steps. Each case
in that set must keep passing. The aggregate accepts a recorded setup error only
when the same case is blocked and the adapter reports the identical error.

The aggregate accepts new passes and cases that progress past a recorded setup
error. Additional product failures remain visible in the DataFusion report.
Review baseline changes against a complete DataFusion report and record its
source run. New setup errors, fixture errors, control errors, cleanup errors,
infrastructure errors, and timeouts fail the aggregate.
