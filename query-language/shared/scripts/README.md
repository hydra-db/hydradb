# GQL and Cypher harnesses

These scripts exercise the experimental GQL/Cypher engine through public protocols.

| Script | Purpose | Primary command |
|---|---|---|
| `cypher_engine_ab.sh` | Starts legacy and experimental `graph-node` processes, executes the same Bolt and HTTP corpus, and compares normalized results and metrics. | `just cypher-engine-ab` |
| `cypher_engine_ab_client.py` | Owns the A/B fixture, query corpus, public-protocol clients, result normalization, EXPLAIN capture, and comparison. | `just test-cypher-engine-ab` |
| `cypher_compat_protocol_regressions.py` | Runs focused experimental-engine protocol regressions against the A/B fixture. | `just test-cypher-engine-ab` |

Run commands from the repository root. The shell harness resolves the repository root from its own path, so direct invocation also works:

```bash
PYTHON=/path/to/venv/bin/python bash query-language/shared/scripts/cypher_engine_ab.sh
```

Keep general database, proxy, storage, deployment, and benchmark scripts in the repository-level `scripts/` directory. A script belongs here only when its primary contract is the GQL/Cypher frontend or experimental engine.
