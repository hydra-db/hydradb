#!/usr/bin/env python3
"""Validate and aggregate deterministic openCypher TCK shard reports."""
from __future__ import annotations

import datetime as dt
import hashlib
import json
import re
import subprocess
import sys
from collections import defaultdict
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
POLICY = ROOT / "query-language" / "cypher" / "tck" / "divergences.json"
CAPABILITIES = ROOT / "query-language" / "cypher" / "tck" / "capabilities.json"
CORPUS_LOCK = ROOT / "query-language" / "cypher" / "tck" / "upstream.lock.json"
POLICY_ENGINES = {"legacy", "experimental"}
EXPECTED_ENGINES = POLICY_ENGINES | {"datafusion"}
EXPECTED_LAYERS = {"parser", "semantics", "execution", "diagnostics"}
# The harness evaluates layers in this order. A layer is `blocked` when an
# earlier layer of the same step failed, so it had no input to check.
LAYER_ORDER = ("parser", "semantics", "execution", "diagnostics")
EXPECTED_VERDICTS = {"pass", "fail", "blocked", "not_applicable", "unsupported", "skipped"}
FAILURE_VERDICTS = {"fail"}


def load(path: Path):
    with path.open(encoding="utf-8") as handle:
        return json.load(handle)


def canonical(value) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False)


def signature(records: list[dict]) -> str:
    evidence = [
        {
            "step": record["step"],
            "verdict": record["verdict"],
            "evidence": record["evidence"],
        }
        for record in sorted(records, key=lambda record: record["step"])
        if record["verdict"] in FAILURE_VERDICTS
    ]
    return "sha256:" + hashlib.sha256(canonical(evidence).encode()).hexdigest()


def blocked_by_earlier_failure(record: dict, step_verdicts: dict[tuple, dict[str, str]]) -> bool:
    """Accept a blocked layer only when an earlier layer of the same step failed.

    The failed layer is still checked against the divergence policy, so the
    blocked layer cannot hide an unexpected failure. A blocked layer with no
    failed layer before it (for example a blocked parser layer) is rejected.
    """
    if record["layer"] not in LAYER_ORDER:
        return False
    verdicts = step_verdicts.get((record["case_id"], record["engine"], record["step"]), {})
    earlier = LAYER_ORDER[: LAYER_ORDER.index(record["layer"])]
    return any(verdicts.get(layer) in FAILURE_VERDICTS for layer in earlier)


def datafusion_baseline(
    capabilities_path: Path, corpus_revision: str, known_cases: set[str], errors: list[str]
) -> tuple[set[str], dict[str, str]]:
    baseline = load(capabilities_path.with_name("datafusion-baseline.json"))
    if baseline.get("corpus_revision") != corpus_revision:
        errors.append("DataFusion baseline corpus revision differs from the pin")
    if not isinstance(baseline.get("source"), str) or not baseline["source"].strip():
        errors.append("DataFusion baseline is missing its source")
    cases = baseline.get("passing_cases")
    if not isinstance(cases, list) or not cases or not all(isinstance(case, str) for case in cases):
        errors.append("DataFusion baseline needs passing case IDs")
        cases = []
    passing_cases = set(cases)
    if len(passing_cases) != len(cases):
        errors.append("DataFusion baseline contains duplicate passing cases")
    setup_failures = baseline.get("setup_failures")
    if not isinstance(setup_failures, dict):
        errors.append("DataFusion baseline needs a mapping of setup failures")
        setup_failures = {}
    for case_id, reason in setup_failures.items():
        if not isinstance(reason, str) or not reason.startswith("Setup(") or not reason.endswith(")"):
            errors.append(f"invalid DataFusion setup failure for {case_id}")
    for case_id in sorted((passing_cases | set(setup_failures)) - known_cases):
        errors.append(f"unknown DataFusion baseline case {case_id}")
    for case_id in sorted(passing_cases & setup_failures.keys()):
        errors.append(f"DataFusion passing baseline case also has a setup failure {case_id}")
    return passing_cases, setup_failures


def aggregate(
    shards: Path,
    output: Path,
    policy_path: Path = POLICY,
    capabilities_path: Path = CAPABILITIES,
    repository_revision: str | None = None,
) -> list[str]:
    output.mkdir(parents=True, exist_ok=True)
    errors: list[str] = []
    inventories_by_directory = {path.parent: load(path) for path in sorted(shards.rglob("inventory.json"))}
    reports = {path.parent: load(path) for path in sorted(shards.rglob("report.json"))}
    inventories = list(inventories_by_directory.values())
    engines = {inventory.get("engine") for inventory in inventories}
    expected_steps: set[tuple[str, int]] = set()
    if len(inventories) != len(EXPECTED_ENGINES) or engines != EXPECTED_ENGINES:
        errors.append(f"expected one inventory for each engine, got {sorted(str(engine) for engine in engines)}")
    if len(reports) != len(EXPECTED_ENGINES):
        errors.append(f"expected one report for each engine, got {len(reports)}")
    for directory in sorted(inventories_by_directory.keys() - reports.keys()):
        errors.append(f"missing report for inventory {directory}")
    for directory in sorted(reports.keys() - inventories_by_directory.keys()):
        errors.append(f"report has no matching inventory {directory}")

    lock = load(CORPUS_LOCK)
    if inventories:
        reference = inventories[0]
        shared = [
            "corpus_revision",
            "corpus_sha256",
            "feature_files",
            "scenario_definitions",
            "expected_scenario_definitions",
            "expanded_cases",
        ]
        for inventory in inventories:
            if inventory.get("schema_version") != 1:
                errors.append(f"unsupported inventory schema for {inventory.get('engine')}")
            if inventory.get("corpus_revision") != lock["commit"] or inventory.get("corpus_sha256") != lock["corpus_sha256"]:
                errors.append(f"{inventory.get('engine')} corpus provenance differs from the pin")
            for field in shared:
                if inventory.get(field) != reference.get(field):
                    errors.append(f"inventory mismatch for {field}")
            if inventory.get("selected_cases") != inventory.get("expanded_cases"):
                errors.append(f"{inventory.get('engine')} did not execute the complete expanded inventory")
            if inventory.get("case_ids") != reference.get("case_ids"):
                errors.append(f"{inventory.get('engine')} case inventory differs")
            if inventory.get("execution_ids") != reference.get("execution_ids"):
                errors.append(f"{inventory.get('engine')} execution inventory differs")
            if (
                inventory.get("feature_files") != lock["feature_files"]
                or inventory.get("scenario_definitions") != lock["scenario_definitions"]
                or inventory.get("expected_scenario_definitions") != lock["scenario_definitions"]
            ):
                errors.append(f"{inventory.get('engine')} pinned corpus counts differ")
            case_ids = inventory.get("case_ids", [])
            inventory_execution_ids = inventory.get("execution_ids", [])
            if not isinstance(case_ids, list) or len(case_ids) != inventory.get("expanded_cases"):
                errors.append(f"{inventory.get('engine')} case inventory count differs from expanded cases")
            elif len(set(case_ids)) != len(case_ids):
                errors.append(f"{inventory.get('engine')} case inventory contains duplicate identities")
            if not isinstance(inventory_execution_ids, list) or len(set(inventory_execution_ids)) != len(inventory_execution_ids):
                errors.append(f"{inventory.get('engine')} execution inventory contains duplicate identities")
            parsed_execution_cases = set()
            for execution_id in inventory_execution_ids if isinstance(inventory_execution_ids, list) else []:
                try:
                    case_id, step = execution_id.rsplit("#", 1)
                    if not step.isascii() or not step.isdigit() or (len(step) > 1 and step[0] == "0"):
                        raise ValueError
                    step_index = int(step)
                except (AttributeError, ValueError):
                    errors.append(f"{inventory.get('engine')} invalid execution identity {execution_id!r}")
                    continue
                if case_id not in case_ids:
                    errors.append(f"{inventory.get('engine')} execution identity references unknown case {case_id!r}")
                parsed_execution_cases.add(case_id)
                if inventory is reference:
                    expected_steps.add((case_id, step_index))
            if isinstance(case_ids, list) and parsed_execution_cases != set(case_ids):
                errors.append(f"{inventory.get('engine')} execution inventory does not cover every case")

    known_cases = set(inventories[0].get("case_ids", [])) if inventories else set()
    passing_cases, setup_failures = datafusion_baseline(capabilities_path, lock["commit"], known_cases, errors)
    records: list[dict] = []
    seen_records: set[tuple] = set()
    datafusion_observations: set[tuple[str, int]] = set()
    for directory, report in reports.items():
        engine = inventories_by_directory.get(directory, {}).get("engine")
        if report.get("schema_version") != 1:
            errors.append(f"unsupported report schema for {engine}")
        if report.get("corpus_revision") != lock["commit"]:
            errors.append(f"{engine} report corpus revision differs from the pin")
        revision = report.get("repository_revision")
        if not isinstance(revision, str) or not revision:
            errors.append(f"{engine} report is missing the repository revision")
        elif repository_revision is None:
            repository_revision = revision
        elif revision != repository_revision:
            errors.append(f"{engine} report repository revision differs: expected {repository_revision}, actual {revision}")
        for record in report.get("records", []):
            key = (record.get("case_id"), record.get("engine"), record.get("step"), record.get("layer"))
            case_id, record_engine, step, layer = key
            if not all(isinstance(field, str) for field in (case_id, record_engine, layer)) or type(step) is not int:
                errors.append(f"invalid report identity {key}")
                continue
            if record_engine != engine:
                errors.append(f"record engine differs from inventory for {key}: expected {engine}")
            if key in seen_records:
                errors.append(f"duplicate report record {key}")
            seen_records.add(key)
            if record.get("layer") not in EXPECTED_LAYERS:
                errors.append(f"unknown report layer in {key}")
            if record.get("verdict") not in EXPECTED_VERDICTS:
                errors.append(f"unknown report verdict in {key}: {record.get('verdict')!r}")
            evidence = record.get("evidence")
            if not isinstance(evidence, dict):
                errors.append(f"invalid report evidence in {key}")
                continue
            observation = evidence.get("observation")
            if observation is not None:
                if not isinstance(observation, dict) or observation.get("engine") != record_engine:
                    errors.append(f"query observation engine differs for {key}")
                elif record_engine == "datafusion":
                    path = observation.get("execution_path")
                    if not isinstance(path, str) or not path.startswith("DataFusion Cypher "):
                        errors.append(f"query observation does not use the DataFusion route for {key}: {path!r}")
                    else:
                        datafusion_observations.add((case_id, step))
            elif record_engine == "datafusion" and layer == "execution" and record.get("verdict") == "pass":
                errors.append(f"DataFusion execution pass without a query observation for {key}")
            records.append(record)
    if not datafusion_observations:
        errors.append("no execution observations from the DataFusion route")

    grouped_steps: dict[tuple, set[str]] = defaultdict(set)
    datafusion_steps_with_evidence = set()
    datafusion_cases: dict[str, list[dict]] = defaultdict(list)
    for record in records:
        key = (record["case_id"], record["engine"], record["step"])
        grouped_steps[key].add(record["layer"])
        if record["engine"] == "datafusion":
            datafusion_cases[record["case_id"]].append(record)
            if record["verdict"] in {"pass", "fail", "unsupported"} or record["evidence"].get("adapter_failure") is not None:
                datafusion_steps_with_evidence.add(key)
    expected_groups = {
        (case_id, engine, step)
        for case_id, step in expected_steps
        for engine in EXPECTED_ENGINES
    }
    for key in sorted(expected_groups - set(grouped_steps)):
        errors.append(f"missing execution group {key}")
    for key in sorted(set(grouped_steps) - expected_groups):
        errors.append(f"unexpected execution group {key}")
    for key, layers in grouped_steps.items():
        if layers != EXPECTED_LAYERS:
            errors.append(f"incomplete four-level record {key}: {sorted(layers)}")
        if key[1] == "datafusion" and key not in datafusion_steps_with_evidence:
            errors.append(f"unexplained blocked DataFusion execution group {key}")

    for case_id in sorted(passing_cases):
        outcomes = datafusion_cases.get(case_id, [])
        if not all(record["verdict"] in {"pass", "not_applicable"} for record in outcomes) or not any(
            record["layer"] == "execution" and record["verdict"] == "pass" and record["evidence"].get("observation")
            for record in outcomes
        ):
            errors.append(f"DataFusion baseline pass regressed {case_id}")

    grouped_policy: dict[tuple, list[dict]] = defaultdict(list)
    for record in records:
        if record["engine"] in POLICY_ENGINES:
            grouped_policy[(record["case_id"], record["engine"], record["layer"])].append(record)
    policy = load(policy_path)
    capabilities = load(capabilities_path)
    if policy.get("schema_version") != 1:
        errors.append("unsupported divergence policy schema")
    entries: dict[tuple, dict] = {}
    today = dt.date.today().isoformat()
    divergences = policy.get("divergences")
    if not isinstance(divergences, list):
        errors.append("divergence policy must contain a divergences array")
        divergences = []
    for entry in divergences:
        key = (entry.get("case_id"), entry.get("engine"), entry.get("layer"))
        required = [
            "corpus_revision",
            "case_id",
            "engine",
            "layer",
            "expected_signature",
            "reason",
            "owner",
            "reference",
            "review_by",
        ]
        if any(not isinstance(entry.get(field), str) or not entry[field].strip() for field in required):
            errors.append(f"incomplete divergence {key}")
        if any("*" in str(entry.get(field, "")) for field in required):
            errors.append(f"wildcard divergence {key}")
        if key in entries:
            errors.append(f"duplicate divergence {key}")
        if entry.get("engine") not in POLICY_ENGINES:
            errors.append(f"invalid divergence engine {key}")
        entries[key] = entry
        if inventories and entry.get("corpus_revision") != inventories[0].get("corpus_revision"):
            errors.append(f"wrong divergence corpus revision {key}")
        if entry.get("case_id") not in known_cases:
            errors.append(f"unknown divergence case {key}")
        try:
            if dt.date.fromisoformat(entry.get("review_by", "")) < dt.date.today():
                errors.append(f"expired divergence {key}")
        except ValueError:
            errors.append(f"invalid divergence review date {key}")

    for key, outcome_records in grouped_policy.items():
        failures = [record for record in outcome_records if record["verdict"] in FAILURE_VERDICTS]
        entry = entries.get(key)
        if failures:
            actual = signature(outcome_records)
            if entry is None:
                errors.append(f"unexpected failure {key} signature={actual}")
            elif entry.get("expected_signature") != actual:
                errors.append(f"divergence signature changed {key}: expected {entry.get('expected_signature')} actual {actual}")
        elif entry is not None:
            errors.append(f"unexpected pass {key}")
    for key in entries.keys() - grouped_policy.keys():
        errors.append(f"unobserved divergence {key}")

    step_verdicts: dict[tuple, dict[str, str]] = defaultdict(dict)
    for record in records:
        step_verdicts[(record["case_id"], record["engine"], record["step"])][record["layer"]] = record["verdict"]

    unsupported_actual: dict[tuple[str, str], set[str]] = defaultdict(set)
    for record in records:
        adapter_failure = record["evidence"].get("adapter_failure")
        key = (record["case_id"], record["engine"], record["step"], record["layer"])
        if record["verdict"] == "unsupported":
            if record["engine"] in POLICY_ENGINES:
                unsupported_actual[(record["case_id"], record["engine"])].add(str(adapter_failure))
            elif not isinstance(adapter_failure, str) or not adapter_failure.startswith("Unsupported(") or not adapter_failure.endswith(")"):
                errors.append(f"unsupported verdict without capability evidence {key}: {adapter_failure}")
        elif adapter_failure is not None and not (
            record["engine"] == "datafusion"
            and record["verdict"] == "blocked"
            and adapter_failure == setup_failures.get(record["case_id"])
        ):
            errors.append(f"adapter failure {key}: {adapter_failure}")
        if record.get("evidence", {}).get("cleanup_failure") is not None:
            errors.append(
                f"cleanup failure {(record['case_id'], record['engine'], record['step'], record['layer'])}: "
                f"{record['evidence']['cleanup_failure']}"
            )
        datafusion_setup_block = record["engine"] == "datafusion" and record["case_id"] in setup_failures
        if record["verdict"] == "blocked" and not datafusion_setup_block and not blocked_by_earlier_failure(record, step_verdicts):
            errors.append(
                f"unexpected blocked verdict {(record['case_id'], record['engine'], record['step'], record['layer'])}"
            )
        if record["verdict"] == "skipped":
            errors.append(
                f"unexpected skipped verdict {(record['case_id'], record['engine'], record['step'], record['layer'])}"
            )

    if capabilities.get("schema_version") != 1:
        errors.append("unsupported capability policy schema")
    unsupported_expected: dict[tuple[str, str], str] = {}
    unsupported = capabilities.get("unsupported")
    if not isinstance(unsupported, list):
        errors.append("capability policy must contain an unsupported array")
        unsupported = []
    for entry in unsupported:
        required = [
            "corpus_revision",
            "case_id",
            "capability",
            "observed_reason",
            "reason",
            "owner",
            "reference",
            "review_by",
        ]
        base = (entry.get("case_id"), entry.get("capability"))
        if any(not isinstance(entry.get(field), str) or not entry[field].strip() for field in required):
            errors.append(f"incomplete capability entry {base}")
        if any("*" in str(entry.get(field, "")) for field in required):
            errors.append(f"wildcard capability entry {base}")
        if not isinstance(entry.get("capability"), str) or not re.fullmatch(r"[a-z][a-z0-9_]+", entry["capability"]):
            errors.append(f"invalid capability name {base}")
        if entry.get("corpus_revision") != (inventories[0].get("corpus_revision") if inventories else None):
            errors.append(f"wrong capability corpus revision {base}")
        if entry.get("case_id") not in known_cases:
            errors.append(f"unknown capability case {base}")
        try:
            if dt.date.fromisoformat(entry.get("review_by", "")) < dt.date.today():
                errors.append(f"expired capability entry {base}")
        except ValueError:
            errors.append(f"invalid capability review date {base}")
        engines_value = entry.get("engines")
        if not isinstance(engines_value, list) or not engines_value or set(engines_value) - POLICY_ENGINES:
            errors.append(f"invalid capability engines {base}")
            continue
        for engine in engines_value:
            key = (entry.get("case_id"), engine)
            if key in unsupported_expected:
                errors.append(f"duplicate capability entry {key}")
            unsupported_expected[key] = entry.get("observed_reason")
    for key, actual_reasons in unsupported_actual.items():
        expected_reason = unsupported_expected.get(key)
        if expected_reason is None:
            errors.append(f"unexpected unsupported case {key}: {sorted(actual_reasons)}")
        elif actual_reasons != {expected_reason}:
            errors.append(
                f"unsupported capability changed {key}: expected {expected_reason!r}, actual {sorted(actual_reasons)}"
            )
    for key in unsupported_expected.keys() - unsupported_actual.keys():
        errors.append(f"unexpected capability support {key}")

    records.sort(key=lambda record: (record["case_id"], record["engine"], record["step"], record["layer"]))
    verdicts: dict[str, int] = defaultdict(int)
    verdicts_by_engine: dict[str, dict[str, int]] = defaultdict(lambda: defaultdict(int))
    for record in records:
        verdicts[record["verdict"]] += 1
        verdicts_by_engine[record["engine"]][record["verdict"]] += 1
    aggregate = {
        "schema_version": 1,
        "corpus_revision": inventories[0].get("corpus_revision") if inventories else None,
        "repository_revision": repository_revision,
        "engines": sorted(engine for engine in engines if isinstance(engine, str)),
        "expanded_cases": inventories[0].get("expanded_cases") if inventories else 0,
        "verdicts": dict(sorted(verdicts.items())),
        "verdicts_by_engine": verdicts_by_engine,
        "records": records,
        "policy_errors": errors,
    }
    (output / "aggregate.json").write_text(canonical(aggregate) + "\n", encoding="utf-8")
    lines = [
        f"openCypher TCK: {aggregate['expanded_cases']} expanded cases across {', '.join(aggregate['engines'])}",
        "verdicts: " + ", ".join(f"{key}={value}" for key, value in aggregate["verdicts"].items()),
        f"policy errors: {len(errors)}",
    ]
    for engine, counts in sorted(verdicts_by_engine.items()):
        scope = " (new product differences are advisory)" if engine == "datafusion" else ""
        lines.append(f"{engine}{scope}: " + ", ".join(f"{key}={value}" for key, value in sorted(counts.items())))
    print("\n".join(lines))
    lines.extend(f"- {error}" for error in errors)
    (output / "summary.txt").write_text("\n".join(lines) + "\n", encoding="utf-8")
    return errors


def main() -> int:
    if len(sys.argv) != 3:
        raise SystemExit("usage: aggregate_cypher_tck.py SHARDS OUTPUT")
    revision = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT, text=True).strip()
    errors = aggregate(Path(sys.argv[1]), Path(sys.argv[2]), repository_revision=revision)
    return 1 if errors else 0


if __name__ == "__main__":
    raise SystemExit(main())
