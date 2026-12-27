"""Failure-injection tests for the process runner and aggregate policy gate."""
from __future__ import annotations

import copy
import importlib.util
import json
import os
import re
import tempfile
import unittest
from pathlib import Path


SCRIPT_DIR = Path(__file__).resolve().parent


def load_module(name: str, path: Path):
    spec = importlib.util.spec_from_file_location(name, path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


aggregate_script = load_module("aggregate_cypher_tck", SCRIPT_DIR / "aggregate_cypher_tck.py")
runner_script = load_module("run_cypher_tck", SCRIPT_DIR / "run_cypher_tck.py")
ledger_script = load_module("validate_cypher_test_ledger", SCRIPT_DIR / "validate_cypher_test_ledger.py")


class LedgerValidationTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temporary = tempfile.TemporaryDirectory(dir="/var/tmp")
        self.ledger = Path(self.temporary.name) / "coverage-migration.json"
        self.original_ledger = ledger_script.LEDGER
        self.ledger.write_text(ledger_script.LEDGER.read_text(encoding="utf-8"), encoding="utf-8")
        self.original_text = self.ledger.read_text(encoding="utf-8")
        ledger_script.LEDGER = self.ledger

    def tearDown(self) -> None:
        ledger_script.LEDGER = self.original_ledger
        self.temporary.cleanup()

    def test_current_ledger_passes(self) -> None:
        self.assertEqual(ledger_script.validate(), (43, 515))

    def test_missing_byog_record_fails(self) -> None:
        payload = json.loads(self.ledger.read_text(encoding="utf-8"))
        removed = next(record for record in payload["records"] if record["target"] == "byog_identity")
        payload["records"].remove(removed)
        payload["record_count"] -= 1
        self.ledger.write_text(json.dumps(payload), encoding="utf-8")
        with self.assertRaisesRegex(ValueError, "missing: byog_identity::"):
            ledger_script.validate()

    def test_stale_target_count_fails(self) -> None:
        payload = json.loads(self.ledger.read_text(encoding="utf-8"))
        payload["target_count"] -= 1
        self.ledger.write_text(json.dumps(payload), encoding="utf-8")
        with self.assertRaisesRegex(ValueError, "target count mismatch"):
            ledger_script.validate()

    def test_stale_record_fails(self) -> None:
        payload = json.loads(self.ledger.read_text(encoding="utf-8"))
        stale = copy.deepcopy(next(record for record in payload["records"] if record["target"] == "statistics_access"))
        stale["key"] = "statistics_access::removed_ranking_test"
        stale["function"] = "removed_ranking_test"
        payload["records"].append(stale)
        payload["record_count"] += 1
        self.ledger.write_text(json.dumps(payload), encoding="utf-8")

        with self.assertRaisesRegex(ValueError, "stale: statistics_access::removed_ranking_test"):
            ledger_script.validate()

    def test_current_ledger_has_no_obligation_gaps(self) -> None:
        payload = json.loads(self.ledger.read_text(encoding="utf-8"))
        for record in payload["records"]:
            self.assertTrue(record["required_layers"], record["key"])
            self.assertTrue(record["assertion_contracts"], record["key"])

    def test_migrated_record_without_replacement_fails(self) -> None:
        payload = json.loads(self.ledger.read_text(encoding="utf-8"))
        record = payload["records"][0]
        record["disposition"] = "migrated"
        record["provisional_replacements"] = []
        self.ledger.write_text(json.dumps(payload), encoding="utf-8")
        with self.assertRaisesRegex(ValueError, "migrated record has no replacement"):
            ledger_script.validate()

    def test_migrated_record_with_null_replacement_fails(self) -> None:
        payload = json.loads(self.ledger.read_text(encoding="utf-8"))
        record = payload["records"][0]
        record["disposition"] = "migrated"
        record["provisional_replacements"] = [None]
        self.ledger.write_text(json.dumps(payload), encoding="utf-8")
        with self.assertRaisesRegex(ValueError, "provisional_replacements entries must be non-empty strings"):
            ledger_script.validate()

    def test_migrated_record_missing_obligations_fails(self) -> None:
        for field in ("required_layers", "assertion_contracts"):
            with self.subTest(field=field):
                payload = json.loads(self.original_text)
                record = payload["records"][0]
                record["disposition"] = "migrated"
                record["provisional_replacements"] = ["case::id"]
                record[field] = []
                self.ledger.write_text(json.dumps(payload), encoding="utf-8")
                with self.assertRaisesRegex(ValueError, f"{field} must not be empty"):
                    ledger_script.validate()

    def test_dual_covered_record_without_replacement_fails(self) -> None:
        payload = json.loads(self.ledger.read_text(encoding="utf-8"))
        record = payload["records"][0]
        record["disposition"] = "dual-covered"
        record["provisional_replacements"] = []
        self.ledger.write_text(json.dumps(payload), encoding="utf-8")
        with self.assertRaisesRegex(ValueError, "dual-covered record has no replacement"):
            ledger_script.validate()

    def test_migrated_record_with_replacement_and_obligations_passes(self) -> None:
        payload = json.loads(self.ledger.read_text(encoding="utf-8"))
        record = payload["records"][0]
        record["disposition"] = "migrated"
        record["retained_bespoke"] = []
        record["provisional_replacements"] = ["case::id"]
        self.ledger.write_text(json.dumps(payload), encoding="utf-8")
        self.assertEqual(ledger_script.validate(), (43, 515))


class AggregateGateTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temporary = tempfile.TemporaryDirectory(dir="/var/tmp")
        self.root = Path(self.temporary.name)
        self.shards = self.root / "shards"
        self.output = self.root / "output"
        self.policy = self.root / "divergences.json"
        self.capabilities = self.root / "capabilities.json"
        lock = aggregate_script.load(aggregate_script.CORPUS_LOCK)
        self.revision = lock["commit"]
        self.case_id = f"opencypher-tck@{self.revision}:feature.feature:1:1:-:-"
        self.advisory_case_id = f"opencypher-tck@{self.revision}:feature.feature:2:1:-:-"
        self.inventory = {
            "schema_version": 1,
            "engine": "legacy",
            "corpus_revision": self.revision,
            "corpus_sha256": lock["corpus_sha256"],
            "feature_files": lock["feature_files"],
            "scenario_definitions": lock["scenario_definitions"],
            "expected_scenario_definitions": lock["scenario_definitions"],
            "expanded_cases": 2,
            "selected_cases": 2,
            "case_ids": [self.case_id, self.advisory_case_id],
            "execution_ids": [f"{self.case_id}#0", f"{self.advisory_case_id}#0"],
        }
        self.policy.write_text(json.dumps({"schema_version": 1, "divergences": []}), encoding="utf-8")
        self.capabilities.write_text(json.dumps({"schema_version": 1, "unsupported": []}), encoding="utf-8")
        self.write_baseline({})

    def write_baseline(self, setup_failures: dict[str, str]) -> None:
        (self.root / "datafusion-baseline.json").write_text(
            json.dumps({
                "corpus_revision": self.revision,
                "source": "synthetic report",
                "passing_cases": [self.case_id],
                "setup_failures": setup_failures,
            }),
            encoding="utf-8",
        )

    def tearDown(self) -> None:
        self.temporary.cleanup()

    def records(self, engine: str) -> list[dict]:
        return [
            {
                "case_id": case_id,
                "engine": engine,
                "step": 0,
                "layer": layer,
                "verdict": "pass",
                "evidence": {"observation": {"engine": engine, "execution_path": "DataFusion Cypher read"}}
                if engine == "datafusion"
                else {},
            }
            for case_id in self.inventory["case_ids"]
            for layer in sorted(aggregate_script.EXPECTED_LAYERS)
        ]

    def write_fixture(self, mutate=None) -> None:
        for engine in sorted(aggregate_script.EXPECTED_ENGINES):
            directory = self.shards / engine
            directory.mkdir(parents=True, exist_ok=True)
            inventory = copy.deepcopy(self.inventory)
            inventory["engine"] = engine
            records = self.records(engine)
            if mutate is not None:
                mutate(engine, inventory, records)
            (directory / "inventory.json").write_text(json.dumps(inventory), encoding="utf-8")
            (directory / "report.json").write_text(
                json.dumps({
                    "schema_version": 1,
                    "corpus_revision": self.revision,
                    "repository_revision": "fixture-repository-revision",
                    "records": records,
                }),
                encoding="utf-8",
            )

    def aggregate(self) -> list[str]:
        return aggregate_script.aggregate(
            self.shards, self.output, self.policy, self.capabilities, repository_revision="fixture-repository-revision"
        )

    def test_baseline_fixture_passes(self) -> None:
        self.write_fixture()
        self.assertEqual(self.aggregate(), [])

    def test_datafusion_report_and_repository_revision_are_required(self) -> None:
        self.write_fixture()
        report = self.shards / "datafusion" / "report.json"
        payload = json.loads(report.read_text(encoding="utf-8"))
        payload["repository_revision"] = "stale"
        report.write_text(json.dumps(payload), encoding="utf-8")
        self.assertTrue(any("repository revision differs" in error for error in self.aggregate()))
        report.unlink()
        self.assertTrue(any("missing report for inventory" in error and "datafusion" in error for error in self.aggregate()))

    def test_datafusion_baseline_pass_regressions_gate_new_differences_stay_visible(self) -> None:
        def mutate_case(case_id):
            def mutate(engine, inventory, records):
                if engine == "datafusion":
                    next(record for record in records if record["case_id"] == case_id and record["layer"] == "execution")["verdict"] = "fail"

            return mutate

        self.write_fixture(mutate_case(self.advisory_case_id))
        self.assertEqual(self.aggregate(), [])
        payload = json.loads((self.output / "aggregate.json").read_text(encoding="utf-8"))
        self.assertEqual(payload["verdicts_by_engine"]["datafusion"]["fail"], 1)

        self.write_fixture(mutate_case(self.case_id))
        self.assertTrue(any("DataFusion baseline pass regressed" in error for error in self.aggregate()))

    def test_datafusion_setup_failure_requires_exact_case_and_evidence(self) -> None:
        reason = 'Setup("recorded product gap")'
        self.write_baseline({self.advisory_case_id: reason})

        def block_case(adapter_failure):
            def mutate(engine, inventory, records):
                for record in records:
                    if engine == "datafusion" and record["case_id"] == self.advisory_case_id:
                        record.update(verdict="blocked", evidence={"adapter_failure": adapter_failure})

            return mutate

        self.write_fixture(block_case(reason))
        self.assertEqual(self.aggregate(), [])
        self.write_fixture()
        self.assertEqual(self.aggregate(), [])
        for failure in ['Setup("different error")', "Timeout", None]:
            with self.subTest(failure=failure):
                self.write_fixture(block_case(failure))
                self.assertTrue(any("adapter failure" in error or "unexplained blocked" in error for error in self.aggregate()))

    def test_datafusion_cannot_report_a_legacy_query_observation(self) -> None:
        def mutate(engine, inventory, records):
            if engine == "datafusion":
                records[0]["evidence"]["observation"]["execution_path"] = "legacy libcypher parser and shard executor"

        self.write_fixture(mutate)
        self.assertTrue(any("does not use the DataFusion route" in error for error in self.aggregate()))

    def test_datafusion_unsupported_requires_capability_evidence(self) -> None:
        def unsupported_case(reason):
            def mutate(engine, inventory, records):
                for record in records:
                    if engine == "datafusion" and record["case_id"] == self.advisory_case_id:
                        record.update(verdict="unsupported", evidence={"adapter_failure": reason})

            return mutate

        self.write_fixture(unsupported_case('Unsupported("procedure fixture")'))
        self.assertEqual(self.aggregate(), [])
        self.write_fixture(unsupported_case('Infrastructure("adapter failed")'))
        self.assertTrue(any("unsupported verdict without capability evidence" in error for error in self.aggregate()))

    def test_missing_report_record_fails(self) -> None:
        self.write_fixture(lambda engine, inventory, records: records.pop() if engine == "legacy" else None)
        self.assertTrue(any("incomplete four-level record" in error for error in self.aggregate()))

    def test_duplicate_inventory_identities_fail(self) -> None:
        def mutate(engine, inventory, records):
            inventory.update(
                expanded_cases=2,
                selected_cases=2,
                case_ids=[self.case_id, self.case_id],
                execution_ids=[f"{self.case_id}#0", f"{self.case_id}#0"],
            )

        self.write_fixture(mutate)
        errors = self.aggregate()
        self.assertTrue(any("case inventory contains duplicate identities" in error for error in errors))
        self.assertTrue(any("execution inventory contains duplicate identities" in error for error in errors))

    def test_execution_identity_must_reference_and_cover_inventory_cases(self) -> None:
        second = "opencypher-tck@revision:other.feature:1:1:-:-"

        def mutate(engine, inventory, records):
            inventory.update(
                expanded_cases=2,
                selected_cases=2,
                case_ids=[self.case_id, second],
                execution_ids=[f"{self.case_id}#0", "unknown#0"],
            )

        self.write_fixture(mutate)
        errors = self.aggregate()
        self.assertTrue(any("references unknown case" in error for error in errors))
        self.assertTrue(any("does not cover every case" in error for error in errors))

    def test_unknown_verdict_fails(self) -> None:
        self.write_fixture(
            lambda engine, inventory, records: records[0].update(verdict="unknown") if engine == "legacy" else None
        )
        self.assertTrue(any("unknown report verdict" in error for error in self.aggregate()))

    def test_adapter_failure_fails(self) -> None:
        def mutate(engine, inventory, records):
            if engine == "legacy":
                records[0]["evidence"]["adapter_failure"] = "process_timeout"
                records[0]["verdict"] = "blocked"

        self.write_fixture(mutate)
        self.assertTrue(any("adapter failure" in error and "process_timeout" in error for error in self.aggregate()))

    def test_blocked_verdict_without_adapter_failure_fails(self) -> None:
        def mutate(engine, inventory, records):
            if engine == "legacy":
                for record in records:
                    record["verdict"] = "blocked"
                    record["evidence"] = {}

        self.write_fixture(mutate)
        self.assertTrue(any("unexpected blocked verdict" in error for error in self.aggregate()))

    def allow_divergence(self, layer: str, records: list[dict]) -> None:
        failing = [record for record in records if record["layer"] == layer and record["case_id"] == self.case_id]
        entry = {
            "corpus_revision": self.revision,
            "case_id": self.case_id,
            "engine": "legacy",
            "layer": layer,
            "expected_signature": aggregate_script.signature(failing),
            "reason": "known divergence",
            "owner": "query-language",
            "reference": "https://github.com/hydra-db/hydradb/issues/408",
            "review_by": "2999-01-01",
        }
        self.policy.write_text(json.dumps({"schema_version": 1, "divergences": [entry]}), encoding="utf-8")

    def block_after(self, failed_layer: str, blocked_layers: set[str]):
        def mutate(engine, inventory, records):
            if engine != "legacy":
                return
            for record in records:
                if record["case_id"] != self.case_id:
                    continue
                if record["layer"] == failed_layer:
                    record["verdict"] = "fail"
                    record["evidence"] = {"mismatch": failed_layer}
                elif record["layer"] in blocked_layers:
                    record["verdict"] = "blocked"
            self.allow_divergence(failed_layer, records)

        return mutate

    def test_blocked_after_known_semantics_failure_passes(self) -> None:
        self.write_fixture(self.block_after("semantics", {"execution"}))
        self.assertEqual(self.aggregate(), [])

    def test_blocked_after_known_parser_failure_passes(self) -> None:
        self.write_fixture(self.block_after("parser", {"semantics", "execution"}))
        self.assertEqual(self.aggregate(), [])

    def test_blocked_after_unknown_failure_still_fails(self) -> None:
        self.write_fixture(self.block_after("semantics", {"execution"}))
        self.policy.write_text(json.dumps({"schema_version": 1, "divergences": []}), encoding="utf-8")
        errors = self.aggregate()
        self.assertTrue(any("unexpected failure" in error for error in errors))
        self.assertFalse(any("unexpected blocked verdict" in error for error in errors))

    def test_blocked_after_passing_layers_fails(self) -> None:
        def mutate(engine, inventory, records):
            if engine == "legacy":
                next(record for record in records if record["layer"] == "execution")["verdict"] = "blocked"

        self.write_fixture(mutate)
        errors = self.aggregate()
        self.assertEqual(len(errors), 1)
        self.assertIn("unexpected blocked verdict", errors[0])
        self.assertIn("'execution'", errors[0])

    def test_blocked_before_failure_fails(self) -> None:
        self.write_fixture(self.block_after("execution", {"semantics"}))
        errors = self.aggregate()
        self.assertTrue(any("unexpected blocked verdict" in error and "'semantics'" in error for error in errors))

    def test_cleanup_failure_fails(self) -> None:
        self.write_fixture(
            lambda engine, inventory, records: records[0]["evidence"].update(cleanup_failure="close failed")
            if engine == "legacy"
            else None
        )
        self.assertTrue(any("cleanup failure" in error for error in self.aggregate()))

    def unsupported_fixture(self, observed_reason: str, actual_reason: object) -> None:
        self.capabilities.write_text(
            json.dumps({
                "schema_version": 1,
                "unsupported": [{
                    "corpus_revision": self.revision,
                    "case_id": self.case_id,
                    "capability": "composite parameters",
                    "observed_reason": observed_reason,
                    "reason": "fixture",
                    "owner": "fixture",
                    "reference": "fixture",
                    "review_by": "2999-01-01",
                    "engines": sorted(aggregate_script.POLICY_ENGINES),
                }],
            }),
            encoding="utf-8",
        )

        def mutate(engine, inventory, records):
            for record in records:
                if engine in aggregate_script.POLICY_ENGINES and record["case_id"] == self.case_id:
                    record["verdict"] = "unsupported"
                    if actual_reason is not None:
                        record["evidence"]["adapter_failure"] = actual_reason

        self.write_fixture(mutate)

    def test_capability_reason_must_match_the_adapter_failure_exactly(self) -> None:
        recorded = 'Unsupported("parameter $expr uses a composite value unsupported by the production shard context")'
        self.unsupported_fixture(recorded, recorded)
        self.assertEqual(self.aggregate(), [])

    def test_drifted_adapter_failure_text_fails_the_gate(self) -> None:
        self.unsupported_fixture(
            'Unsupported("parameter $expr uses a composite value unsupported by the production shard context")',
            'Unsupported("parameter $expr is a map value unsupported by the production shard context")',
        )
        self.assertTrue(any("unsupported capability changed" in error for error in self.aggregate()))

    def test_missing_adapter_failure_does_not_match_none(self) -> None:
        self.unsupported_fixture("None", None)
        self.assertTrue(any("unsupported verdict without capability evidence" in error for error in self.aggregate()))

    def test_non_string_adapter_failure_does_not_match_its_string_form(self) -> None:
        self.unsupported_fixture("7", 7)
        self.assertTrue(any("unsupported verdict without capability evidence" in error for error in self.aggregate()))

    def test_skipped_verdict_fails(self) -> None:
        self.write_fixture(
            lambda engine, inventory, records: records[0].update(verdict="skipped") if engine == "legacy" else None
        )
        self.assertTrue(any("unexpected skipped verdict" in error for error in self.aggregate()))


class RunnerSafetyTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temporary = tempfile.TemporaryDirectory(dir="/var/tmp")
        self.root = Path(self.temporary.name)

    def tearDown(self) -> None:
        self.temporary.cleanup()

    def test_every_engine_builds_the_conformance_target_features(self) -> None:
        self.assertEqual(aggregate_script.EXPECTED_ENGINES, set(runner_script.ENGINE_FEATURES))
        for engine, features in runner_script.ENGINE_FEATURES.items():
            self.assertIn("experimental-cypher-engine", features.split(","), engine)
        self.assertIn("datafusion-cypher-engine", runner_script.ENGINE_FEATURES["datafusion"].split(","))
        self.assertNotIn("datafusion", aggregate_script.POLICY_ENGINES)

    def test_every_engine_report_reaches_the_required_aggregate(self) -> None:
        workflow = (SCRIPT_DIR.parents[2] / ".github" / "workflows" / "opencypher-tck.yml").read_text(encoding="utf-8")
        matrix = re.search(r"^\s*engine:\s*\[([^]]+)\]", workflow, re.MULTILINE)
        self.assertIsNotNone(matrix)
        self.assertEqual({engine.strip() for engine in matrix.group(1).split(",")}, aggregate_script.EXPECTED_ENGINES)
        self.assertIn("name: opencypher-tck-${{ matrix.engine }}", workflow)
        self.assertIn("pattern: opencypher-tck-*", workflow)
        self.assertIn("needs: corpus", workflow)
        self.assertNotIn("continue-on-error", workflow)

    def test_report_path_inside_repository_is_rejected(self) -> None:
        with self.assertRaisesRegex(ValueError, "outside the repository"):
            runner_script.prepare_report_directory(self.root, self.root / "report")

    def test_process_failure_classifies_timeout_and_crash_separately(self) -> None:
        timeout_worker = self.root / "timeout-worker"
        timeout_worker.write_text("#!/bin/sh\nsleep 1\n", encoding="utf-8")
        timeout_worker.chmod(0o755)
        ok, timeout_reason = runner_script.run_process(timeout_worker, os.environ.copy(), self.root / "timeout.log", 0.01)
        self.assertFalse(ok)
        self.assertEqual(runner_script.process_failure_kind(timeout_reason), "process_timeout")

        crash_worker = self.root / "crash-worker"
        crash_worker.write_text("#!/bin/sh\nexit 23\n", encoding="utf-8")
        crash_worker.chmod(0o755)
        ok, crash_reason = runner_script.run_process(crash_worker, os.environ.copy(), self.root / "crash.log", 5)
        self.assertFalse(ok)
        self.assertEqual(crash_reason, "exit 23")
        self.assertEqual(runner_script.process_failure_kind(crash_reason), "process_exit")

    def test_missing_shard_report_blocks_every_execution_step(self) -> None:
        records = runner_script.blocked_case("case", "datafusion", [0, 1], "process completed without a report")
        self.assertEqual({(record["step"], record["layer"]) for record in records}, {
            (step, layer) for step in (0, 1) for layer in aggregate_script.EXPECTED_LAYERS
        })
        self.assertTrue(all(record["evidence"]["adapter_failure"] == "missing_report" for record in records))

    def test_unrelated_report_file_is_preserved(self) -> None:
        report = Path(tempfile.mkdtemp(dir="/var/tmp"))
        self.addCleanup(lambda: __import__("shutil").rmtree(report, ignore_errors=True))
        unrelated = report / "keep.txt"
        unrelated.write_text("keep", encoding="utf-8")
        (report / "report.json").write_text("owned", encoding="utf-8")
        runner_script.prepare_report_directory(self.root, report)
        self.assertEqual(unrelated.read_text(encoding="utf-8"), "keep")
        self.assertFalse((report / "report.json").exists())

    def test_failed_process_logs_survive_pruning(self) -> None:
        work = self.root / "work"
        shard = work / "shard"
        shard.mkdir(parents=True)
        (shard / "run.log").write_text("failure", encoding="utf-8")
        (work / "inventory.log").write_text("inventory", encoding="utf-8")
        (shard / "report.json").write_text("partial", encoding="utf-8")
        runner_script.prune_work_files(work)
        self.assertEqual((shard / "run.log").read_text(encoding="utf-8"), "failure")
        self.assertEqual((work / "inventory.log").read_text(encoding="utf-8"), "inventory")
        self.assertFalse((shard / "report.json").exists())


if __name__ == "__main__":
    unittest.main()
