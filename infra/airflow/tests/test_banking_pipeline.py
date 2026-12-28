"""Run inside the Airflow worker. CLI calls are mocked and all files are temporary."""

import hashlib
import json
import subprocess
import tempfile
import unittest
from datetime import timedelta
from pathlib import Path
from unittest.mock import patch

from infra.airflow.dags import banking_pipeline as module


class BankingDagTests(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.enterContext(patch.object(module, "DATA_ROOT", self.root))
        self.uid = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa"
        self.enterContext(patch.object(module, "get_current_context", return_value={
            "params": {"batch_run_id": self.uid.upper(), "customer_count": 5},
        }))
        self.run = self.enterContext(patch.object(module.subprocess, "run"))
        self.dag = module.banking_pipeline()
        self.publish = self.dag.get_task("publish_batch").python_callable
        self.consume = self.dag.get_task("consume_batch").python_callable
        self.analyze = self.dag.get_task("analyze_and_report").python_callable
        self.batch = self.root / "batches" / self.uid
        self.db = self.root / "db" / (self.uid + ".duckdb")
        self.export = self.root / "exports" / self.uid
        self.delivery = dict(acknowledged=20, failed=0, pending=0)
        self.receipt = dict(received=20, committed=20, inserted=20, duplicate=0, rejected=0, replayed=0)
        self.published = dict(batch_run_id=self.uid, acknowledged=20, event_count=20,
                              topic="banking-airflow-" + self.uid, group_id=f"banking-airflow-{self.uid}-consumer",
                              db_path=str(self.db), batch_manifest_path=str(self.batch / "manifest.json"))

    def producer_response(self, *args, **kwargs):
        self.batch.mkdir(parents=True)
        (self.batch / "manifest.json").write_text(json.dumps({
            "simulation": {"run_id": self.uid}, "event_count": 20,
        }))
        return subprocess.CompletedProcess(args, 0, "Producer summary: " + json.dumps(self.delivery), "")

    def export_fixture(self):
        self.export.mkdir(parents=True)
        datasets = []
        for name in sorted(module.EXPECTED_CSV):
            data = b"value\n1\n"
            (self.export / name).write_bytes(data)
            datasets.append(dict(file=name, rows=1, columns={"value": "INTEGER"},
                                 sha256=hashlib.sha256(data).hexdigest()))
        return dict(selection={"run_id": self.uid}, source_database=str(self.db), quality_passed=True,
                    error_checks=0, datasets=datasets)

    def save_manifest(self, manifest):
        (self.export / "manifest.json").write_text(json.dumps(manifest))
        self.run.return_value = subprocess.CompletedProcess([], 0, "", "")

    def test_dag_contract(self):
        self.dag.validate()
        self.assertIsNone(self.dag.schedule)
        self.assertFalse(self.dag.catchup)
        self.assertEqual(self.dag.max_active_runs, 1)
        tasks = self.dag.topological_sort()
        self.assertEqual([t.task_id for t in tasks], ["publish_batch", "consume_batch", "analyze_and_report"])
        self.assertEqual([t.downstream_task_ids for t in tasks], [{"consume_batch"}, {"analyze_and_report"}, set()])
        self.assertEqual([t.retries for t in tasks], [0, 0, 0])
        self.assertEqual([t.execution_timeout for t in tasks], [timedelta(seconds=s) for s in (150, 630, 150)])

    def test_uppercase_id_and_three_task_handoff(self):
        self.enterContext(patch.dict(module.os.environ, BANKING_KAFKA_BOOTSTRAP_SERVERS="example:9092"))
        self.run.side_effect = self.producer_response
        result = self.publish()
        self.assertEqual(result, self.published)
        args, options = self.run.call_args
        self.assertIn(self.uid, args[0])
        self.assertEqual(options["timeout"], 120)
        self.assertEqual(options["env"]["BANKING_KAFKA_TOPIC"], result["topic"])
        self.assertEqual(options["env"]["BANKING_KAFKA_BOOTSTRAP_SERVERS"], "example:9092")
        self.run.side_effect = None
        self.run.return_value = subprocess.CompletedProcess([], 0, "Consumer summary: " + json.dumps(self.receipt), "")
        consumed = self.consume(result)
        self.assertEqual(consumed, dict(batch_run_id=self.uid, db_path=str(self.db), acknowledged=20, **self.receipt))
        args, options = self.run.call_args
        self.assertEqual(args[0][-4:], ["--max-messages", "20", "--idle-timeout", "60"])
        self.assertEqual(options["env"]["BANKING_KAFKA_GROUP_ID"], result["group_id"])
        self.assertEqual(options["timeout"], 600)
        self.save_manifest(self.export_fixture())
        self.assertEqual(self.analyze(consumed), dict(batch_run_id=self.uid, export_dir=str(self.export),
                         export_manifest_path=str(self.export / "manifest.json"), quality_passed=True))
        self.assertEqual(self.run.call_args.kwargs["timeout"], 120)

    def test_occupied_paths_block_publication(self):
        for path in (self.batch, self.db, Path(str(self.db) + ".wal"), self.export):
            with self.subTest(path=path):
                path.parent.mkdir(parents=True, exist_ok=True)
                path.touch()
                with self.assertRaises(FileExistsError):
                    self.publish()
                self.run.assert_not_called()
                path.unlink()

    def test_nonzero_exits_propagate_before_reading_artifacts(self):
        for task, args, code in [(self.publish, (), 1), (self.consume, (self.published,), 1),
                                 (self.analyze, (self.published,), 2)]:
            with self.subTest(task=task.__name__):
                self.run.return_value = subprocess.CompletedProcess([], code, "", "failed")
                with self.assertRaises(subprocess.CalledProcessError) as error:
                    task(*args)
                self.assertEqual(error.exception.returncode, code)

    def test_subprocess_timeouts_propagate(self):
        self.run.side_effect = subprocess.TimeoutExpired("test", 1)
        for task, args in [(self.publish, ()), (self.consume, (self.published,)), (self.analyze, (self.published,))]:
            with self.subTest(task=task.__name__), self.assertRaises(subprocess.TimeoutExpired):
                task(*args)

    def test_missing_or_malformed_summaries(self):
        for task, args, prefix in [(self.publish, (), "Producer"), (self.consume, (self.published,), "Consumer")]:
            for output, error in [("", RuntimeError), (prefix + " summary: {", ValueError),
                                  (prefix + " summary: {}", KeyError)]:
                self.run.return_value = subprocess.CompletedProcess([], 0, output, "")
                with self.subTest(output=output), self.assertRaises(error):
                    task(*args)

    def test_producer_count_mismatch(self):
        self.delivery["acknowledged"] = 19
        self.run.side_effect = self.producer_response
        with self.assertRaisesRegex(RuntimeError, "count mismatch"):
            self.publish()

    def test_consumer_count_mismatch(self):
        self.receipt["committed"] = 19
        self.run.return_value = subprocess.CompletedProcess([], 0, "Consumer summary: " + json.dumps(self.receipt), "")
        with self.assertRaisesRegex(RuntimeError, "count mismatch"):
            self.consume(self.published)

    def test_failed_quality_even_when_cli_returns_zero(self):
        manifest = self.export_fixture()
        manifest["quality_passed"] = False
        self.save_manifest(manifest)
        with self.assertRaisesRegex(RuntimeError, "quality"):
            self.analyze(self.published)

    def test_wrong_export_batch(self):
        manifest = self.export_fixture()
        manifest["selection"]["run_id"] = "another-batch"
        self.save_manifest(manifest)
        with self.assertRaisesRegex(RuntimeError, "ID mismatch"):
            self.analyze(self.published)

    def test_missing_and_corrupt_reports(self):
        manifest = self.export_fixture()
        self.save_manifest(manifest)
        path = self.export / manifest["datasets"][0]["file"]
        path.unlink()
        with self.assertRaisesRegex(RuntimeError, "file set"):
            self.analyze(self.published)
        path.write_bytes(b"changed")
        with self.assertRaisesRegex(RuntimeError, "checksum"):
            self.analyze(self.published)

    def test_inconsistent_manifest(self):
        manifest = self.export_fixture()
        manifest["datasets"][0]["rows"] = 2
        self.save_manifest(manifest)
        with self.assertRaisesRegex(RuntimeError, "row count"):
            self.analyze(self.published)
        manifest["datasets"].pop()
        self.save_manifest(manifest)
        with self.assertRaisesRegex(RuntimeError, "seven"):
            self.analyze(self.published)
