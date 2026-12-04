import contextlib
import io
import json
import subprocess
import sys
import unittest
from pathlib import Path

from partition_fsm.cli import main
from tests.scenario_builder import example_path

REPO_ROOT = Path(__file__).resolve().parent.parent


class TestCli(unittest.TestCase):
    def test_text_report_main(self):
        output = io.StringIO()
        with contextlib.redirect_stdout(output):
            rc = main([example_path("concurrent_ddl.json")])
        self.assertEqual(rc, 0)
        text = output.getvalue()
        self.assertIn("推演报告", text)
        self.assertIn("可查询分区集合", text)
        self.assertIn("重复行", text)
        self.assertIn("旧快照", text)
        self.assertIn("回滚顺序", text)
        self.assertIn("不连接数据库", text)

    def test_json_report_main(self):
        output = io.StringIO()
        with contextlib.redirect_stdout(output):
            rc = main(["--json", example_path("constraint_failure.json")])
        self.assertEqual(rc, 0)
        payload = json.loads(output.getvalue())
        self.assertIn("slices", payload)
        self.assertIn("recovery_plan", payload)
        self.assertTrue(payload["recovery_plan"]["rollback_order"])

    def test_default_example_when_no_path(self):
        output = io.StringIO()
        with contextlib.redirect_stdout(output):
            rc = main([])
        self.assertEqual(rc, 0)
        self.assertIn("orders", output.getvalue())

    def test_list_examples(self):
        output = io.StringIO()
        with contextlib.redirect_stdout(output):
            rc = main(["--list-examples"])
        self.assertEqual(rc, 0)
        listing = output.getvalue()
        self.assertIn("concurrent_ddl.json", listing)
        self.assertIn("constraint_failure.json", listing)

    def test_missing_file_returns_2(self):
        stderr = io.StringIO()
        with contextlib.redirect_stderr(stderr):
            rc = main([str(REPO_ROOT / "does_not_exist.json")])
        self.assertEqual(rc, 2)
        self.assertIn("不存在", stderr.getvalue())

    def test_module_entrypoint_subprocess(self):
        proc = subprocess.run(
            [sys.executable, "-m", "partition_fsm.cli",
             example_path("concurrent_ddl.json")],
            cwd=str(REPO_ROOT),
            capture_output=True,
            text=True,
            timeout=30,
        )
        self.assertEqual(proc.returncode, 0, msg=proc.stderr)
        self.assertIn("推演报告", proc.stdout)
        self.assertIn("重复行", proc.stdout)

    def test_module_entrypoint_json_subprocess(self):
        proc = subprocess.run(
            [sys.executable, "-m", "partition_fsm.cli",
             example_path("constraint_failure.json"), "--json"],
            cwd=str(REPO_ROOT),
            capture_output=True,
            text=True,
            timeout=30,
        )
        self.assertEqual(proc.returncode, 0, msg=proc.stderr)
        payload = json.loads(proc.stdout)
        self.assertEqual(payload["summary"]["incident_counts"],
                         {"constraint_failed": 1})


if __name__ == "__main__":
    unittest.main()
