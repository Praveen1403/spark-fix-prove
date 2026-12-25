import contextlib
import io
import json
import subprocess
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from sparkprove import cli, prove
from sparkprove.diagnose import PARTITIONS, Finding

FINDING = Finding("P4", 1, {"tasks": 2}, {PARTITIONS: "8"})


class Fix(unittest.TestCase):
    def go(self, look, proof=None, jobs=("p4_few_partitions",)):
        out = io.StringIO()
        with mock.patch.object(prove, "look", side_effect=look), \
                mock.patch.object(prove, "prove", return_value=proof) as proved, contextlib.redirect_stdout(out):
            failed = cli.fix_all(jobs)
        return failed, proved, out.getvalue()

    def test_healthy_or_unfixable_jobs_are_not_proved(self):
        for finding, words in ((None, "no problem found"), (FINDING._replace(change={}), "no allowed fix left"),
                               (FINDING._replace(change={PARTITIONS: "2"}), "no allowed fix left")):  # already 2
            failed, proved, out = self.go([finding])
            self.assertFalse(failed)
            proved.assert_not_called()
            self.assertIn(words, out.splitlines()[-1])

    def test_a_finding_is_proved_with_the_jobs_old_settings(self):
        run = prove.Run(1, 1, 1, "old", {}, "ok", 1234, 2000, None, "")
        failed, proved, out = self.go([FINDING], prove.Proof("rejected", "slow", "id", 1, 1, 0, 1, [run]))
        self.assertFalse(failed)
        proved.assert_called_once_with("p4_few_partitions", {PARTITIONS: "2"}, FINDING.change)
        self.assertIn("1234 ms", out)
        self.assertIn("rejected", out.splitlines()[-1])

    def test_one_error_keeps_the_other_verdicts_but_fails(self):
        failed, _, out = self.go([RuntimeError("boom"), None], jobs=("p1_skew_join", "healthy_join"))
        self.assertTrue(failed)
        self.assertIn("error: boom", out)
        self.assertIn("no problem found", out.splitlines()[-1])


class Look(unittest.TestCase):
    def go(self, measured):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.record = Path(folder.name) / "runs.jsonl"
        self.commands = []

        def inside(*command, env=()):
            self.commands.append(command)
            return subprocess.CompletedProcess(command, 0, "/tmp/sparkprove.abcdefghij\n", "")

        with mock.patch.object(prove, "inside", inside), mock.patch.object(prove, "measure", side_effect=[measured]), \
                mock.patch.object(prove.eventlog, "latest"), \
                mock.patch.object(prove.diagnose, "diagnose", return_value=FINDING):
            return prove.look("p4_few_partitions", self.record)

    def test_the_run_is_recorded_and_cleaned_up(self):
        self.assertEqual(self.go(("ok", 5, 9, None)), FINDING)
        row = json.loads(self.record.read_text())
        self.assertEqual((row["kind"], row["ms"], row["finding"]["problem"]), ("diagnosis", 5, "P4"))
        # the job is stopped before its folder goes
        self.assertEqual([c[0] for c in self.commands], ["mktemp", "pkill", "rm"])

    def test_an_interrupted_run_is_recorded_and_stopped(self):
        with self.assertRaises(KeyboardInterrupt):
            self.go(KeyboardInterrupt())
        self.assertEqual(json.loads(self.record.read_text())["error"], "interrupted")
        self.assertEqual([c[0] for c in self.commands], ["mktemp", "pkill", "rm"])

    def test_only_the_five_settings_are_recorded(self):
        secret = {PARTITIONS: "2", "spark.hadoop.fs.azure.account.key.x": "hunter2"}
        with mock.patch.object(prove, "old_settings", return_value=secret):
            self.go(("ok", 5, 9, None))
        self.assertNotIn("hunter2", self.record.read_text())
        self.assertEqual(json.loads(self.record.read_text())["settings"][PARTITIONS], "2")

    def test_a_failed_run_is_an_error_not_a_healthy_job(self):
        with self.assertRaisesRegex(RuntimeError, "boom"):
            self.go(("failed", None, 9, "boom"))
        self.assertEqual(json.loads(self.record.read_text())["error"], "boom")


if __name__ == "__main__":
    unittest.main()
