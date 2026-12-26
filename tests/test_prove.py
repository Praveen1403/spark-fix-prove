import contextlib
import io
import json
import subprocess
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from sparkprove import eventlog, prove

OLD = {prove.diagnose.PARTITIONS: "4"}
CHANGE = {prove.diagnose.PARTITIONS: "2"}


def runs(old=(1000,) * 5, new=(500,) * 5, **changes):
    """Eleven clean runs; changes: run_<number>={field: value}."""
    made = []
    for number, (pair, position, version) in enumerate(prove.order()):
        ms = 5000 if pair == 0 else (old if version == "old" else new)[pair - 1]
        run = prove.Run(number, pair, position, version, {}, "ok", ms, ms + 1, None, "")
        made.append(run._replace(**changes.get(f"run_{number}", {})))
    return made


def verdict(*args, **kwargs):
    return prove.decide(runs(*args, **kwargs))[0]


class Rules(unittest.TestCase):
    def test_order(self):
        self.assertEqual([v for _, _, v in prove.order()],
                         ["old", "old", "new", "new", "old", "old", "new", "new", "old", "old", "new"])

    def test_ten_percent_boundary(self):
        self.assertEqual(verdict(new=(900,) * 5), "kept")
        self.assertEqual(verdict(new=(901,) * 5), "rejected")
        # medians, not means: one wild time changes nothing
        self.assertEqual(verdict(new=(900, 900, 900, 900, 99_000)), "kept")
        self.assertEqual(verdict(new=(901, 901, 901, 901, 1)), "rejected")

    def test_four_of_five_boundary(self):
        self.assertEqual(verdict(new=(500, 500, 500, 500, 1001)), "kept")
        self.assertEqual(verdict(new=(500, 500, 500, 1001, 1001)), "rejected")
        self.assertEqual(verdict(new=(500, 500, 500, 1000, 1000)), "rejected")  # a tie is not a win

    def test_any_different_output_is_rejected(self):
        for number, run in enumerate(runs()):
            if run.version == "new":
                self.assertEqual(verdict(**{f"run_{number}": {"difference": "rows differ"}}), "rejected")

    def test_old_settings_that_disagree_come_first(self):
        for number, run in enumerate(runs()):
            if run.version == "old" and number:
                self.assertEqual(verdict(**{f"run_{number}": {"difference": "rows differ"},
                                            "run_2": {"difference": "rows differ"}}), "cannot_prove")

    def test_a_bad_run_never_leads_to_kept(self):
        for number, run in enumerate(runs()):
            bad = lambda status: verdict(**{f"run_{number}": {"status": status, "ms": None}})
            self.assertEqual(bad("failed"), "cannot_prove" if run.version == "old" else "rejected")
            self.assertEqual(bad("unusable"), "cannot_prove")

    def test_missing_runs_never_lead_to_kept(self):
        for number in range(1, 11):
            self.assertEqual(prove.decide([r for r in runs() if r.number != number])[0], "cannot_prove")
            self.assertEqual(verdict(**{f"run_{number}": {"difference": None}}), "cannot_prove")
        self.assertEqual(prove.decide([])[0], "cannot_prove")


class Settings(unittest.TestCase):
    def check(self, env, sql_jobs, others=()):
        return prove.wrong_settings(eventlog.Run(4, [], 1, env, sql_jobs), OLD, list(others))

    def test_settings_must_have_applied(self):
        other = {prove.diagnose.PARTITIONS: "200"}
        self.assertIsNone(self.check(OLD, [OLD, OLD]))
        self.assertIn("was 200", self.check(other, [OLD]))
        self.assertIn("was None", self.check({}, [OLD]))
        self.assertIn("job itself", self.check(OLD, [OLD, other]))
        self.assertIn("job itself", self.check(OLD, [{}]))
        self.assertIn("no SQL query", self.check(OLD, []))
        self.assertIn("was false", self.check({**OLD, prove.diagnose.AQE: "false"}, [OLD]))
        self.assertIsNone(self.check({**OLD, "spark.app.id": "2"}, [OLD], [{}]))
        self.assertIn("spark.x", self.check({**OLD, "spark.x": "2"}, [OLD], [{"spark.x": "1"}]))

    def test_passwords(self):
        wanted = {**OLD, "spark.my.password": "hunter2"}
        check = lambda seen: prove.wrong_settings(
            eventlog.Run(4, [], 1, {**OLD, "spark.my.password": seen}, [OLD]), wanted, [])
        self.assertIsNone(check(prove.REDACTED))
        self.assertIn("did not apply", check("other"))
        self.assertNotIn("hunter2", check("other"))


class Measure(unittest.TestCase):
    """measure() and compare() with only the container replaced."""

    def go(self, code=0, success=0, logs=1, log=None, wall=9.0):
        folder = tempfile.TemporaryDirectory(dir=prove.ROOT)
        self.addCleanup(folder.cleanup)
        for n in range(logs):
            (Path(folder.name) / f"log{n}").touch()

        def inside(*command, env=()):
            if command[0] == "test":
                return subprocess.CompletedProcess(command, success, "", "")
            return subprocess.CompletedProcess(command, code, "cannot connect jdbc:x?password=hunter2", "")

        shown = io.StringIO()
        with mock.patch.object(prove, "inside", inside), contextlib.redirect_stderr(shown), \
                mock.patch.object(prove.time, "monotonic", side_effect=[0.0, wall]), \
                mock.patch.object(prove.eventlog, "read", return_value=log or eventlog.Run(4, [], 5000, OLD, [OLD])):
            result = prove.measure("p1_skew_join", OLD, "/tmp/x", Path(folder.name), [])
        self.shown = shown.getvalue()
        return result

    def test_a_good_run(self):
        self.assertEqual(self.go(), ("ok", 5000, 9000, None))

    def test_a_failed_job_shows_its_error_but_does_not_record_it(self):
        status, _, _, error = self.go(code=1)
        self.assertEqual(status, "failed")
        self.assertIn("exit code 1", error)
        self.assertNotIn("hunter2", error)
        self.assertIn("hunter2", self.shown)

    def test_runs_that_do_not_count(self):
        self.assertEqual(self.go(success=1)[0], "failed")  # no _SUCCESS file
        self.assertEqual(self.go(logs=0)[0], "unusable")
        self.assertEqual(self.go(logs=2)[0], "unusable")
        self.assertEqual(self.go(wall=4.9)[0], "unusable")  # shorter than the application says
        self.assertEqual(self.go(log=eventlog.Run(4, [], None, OLD, [OLD]))[0], "unusable")
        self.assertEqual(self.go(log=eventlog.Run(4, [], 5000, {}, [OLD]))[0], "unusable")  # setting did not apply

    def test_compare(self):
        made = [r._replace(difference=None) for r in runs()][:3]
        answer = {"rows": 7, "differences": {"/f/1-old": None, "/f/2-new": "rows differ"}}
        done = subprocess.CompletedProcess((), 0, "noise\n" + json.dumps(answer), "")
        with mock.patch.object(prove, "inside", return_value=done) as inside:
            made, rows = prove.compare(made, "/f")
        self.assertEqual(inside.call_args.args[-3:], ("/f/0-old", "/f/1-old", "/f/2-new"))
        self.assertEqual(([r.difference for r in made], rows), (["", "", "rows differ"], 7))
        with mock.patch.object(prove, "inside", return_value=subprocess.CompletedProcess((), 1, "", "bad")), \
                self.assertRaises(prove.CannotCompare):
            prove.compare(runs(run_1={"difference": None}), "/f")


class Loop(unittest.TestCase):
    """prove() with Spark and Docker replaced."""

    def go(self, measured, compared=None):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.record = Path(folder.name) / "runs.jsonl"
        self.commands = []

        def inside(*command, env=()):
            self.commands.append(command)
            return subprocess.CompletedProcess(command, 0, "/tmp/sparkprove.abcdefghij\n", "")

        same = lambda made, folder: ([r._replace(difference="") for r in made], 1)
        with mock.patch.object(prove, "inside", inside), mock.patch.object(prove, "measure", side_effect=measured), \
                mock.patch.object(prove, "compare", compared or same):
            return prove.prove("p1_skew_join", OLD, CHANGE, self.record)

    def rows(self, kind):
        return [r for r in map(json.loads, self.record.read_text().splitlines()) if r["kind"] == kind]

    def test_every_run_is_recorded(self):
        seen = []

        def measured(job, settings, out, logs, others):
            seen.append(out)
            return "ok", 1000 if settings == OLD else 500, 2000, None

        proof = self.go(measured)
        self.assertEqual((proof.verdict, proof.wins), ("kept", 5))
        self.assertEqual(len(set(seen)), 11)  # a temporary output each
        self.assertEqual([r["number"] for r in self.rows("run")], list(range(11)))
        self.assertEqual({r["settings"][prove.diagnose.PARTITIONS] for r in self.rows("run")
                          if r["version"] == "new"}, {"2"})
        self.assertEqual(self.rows("verdict")[0]["verdict"], "kept")
        self.assertEqual(self.commands[-1], ("rm", "-rf", "--", "/tmp/sparkprove.abcdefghij"))

    def test_failed_old_run_stops_and_is_recorded(self):
        proof = self.go([("ok", 1, 2, None), ("failed", None, 2, "boom")])
        self.assertEqual(proof.verdict, "cannot_prove")
        self.assertEqual([r["error"] for r in self.rows("run")], [None, "boom"])

    def test_interrupt_is_recorded_and_cleaned_up(self):
        with self.assertRaises(KeyboardInterrupt):
            self.go([("ok", 1, 2, None), KeyboardInterrupt()])
        self.assertEqual([r["error"] for r in self.rows("run")], [None, "interrupted"])
        self.assertEqual(self.rows("verdict")[0]["verdict"], "cannot_prove")
        self.assertEqual(self.commands[-1][0], "rm")

    def test_outputs_that_cannot_be_compared(self):
        proof = self.go(lambda *a: ("ok", 1, 2, None), mock.Mock(side_effect=prove.CannotCompare("map column")))
        self.assertEqual((proof.verdict, proof.reason), ("cannot_prove", "map column"))

    def test_bad_requests(self):
        for job, change in (("nope", CHANGE), ("p1_skew_join", {}), ("p1_skew_join", OLD),
                            ("p1_skew_join", {"spark.driver.memory": "9g"})):
            with self.assertRaises(ValueError):
                prove.prove(job, OLD, change)

    def test_old_settings_file(self):
        self.assertEqual(prove.old_settings("p3_many_partitions"),
                         {prove.diagnose.PARTITIONS: "5000", prove.diagnose.COALESCE: "false"})
        self.assertEqual(prove.old_settings("healthy_join"), {})


if __name__ == "__main__":
    unittest.main()
