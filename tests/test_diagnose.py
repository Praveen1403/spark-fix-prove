import json
import shutil
import tempfile
import unittest
from pathlib import Path
from unittest import mock

import zstandard

from sparkprove import diagnose, eventlog

FIXTURES = Path(__file__).parent / "fixtures"
EXPECTED = {"p1_skew_join": "P1", "p2_no_broadcast": "P2", "p3_many_partitions": "P3",
            "p4_few_partitions": "P4", "healthy_rollup": None, "healthy_join": None,
            "stubborn_skew": "P1"}  # it is skewed; that the fix doesn't help is for `fix` to show


def lines(job):
    return (FIXTURES / f"{job}.jsonl").read_text().splitlines()


def is_task(line):
    return '"SparkListenerTaskEnd"' in line


class Logs(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.tmp = Path(folder.name)

    def write(self, rows, name="log"):
        path = self.tmp / name
        path.write_text("".join(row + "\n" for row in rows))
        return path

    def test_every_sample_job(self):
        for job, problem in EXPECTED.items():
            with self.subTest(job):
                found = diagnose.diagnose(FIXTURES / f"{job}.jsonl")
                self.assertEqual(found and found.problem, problem)

    def test_the_name_of_a_log_does_not_matter(self):
        for number, job in enumerate(EXPECTED):
            with self.subTest(job):
                # a misleading name: every log is renamed after a different job
                other = list(EXPECTED)[(number + 1) % len(EXPECTED)]
                folder = self.tmp / str(number) / other
                folder.mkdir(parents=True)
                copy = shutil.copy(FIXTURES / f"{job}.jsonl", folder / f"app-{other}")
                self.assertEqual(diagnose.diagnose(copy), diagnose.diagnose(FIXTURES / f"{job}.jsonl"))
                self.assertFalse(any(name in "\n".join(lines(job)) for name in EXPECTED))

    def test_suggested_changes(self):
        change = lambda job: diagnose.diagnose(FIXTURES / f"{job}.jsonl").change
        self.assertEqual(change("p1_skew_join"), {diagnose.AQE: "true", diagnose.SKEW_JOIN: "true"})
        self.assertEqual(change("p2_no_broadcast"), {diagnose.BROADCAST: "10485760"})
        self.assertEqual(change("p3_many_partitions"), {diagnose.COALESCE: "true"})
        self.assertEqual(change("p4_few_partitions"), {diagnose.PARTITIONS: "20"})

    def test_rolled_log_is_read_in_order(self):
        rows = lines("p1_skew_join")
        folder = self.tmp / "eventlog_v2_app"
        folder.mkdir()
        # ten parts, so that sorting by name instead of number would break the order
        step = len(rows) // 10 + 1
        for n in range(10):
            (folder / f"events_{n + 1}_app").write_text("".join(r + "\n" for r in rows[n * step:][:step]))
        (folder / "appstatus_app").touch()
        self.assertEqual(diagnose.diagnose(folder).problem, "P1")

    def test_rolled_log_with_a_missing_part_is_refused(self):
        rows = lines("p1_skew_join")
        for missing in (1, 2):
            folder = self.tmp / f"missing_{missing}"
            folder.mkdir()
            for n in {1, 2, 3} - {missing}:
                (folder / f"events_{n}_app").write_text("".join(r + "\n" for r in rows[(n - 1) * 20:][:20 if n < 3 else None]))
            self.assertRefused(folder, "part is missing")

    def test_spark_before_3_2_is_refused(self):  # adaptive execution was off by default
        start = '{"Event":"SparkListenerLogStart","Spark Version":"%s"}'
        rows = lines("p2_no_broadcast")
        for version in ("2.4.8", "3.1.2"):
            self.assertRefused(self.write([start % version] + rows), "3.2")
        for version in ("3.2.0", "3.10.1", "4.3.0", "4.4.0-SNAPSHOT"):
            self.assertEqual(diagnose.diagnose(self.write([start % version] + rows)).problem, "P2")

    def test_a_replaced_executor_does_not_add_cores(self):
        rows = [r for r in lines("p2_no_broadcast") if "SparkListenerExecutorAdded" not in r]
        add = '{"Event":"SparkListenerExecutorAdded","Executor ID":"%s","Executor Info":{"Total Cores":4}}'
        gone = '{"Event":"SparkListenerExecutorRemoved","Executor ID":"%s"}'
        cores = lambda first, last=(): eventlog.read(self.write([*first, *rows[:-1], *last, rows[-1]])).cores
        self.assertEqual(cores([add % 1, add % 2]), 8)
        self.assertEqual(cores([add % 1, gone % 1, add % 2]), 4)
        self.assertEqual(cores([add % 1, add % 2], [gone % 1, gone % 2]), 8)  # a cluster shutting down

    def assertRefused(self, path, words):
        with self.assertRaisesRegex(eventlog.LogError, words):
            eventlog.read(path)

    def test_refusals(self):
        rows = lines("p2_no_broadcast")
        self.assertRefused(self.write(rows, "app.zstd"), "not a plain-text or zstd")
        self.assertRefused(self.write(rows, "app.lz4.inprogress"), "only zstd")
        self.assertRefused(self.write(rows[:-1]), "incomplete")
        self.assertRefused(self.write(rows[:8] + [rows[8][:40]]), "cut off")
        self.assertRefused(self.write(rows[:3] + ["junk"] + rows[3:]), "not a Spark event log")
        self.assertRefused(self.write(['{"Event":"SparkListenerTaskEnd"}']), "unexpected event layout")
        self.assertRefused(self.write([]), "incomplete")
        self.assertRefused(self.write([r.replace("JobSucceeded", "JobFailed") for r in rows]), "failed")
        self.assertRefused(self.tmp / "missing", "no such")
        (self.tmp / "binary").write_bytes(b"\x28\xb5\x2f\xfd\x00")
        self.assertRefused(self.tmp / "binary", "not a plain-text")

    def test_log_compressed_by_spark(self):
        # a rolled folder written with Spark's own defaults: compress=true, codec unset
        folder = FIXTURES / "spark_default_log"
        self.assertTrue(all(p.name.endswith(".zstd") for p in eventlog.files(folder)))
        run = eventlog.read(folder)
        self.assertGreater(run.ms, 0)
        self.assertEqual(run.env["spark.sql.autoBroadcastJoinThreshold"], "-1")
        self.assertEqual(diagnose.judge(run).problem, "P2")
        # cut short: the end is missing, so it must be refused
        part = eventlog.files(folder)[-1]
        cut = self.tmp / part.name
        cut.write_bytes(part.read_bytes()[:-3000])
        self.assertRefused(cut, "incomplete|not a plain-text or zstd")

    def test_size_limit_counts_unpacked_bytes(self):
        bomb = self.tmp / "app.zstd"
        bomb.write_bytes(zstandard.compress(b'{"Event":"x"}\n' * 100_000))
        self.assertLess(bomb.stat().st_size, 10_000)
        with mock.patch.object(eventlog, "MAX_BYTES", 1_000_000):
            self.assertRefused(bomb, "too large")
        bomb.write_bytes(zstandard.compress(b"x" * 1_000_000))  # one endless line
        with mock.patch.object(eventlog, "MAX_LINE", 100_000):
            self.assertRefused(bomb, "too large")

    def test_failed_retried_and_speculative_tasks_count_once(self):
        rows = lines("p2_no_broadcast")
        task = json.loads(next(r for r in rows if is_task(r)))
        failed = {**task, "Task End Reason": {"Reason": "ExceptionFailure"}}
        del failed["Task Metrics"]
        extra = [json.dumps(failed)] + [json.dumps(task)] * 3
        clean, noisy = eventlog.read(self.write(rows)), eventlog.read(self.write(extra + rows, "noisy"))
        self.assertEqual(noisy, clean)


class Rules(unittest.TestCase):
    def finding(self, join, conf):
        task = eventlog.Task(ms=10, read=1, spill=0, written=0)
        return diagnose.judge(eventlog.Run(4, [eventlog.Stage(0, conf, [task], [join])]))

    def test_outer_join_cannot_broadcast_the_side_it_keeps(self):
        small, big = 1000, 10**9
        self.assertIsNone(self.finding(eventlog.Join("LeftOuter", small, big), {}))
        self.assertEqual(self.finding(eventlog.Join("LeftOuter", big, small), {}).problem, "P2")
        self.assertIsNone(self.finding(eventlog.Join("FullOuter", small, small), {}))

    def test_sizes(self):
        for text, wanted in (("-1", -1), ("10485760", 10 * diagnose.MB), ("10MB", 10 * diagnose.MB),
                             ("1p", 1024 ** 5), ("1pb", 1024 ** 5)):
            self.assertEqual(diagnose.size(text), wanted)
        with self.assertRaises(eventlog.LogError):
            diagnose.size("10mib")

    def test_broadcast_change_depends_on_what_was_in_force(self):
        join = eventlog.Join("Inner", 10**9, 1000)
        self.assertEqual(self.finding(join, {diagnose.BROADCAST: "-1"}).change,
                         {diagnose.BROADCAST: "10485760"})
        self.assertEqual(self.finding(join, {diagnose.AQE: "false"}).change, {diagnose.AQE: "true"})
        self.assertEqual(self.finding(join, {diagnose.BROADCAST: "10MB"}).change, {})

    def problem(self, tasks, conf=(), joins=()):
        """tasks: (ms, MB read, MB spilled) each"""
        made = [eventlog.Task(ms, int(read * diagnose.MB), int(spill * diagnose.MB), 0) for ms, read, spill in tasks]
        found = diagnose.judge(eventlog.Run(4, [eventlog.Stage(0, dict(conf), made, list(joins))]))
        return found and found.problem

    def test_skew_limits(self):
        join = [eventlog.Join("Inner", 10**9, 10**9)]
        typical = [(100, 50, 0)] * 4
        self.assertEqual(self.problem(typical + [(501, 257, 0)], joins=join), "P1")
        self.assertIsNone(self.problem(typical + [(501, 256, 0)], joins=join))  # not over 256 MB
        self.assertIsNone(self.problem(typical + [(500, 257, 0)], joins=join))  # not over 5 times slower
        self.assertIsNone(self.problem([(100, 52, 0)] * 4 + [(501, 257, 0)], joins=join))  # not over 5 times larger
        self.assertIsNone(self.problem(typical + [(501, 257, 0)]))  # no join
        # a skewed task also spills: skew is named first
        self.assertEqual(self.problem([(100, 65, 1)] * 4 + [(501, 400, 9)], {diagnose.AQE: "false"}, join), "P1")

    def test_too_many_limits(self):
        self.assertEqual(self.problem([(199, 0.9, 0)] * 1000), "P3")
        self.assertIsNone(self.problem([(199, 0.9, 0)] * 999))
        self.assertIsNone(self.problem([(200, 0.9, 0)] * 1000))
        self.assertIsNone(self.problem([(199, 1, 0)] * 1000))

    def test_too_few_limits(self):
        self.assertEqual(self.problem([(900, 200, 1)] * 2), "P4")
        self.assertIsNone(self.problem([(900, 200, 0)] * 2))  # no spill
        self.assertIsNone(self.problem([(900, 64, 1)] * 2))  # small enough already
        # a few full partitions among many empty ones: fewer partitions is not the fix
        self.assertIsNone(self.problem([(900, 70, 1)] * 101 + [(1, 0, 0)] * 99))

    def test_a_problem_without_a_fix_does_not_hide_one_with_a_fix(self):
        task = eventlog.Task(10, 1, 0, 0)
        stuck = eventlog.Stage(0, {}, [task], [eventlog.Join("Inner", 10**9, 1000)])
        spills = eventlog.Stage(1, {}, [eventlog.Task(900, 900 * diagnose.MB, 1, 0)] * 2, [])
        self.assertEqual(diagnose.judge(eventlog.Run(4, [stuck, spills])).problem, "P4")
        self.assertEqual(diagnose.judge(eventlog.Run(4, [stuck])).problem, "P2")


if __name__ == "__main__":
    unittest.main()
