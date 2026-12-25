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


if __name__ == "__main__":
    unittest.main()
