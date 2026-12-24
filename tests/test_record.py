"""Every verdict in results/runs.jsonl must follow from the raw runs recorded next to it."""
import json
import unittest

from sparkprove import prove


class Record(unittest.TestCase):
    def test_verdicts_follow_from_the_runs(self):
        rows = [json.loads(line) for line in prove.RECORD.read_text().splitlines()]
        verdicts = [r for r in rows if r["kind"] == "verdict"]
        self.assertTrue(verdicts)
        for v in verdicts:
            if v["reason"].startswith(("the proof stopped", "the outputs could not be compared")):
                continue  # not decided from the runs
            runs = [prove.Run(**{k: r[k] for k in prove.Run._fields if k != "difference"},
                              difference=v["differences"][str(r["number"])])
                    for r in rows if r["kind"] == "run" and r["proof"] == v["proof"]]
            with self.subTest(v["proof"]):
                self.assertEqual(prove.decide(runs), (v["verdict"], v["reason"]))


if __name__ == "__main__":
    unittest.main()
