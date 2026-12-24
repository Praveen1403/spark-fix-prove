"""The newest event log of each job shows its problem sign (healthy jobs show none)."""
import sys
from pathlib import Path
from statistics import median

ROOT = Path(__file__).parent.parent
sys.path.insert(0, str(ROOT))
from sparkprove.eventlog import latest, read  # noqa: E402

LOGS = ROOT / "results" / "eventlogs"
MB = 1024 * 1024


def numbers(job):
    run = read(latest(LOGS / job))  # raises if the last Spark job did not succeed
    stages = [s.tasks for s in run.stages]
    # the stage holding the biggest shuffle read is where a skewed join shows
    big = max(stages, key=lambda tasks: max(t.read for t in tasks))
    # shuffle written by the table scans (stages that read no shuffle): the join's two sides
    scans = [sum(t.written for t in tasks) for tasks in stages if not any(t.read for t in tasks)]
    tasks = [t for tasks in stages for t in tasks]
    return {
        "tasks": len(tasks),
        "median_ms": median(t.ms for t in tasks),
        "big_max_ms": max(t.ms for t in big),
        "big_median_ms": median(t.ms for t in big),
        "big_max_mb": round(max(t.read for t in big) / MB, 1),
        "big_median_mb": round(median(t.read for t in big) / MB, 1),
        "spill_mb": round(sum(t.spill for t in tasks) / MB, 1),
        "smallest_side_mb": round(min(w for w in scans if w) / MB, 3),
        "sort_merge": any(s.joins for s in run.stages),
    }


def skewed(n):
    return (n["big_max_mb"] > 256 and n["big_max_mb"] > 5 * n["big_median_mb"]
            and n["big_max_ms"] > 5 * n["big_median_ms"])


SIGNS = {
    "p1_skew_join": lambda n: n["sort_merge"] and skewed(n),
    "p2_no_broadcast": lambda n: n["sort_merge"] and n["smallest_side_mb"] < 10,
    "p3_many_partitions": lambda n: n["tasks"] > 5000 and n["median_ms"] < 100,
    "p4_few_partitions": lambda n: n["spill_mb"] > 0,
    "stubborn_skew": lambda n: n["sort_merge"] and skewed(n),
    "healthy_rollup": lambda n: not skewed(n) and n["spill_mb"] == 0 and n["tasks"] < 1000,
    "healthy_join": lambda n: (not skewed(n) and n["spill_mb"] == 0 and n["tasks"] < 1000
                               and n["smallest_side_mb"] >= 10),
}

failed = []
for job, sign in SIGNS.items():
    n = numbers(job)
    passed = sign(n)
    print("PASS" if passed else "FAIL", job, n)
    if not passed:
        failed.append(job)
assert not failed, f"wrong signs: {failed}"
