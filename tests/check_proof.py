"""Changed rows, clocks and crashes are never kept: real Spark runs of tests/jobs/probe.py. Needs `make up`."""
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

ROOT = Path(__file__).parent.parent
sys.path.insert(0, str(ROOT))
from sparkprove import prove  # noqa: E402
from sparkprove.diagnose import PARTITIONS  # noqa: E402

EXPECTED = {  # mode: (verdict, words in the reason)
    "clean": ("kept", "same rows"),  # without this one, a tool that never keeps anything would pass
    "one_changed_row": ("rejected", "run 7: rows differ"),
    "one_duplicate_row": ("rejected", "0 only in the first output, 1 only in this one"),
    "clock": ("cannot_prove", "not repeatable"),
    "crash": ("rejected", "probe: crash on purpose"),
    "override": ("cannot_prove", "the job itself set"),
}


def check(mode):
    verdict, words = EXPECTED[mode]
    start = time.monotonic()
    proof = prove.prove("tests/jobs/probe", {PARTITIONS: "3", "spark.probe.mode": mode}, {PARTITIONS: "2"},
                        ROOT / "results" / "test-runs.jsonl")
    good = proof.verdict == verdict and words in proof.reason
    print("PASS" if good else "FAIL", mode, f"{time.monotonic() - start:.0f}s", proof.verdict, "-", proof.reason,
          "\n    app ms:", [(r.version, r.ms) for r in proof.runs], flush=True)
    return good


# two at a time: the container has 4 GB, and the probe's 3 second wait is far more than they disturb each other
with ThreadPoolExecutor(2) as pool:
    failed = [mode for mode, good in zip(EXPECTED, pool.map(check, EXPECTED)) if not good]
left = prove.inside("sh", "-c", "ls -d /tmp/sparkprove.* 2>/dev/null").stdout
assert not failed and not left, f"wrong: {failed}, left behind: {left}"
