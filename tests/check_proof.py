"""Changed rows, clocks and crashes are never kept: real Spark runs of tests/jobs/probe.py. Needs `make up`."""
import sys
import time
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
failed = []
for mode, (verdict, words) in EXPECTED.items():
    start = time.monotonic()
    proof = prove.prove("tests/jobs/probe", {PARTITIONS: "3", "spark.probe.mode": mode}, {PARTITIONS: "2"},
                        ROOT / "results" / "test-runs.jsonl")
    good = proof.verdict == verdict and words in proof.reason
    print("PASS" if good else "FAIL", mode, f"{time.monotonic() - start:.0f}s", proof.verdict, "-", proof.reason)
    print("    app ms:", [(r.version, r.ms) for r in proof.runs], flush=True)
    if not good:
        failed.append(mode)
left = prove.inside("sh", "-c", "ls -d /tmp/sparkprove.* 2>/dev/null").stdout
assert not failed and not left, f"wrong: {failed}, left behind: {left}"
