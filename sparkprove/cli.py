import argparse
import sys
from pathlib import Path

from sparkprove import diagnose, eventlog, prove

LOGS = Path(__file__).parent.parent / "results" / "eventlogs"


def fix(job):
    """Diagnose one job, try the fix and print every run. Returns the verdict."""
    finding = prove.look(job)
    print(diagnose.report(finding))
    if finding is None:
        return "no problem found"
    old = prove.old_settings(job)
    if all(old.get(k) == v for k, v in finding.change.items()):  # nothing to change, or already set
        return "no allowed fix left"
    proof = prove.prove(job, old, finding.change)
    for r in proof.runs:
        print(f"  pair {r.pair or 'warm-up'}: {r.version} {r.ms} ms {r.status}")
    print(f"{proof.verdict}: {proof.reason}", flush=True)
    return proof.verdict


def fix_all(jobs):
    """One job's error does not hide the verdicts of the others, but it does fail the command."""
    verdicts = {}
    for job in jobs:
        print(f"== {job}", flush=True)
        try:
            verdicts[job] = fix(job)
        except (eventlog.LogError, OSError, RuntimeError, ValueError) as e:
            verdicts[job] = f"error: {e}"
    print("== verdicts")
    for job, verdict in verdicts.items():
        print(f"{job:20} {verdict}")
    return any(v.startswith("error") for v in verdicts.values())


def main(argv=None):
    parser = argparse.ArgumentParser(prog="sparkprove")
    commands = parser.add_subparsers(dest="command", required=True)
    one = commands.add_parser("diagnose", help="name the problem in an event log")
    one.add_argument("log", help="an event log (file or rolled folder), or the name of a sample job")
    many = commands.add_parser("fix", help="diagnose jobs, try the fix and prove it")
    many.add_argument("jobs", nargs="+", metavar="job")
    args = parser.parse_args(argv)
    if args.command == "fix":
        sys.exit(fix_all(args.jobs))
    try:
        path = Path(args.log)
        if not path.exists():  # a sample job's name: take its newest log
            path = eventlog.latest(LOGS / args.log)
        print(diagnose.report(diagnose.diagnose(path)))
    except (eventlog.LogError, OSError) as e:
        sys.exit(f"error: {e}")


if __name__ == "__main__":
    main()
