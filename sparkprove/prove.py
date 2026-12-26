"""Run a job with old and new settings in turn, compare rows and times, and give a verdict.

Time is Spark application time: from the start to the end of the application in its own event log.
Wall time also holds Docker and JVM start-up, which no setting can change and which would hide a gain;
it is recorded too, but it does not decide.
"""
import json
import re
import subprocess
import sys
import time
import uuid
from collections import namedtuple
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from statistics import median

from sparkprove import diagnose, eventlog

ROOT = Path(__file__).parent.parent
RECORD = ROOT / "results" / "runs.jsonl"
LOGS = ROOT / "results" / "eventlogs" / "_proofs"
ALLOWED = (diagnose.AQE, diagnose.SKEW_JOIN, diagnose.BROADCAST, diagnose.PARTITIONS, diagnose.COALESCE)
PAIRS, WINS = 5, 4  # the 10% limit is in decide()
TIMEOUT_S = 3600
# these differ between any two runs; every other setting must not, or the fix is not the only cause
PER_RUN = {"spark.app.id", "spark.app.startTime", "spark.app.submitTime", "spark.driver.port",
           "spark.driver.host", "spark.eventLog.dir"}
REDACTED = "*********(redacted)"  # what Spark logs instead of a password

# version: "old" or "new". pair: 0 is the warm-up. position: 1 or 2 in its pair.
# status: "ok", "failed" (the job's fault) or "unusable" (ran, but the measurement can't be trusted)
# difference: None until compared with the warm-up's output, "" if the same, else what differs
Run = namedtuple("Run", "number pair position version settings status ms wall_ms error difference",
                 defaults=(None,))
Proof = namedtuple("Proof", "verdict reason id old_ms new_ms wins rows runs")


class CannotCompare(Exception):
    """The outputs can't be compared exactly."""


def old_settings(job):
    """The settings in the job's .conf file."""
    lines = (line.strip() for line in job_file(job, ".conf").read_text().splitlines())
    return dict(re.split(r"\s*[=\s]\s*", line, maxsplit=1) for line in lines if line and line[0] != "#")


def job_file(job, suffix):
    return ROOT / (f"{job}{suffix}" if "/" in job else f"jobs/{job}{suffix}")


def inside(*command, env=()):
    """Run a command in the Spark container."""
    flags = [part for pair in env for part in ("-e", pair)]
    return subprocess.run(["docker", "compose", "exec", "-T", *flags, "spark", *command],
                          cwd=ROOT, capture_output=True, text=True, errors="replace")


def tail(done):
    # Spark sends a Python job's own errors to stdout. Its log lines and indented stack traces only hide the cause
    lines = [line for line in (done.stderr + done.stdout).splitlines()
             if line[:1].strip() and " INFO " not in line and " WARN " not in line]
    return f"exit code {done.returncode}: {chr(10).join(lines)[-500:]}"


def wrong_settings(log, settings, others):
    """What shows that a run did not use exactly these settings, or None."""
    for key in sorted({*settings, *ALLOWED}):  # a setting nobody asked for is wrong too
        seen, wanted = log.env.get(key), settings.get(key)
        if seen != wanted and (seen != REDACTED or key in ALLOWED):
            # other values may be secret, and this text is recorded
            return f"{key} was {seen}, not {wanted}" if key in ALLOWED else f"{key} did not apply as given"
    if not log.sql_jobs:
        return "no SQL query ran, so the settings had nothing to act on"
    for key in set(ALLOWED) & set(settings):  # the job's own code can still change these per query
        for conf in log.sql_jobs:
            if conf.get(key) != settings[key]:
                return f"the job itself set {key} to {conf.get(key)}, not {settings[key]}"
    rest = {k: v for k, v in log.env.items() if k not in PER_RUN and k not in ALLOWED}
    if others and rest != others[0]:
        return f"other settings changed between runs: {sorted(k for k, _ in rest.items() ^ others[0].items())}"
    others.append(rest)
    return None


def measure(job, settings, out, logs, others):
    """One run: (status, application ms, wall ms, error)."""
    confs = [part for k, v in settings.items() for part in ("--conf", f"{k}={v}")]
    start = time.monotonic()
    done = inside("timeout", "-k", "10", str(TIMEOUT_S), "./run.sh", job, out, *confs,
                  env=[f"EVENTLOG_DIR=/work/{logs.relative_to(ROOT)}"])
    wall = round((time.monotonic() - start) * 1000)
    if done.returncode:
        # a job's own error text can hold passwords, and the record is tracked by git: show it, don't keep it
        print(f"{job} failed, {tail(done)}", file=sys.stderr)
        return "failed", None, wall, f"exit code {done.returncode}; its error was shown but not recorded"
    if inside("test", "-f", f"{out}/_SUCCESS").returncode:
        return "failed", None, wall, "no _SUCCESS file in the output, so it may be partial"
    found = [p for p in logs.glob("*") if not p.name.startswith(".")]
    if len(found) != 1:
        return "unusable", None, wall, f"expected one event log, found {len(found)}"
    try:
        log = eventlog.read(found[0])
    except (eventlog.LogError, OSError) as e:
        return "unusable", None, wall, str(e)
    if error := wrong_settings(log, settings, others):
        return "unusable", log.ms, wall, error
    if log.ms is None or not 0 < log.ms <= wall:
        return "unusable", log.ms, wall, "the application time does not fit in the wall time"
    return "ok", log.ms, wall, None


def compare(runs, folder):
    """Fill in `difference` for finished runs that lack it. Returns (runs, rows in the output)."""
    todo = [r for r in runs if r.number and r.status == "ok" and r.difference is None]
    paths = [output(folder, r) for r in (runs[0], *todo)]
    done = inside("/opt/spark/bin/spark-submit", "--master", "local[4]", "--driver-memory", "2g",
                  "--conf", "spark.ui.enabled=false", "/work/sparkprove/compare.py", *paths)
    if done.returncode:
        raise CannotCompare(f"the outputs could not be compared, {tail(done)}")
    answer = json.loads(done.stdout.strip().splitlines()[-1])
    seen = {0: ""} | {r.number: answer["differences"][output(folder, r)] or "" for r in todo}
    return [r._replace(difference=seen.get(r.number, r.difference)) for r in runs], answer["rows"]


def output(folder, run):
    return f"{folder}/{run.number}-{run.version}"


def unprovable(runs):
    """Why no verdict on the fix is possible, or None. Later runs can't change this."""
    for r in runs:
        if r.status == "unusable":
            return f"run {r.number} ({r.version}) can't be used: {r.error}"
        if r.version == "old" and r.status != "ok":
            return f"run {r.number} failed with the old settings: {r.error}"
        if r.version == "old" and r.difference:
            return f"not repeatable: run {r.number} used the old settings again, but {r.difference}"
    return None


def numbers(runs):
    """(old median ms, new median ms, pairs the new settings won), or None unless all pairs are complete."""
    times = {(r.pair, r.version): r.ms for r in runs if r.pair and r.status == "ok"}
    pairs = range(1, PAIRS + 1)
    if set(times) != {(p, v) for p in pairs for v in ("old", "new")}:
        return None
    return (median(times[p, "old"] for p in pairs), median(times[p, "new"] for p in pairs),
            sum(times[p, "new"] < times[p, "old"] for p in pairs))


def decide(runs):
    """The three rules in README.md: (verdict, reason)."""
    if reason := unprovable(runs):
        return "cannot_prove", reason
    for r in runs:
        if r.status != "ok":
            return "rejected", f"run {r.number} failed with the new settings: {r.error}"
        if r.difference:
            return "rejected", f"different output in run {r.number}: {r.difference}"
    result = numbers(runs)
    if result is None or any(r.difference is None for r in runs):
        return "cannot_prove", "not every pair was run and compared"
    old, new, wins = result
    if 10 * new > 9 * old:  # whole milliseconds, so exactly 10% is not lost to rounding
        return "rejected", f"not 10% faster: median {old} ms before, {new} ms after"
    if wins < WINS:
        return "rejected", f"not reliably faster: won {wins} of {PAIRS} pairs"
    return "kept", f"same rows, median {old} ms before, {new} ms after, won {wins} of {PAIRS} pairs"


def order():
    """(pair, position, version) of every run: one warm-up, then pairs that switch which goes first."""
    yield 0, 1, "old"
    for pair in range(1, PAIRS + 1):
        for position, version in enumerate(("old", "new") if pair % 2 else ("new", "old"), 1):
            yield pair, position, version


def check_request(job, old, change):
    for suffix in (".py", ".conf"):
        if not job_file(job, suffix).is_file():
            raise ValueError(f"no such job: {job_file(job, suffix)}")
    if not change or not set(change) <= set(ALLOWED):
        raise ValueError(f"a change must use the allowed settings only, not {sorted(change)}")
    if all(old.get(k) == v for k, v in change.items()):
        raise ValueError("the change is the same as the old settings")


def new_id(job):
    return f"{Path(job).name}-{datetime.now():%Y%m%dT%H%M%S}-{uuid.uuid4().hex[:6]}"


def save(record, kind, proof, job, **values):
    record.parent.mkdir(parents=True, exist_ok=True)
    if "settings" in values:  # a .conf can hold passwords under any name, and the record is tracked by git
        values["settings"] = {k: v if k in ALLOWED else "(not recorded)" for k, v in values["settings"].items()}
    row = {"kind": kind, "proof": proof, "job": job, "at": datetime.now(timezone.utc).isoformat(), **values}
    with record.open("a") as f:
        f.write(json.dumps(row) + "\n")


@contextmanager
def scratch():
    """A temporary folder in the container, removed afterwards."""
    made = inside("mktemp", "-d", "/tmp/sparkprove.XXXXXXXXXX")
    folder = made.stdout.strip()
    if made.returncode or not re.fullmatch(r"/tmp/sparkprove\.\w{10}", folder):
        raise RuntimeError(f"no temporary folder in the container (is it up?), {tail(made)}")
    try:
        yield folder
    finally:
        # Ctrl-C stops only the docker command, not the job in the container; its command line names the folder
        inside("pkill", "-KILL", "-f", "--", folder)
        gone = inside("rm", "-rf", "--", folder)
        if gone.returncode:
            print(f"warning: {folder} is still in the container, {tail(gone)}", file=sys.stderr)


def look(job, record=RECORD):
    """Run the job once with its old settings and diagnose that run. Returns a Finding or None.

    A fresh run, because the newest saved log may come from a run with other settings.
    """
    old, look_id = old_settings(job), new_id(job)
    logs = LOGS / look_id
    status, ms, wall, error, finding = "unusable", None, None, "interrupted", None
    try:
        with scratch() as folder:
            status, ms, wall, error = measure(job, old, f"{folder}/look", logs, [])
        if status == "ok":
            error = "not diagnosed"
            finding = diagnose.diagnose(eventlog.latest(logs))
            error = None
    finally:  # an interrupted run is recorded too
        save(record, "diagnosis", look_id, job, settings=old, status=status, ms=ms, wall_ms=wall, error=error,
             finding=finding and finding._asdict())
    if status != "ok":
        raise RuntimeError(f"{job} can't be diagnosed: {error}")
    return finding


def prove(job, old, change, record=RECORD):
    """Is `change` ({setting: value}) worth keeping for `job`, which now runs with `old`? Returns a Proof."""
    check_request(job, old, change)
    proof = new_id(job)
    runs, rows, others = [], None, []

    def finish(verdict, reason):
        old_ms, new_ms, wins = numbers(runs) or (None, None, None)
        save(record, "verdict", proof, job, verdict=verdict, reason=reason, change=change, old_ms=old_ms,
             new_ms=new_ms, wins=wins, rows=rows, timer="spark application time",
             differences={r.number: r.difference for r in runs})
        return Proof(verdict, reason, proof, old_ms, new_ms, wins, rows, runs)

    with scratch() as folder:
        try:
            for number, (pair, position, version) in enumerate(order()):
                settings = old if version == "old" else {**old, **change}
                run = Run(number, pair, position, version, settings, "unusable", None, None, "interrupted")
                try:
                    status, ms, wall, error = measure(job, settings, output(folder, run),
                                                      LOGS / proof / f"{number}-{version}", others)
                    run = run._replace(status=status, ms=ms, wall_ms=wall, error=error)
                finally:  # an interrupted run is recorded too
                    runs.append(run)
                    save(record, "run", proof, job, **{k: v for k, v in run._asdict().items() if k != "difference"})
                # compare between pairs, never inside one; the first time as early as two old outputs exist
                if not unprovable(runs) and (pair, position) in ((1, 2), (PAIRS, 2)):
                    runs, rows = compare(runs, folder)
                if unprovable(runs):
                    break
            return finish(*decide(runs))
        except CannotCompare as e:
            return finish("cannot_prove", str(e))
        except BaseException as e:
            finish("cannot_prove", f"the proof stopped: {e!r}")
            raise
