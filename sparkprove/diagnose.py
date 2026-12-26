"""Numbers to one problem, or none. Fixed rules; the input is only what eventlog.read() returns."""
import math
import re
from collections import namedtuple
from statistics import median

from sparkprove import eventlog

MB = 1024 * 1024

# Spark's own definition of a skewed partition (spark.sql.adaptive.skewJoin.*)
SKEW_BYTES = 256 * MB
SKEW_FACTOR = 5
# bytes alone don't prove a straggler: the task must also be this many times slower than the typical one
SKEW_TIME_FACTOR = 5
# Spark's default spark.sql.autoBroadcastJoinThreshold: a side this small is broadcast unless told otherwise
BROADCAST_BYTES = 10 * MB
# five times Spark's default of 200 shuffle partitions, so default settings are never flagged
MANY_TASKS = 1000
# Spark's default coalescePartitions.minPartitionSize: AQE would merge anything smaller
TINY_BYTES = 1 * MB
# Spark's tuning guide: tasks as short as 200 ms are still run efficiently
SHORT_MS = 200
# Spark's default advisoryPartitionSizeInBytes: the partition size it aims for
TARGET_BYTES = 64 * MB

AQE = "spark.sql.adaptive.enabled"
SKEW_JOIN = "spark.sql.adaptive.skewJoin.enabled"
BROADCAST = "spark.sql.autoBroadcastJoinThreshold"
PARTITIONS = "spark.sql.shuffle.partitions"
COALESCE = "spark.sql.adaptive.coalescePartitions.enabled"

NAMES = {"P1": "skewed join", "P2": "small table not broadcast",
         "P3": "far too many shuffle partitions", "P4": "far too few shuffle partitions"}
# problem is "P1".."P4"; change is {setting: value}, empty when no allowed setting is left to change
Finding = namedtuple("Finding", "problem stage evidence change")


def on(conf, key):
    return conf.get(key, "true").strip().lower() == "true"  # all three switches default to true


def size(text):
    """Spark byte size such as -1, 10485760 or 10MB."""
    match = re.fullmatch(r"(-?\d+)\s*([kmgtp]?)b?", text.strip().lower())
    if not match:
        raise eventlog.LogError(f"can't read the size {text!r}")
    number, unit = match.groups()
    return int(number) * 1024 ** " kmgtp".index(unit or " ")


def mb(n):
    return round(n / MB, 3)


def skew(stage, cores):
    if not stage.joins:
        return None
    reads, times = [t.read for t in stage.tasks], [t.ms for t in stage.tasks]
    big, typical = max(reads), median(reads)
    if not (big > SKEW_BYTES and big > SKEW_FACTOR * typical
            and max(times) > SKEW_TIME_FACTOR * median(times)):
        return None
    return Finding("P1", stage.id, {
        "largest_partition_mb": mb(big), "median_partition_mb": mb(typical),
        "slowest_task_ms": max(times), "median_task_ms": median(times),
    }, {key: "true" for key in (AQE, SKEW_JOIN) if not on(stage.conf, key)})


def no_broadcast(stage, cores):
    for join in stage.joins:
        # an outer join can only broadcast the side whose unmatched rows are dropped
        allowed = {"Inner": (join.left, join.right), "Cross": (join.left, join.right),
                   "LeftOuter": (join.right,), "LeftSemi": (join.right,), "LeftAnti": (join.right,),
                   "ExistenceJoin": (join.right,), "RightOuter": (join.left,)}.get(join.type, ())
        small = min((s for s in allowed if s is not None), default=None)
        if small is None or small >= BROADCAST_BYTES:
            continue
        threshold = size(stage.conf.get(BROADCAST, str(BROADCAST_BYTES)))
        if threshold < small:
            change = {BROADCAST: str(BROADCAST_BYTES)}
        else:  # the threshold allows it, so only the runtime size check is missing
            change = {} if on(stage.conf, AQE) else {AQE: "true"}
        return Finding("P2", stage.id, {
            "join_type": join.type, "small_side_mb": mb(small), "threshold_bytes": threshold}, change)
    return None


def wanted_partitions(stage, cores):
    return max(cores, 1, math.ceil(sum(t.read for t in stage.tasks) / TARGET_BYTES))


def too_many(stage, cores):
    if len(stage.tasks) < MANY_TASKS:
        return None
    typical, ms = median(t.read for t in stage.tasks), median(t.ms for t in stage.tasks)
    if not (0 < sum(t.read for t in stage.tasks) and typical < TINY_BYTES and ms < SHORT_MS):
        return None
    if on(stage.conf, AQE) and not on(stage.conf, COALESCE):
        change = {COALESCE: "true"}
    else:
        change = {PARTITIONS: str(wanted_partitions(stage, cores))}
    return Finding("P3", stage.id, {
        "tasks": len(stage.tasks), "median_partition_mb": mb(typical), "median_task_ms": ms}, change)


def too_few(stage, cores):
    spill, typical = sum(t.spill for t in stage.tasks), median(t.read for t in stage.tasks)
    wanted = wanted_partitions(stage, cores)
    if not (spill > 0 and typical > TARGET_BYTES and wanted > len(stage.tasks)):
        return None
    return Finding("P4", stage.id, {
        "tasks": len(stage.tasks), "median_partition_mb": mb(typical), "spill_mb": mb(spill),
    }, {PARTITIONS: str(wanted)})


# order matters: a skewed task also spills, so skew is judged before too few partitions
RULES = (skew, no_broadcast, too_many, too_few)


def judge(run):
    """The first rule that fires, on the slowest stage it fires on; None if the run looks healthy.

    A problem that no allowed setting can fix is only named if there is none that can be fixed.
    """
    stages = sorted(run.stages, key=lambda s: -sum(t.ms for t in s.tasks))
    found = [finding for rule in RULES for stage in stages if (finding := rule(stage, run.cores))]
    return next((f for f in found if f.change), found[0] if found else None)


def diagnose(path):
    return judge(eventlog.read(path))


def report(finding):
    if finding is None:
        return "no problem found"
    lines = [f"{finding.problem}: {NAMES[finding.problem]} (stage {finding.stage})"]
    lines += [f"  {k} = {v}" for k, v in finding.evidence.items()]
    lines += [f"  change: {k}={v}" for k, v in finding.change.items()]
    if not finding.change:
        lines.append("  change: none of the allowed settings is left to change")
    return "\n".join(lines)
