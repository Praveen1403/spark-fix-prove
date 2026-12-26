"""Event log to a few numbers per stage. Reads only the log's contents."""
import io
import json
from collections import namedtuple
from pathlib import Path

import zstandard

# bytes are per task: shuffle read, spilled to disk, shuffle written
Task = namedtuple("Task", "ms read spill written")
# left / right: in-memory bytes of each side ("data size" of its shuffle), None if the log does not say
Join = namedtuple("Join", "type left right")
Stage = namedtuple("Stage", "id conf tasks joins")
# ms: application start to end. env: settings at the start. sql_jobs: the spark.sql.* settings each SQL job really ran with
Run = namedtuple("Run", "cores stages ms env sql_jobs", defaults=(None, None, None))

ZSTD = (".zstd", ".zst")  # Spark 4's default
CODECS = (".lz4", ".lzf", ".snappy", ".gz")
# a small compressed file can unpack to anything, so stop well above any normal log
MAX_BYTES = 4 * 1024 ** 3
MAX_LINE = 128 * 1024 ** 2
JOIN_TYPES = ("Inner", "Cross", "LeftOuter", "RightOuter", "FullOuter", "LeftSemi", "LeftAnti", "ExistenceJoin")


class LogError(Exception):
    """The log can't be read, or is not complete enough to judge."""


def latest(folder):
    """The newest event log in a folder of logs."""
    logs = [p for p in Path(folder).glob("*") if not p.name.startswith(".")]
    if not logs:
        raise LogError(f"no event log in {folder}")
    return max(logs, key=lambda p: p.stat().st_mtime)


def files(path):
    """A log is one file, or a rolled folder of events_<n>_* files."""
    path = Path(path)
    if path.is_dir():
        parts = [p for p in path.glob("events_*")]
        if not parts:
            raise LogError(f"{path}: not a rolled event log folder (no events_* files)")
    elif path.is_file():
        parts = [path]
    else:
        raise LogError(f"{path}: no such event log")
    for p in parts:
        name = p.name.removesuffix(".inprogress")
        if name.endswith(CODECS):
            raise LogError(f"{p}: only zstd compression (Spark's default) is supported; "
                           "decompress it, or run with spark.eventLog.compress=false")
        if name.endswith(".compact"):
            raise LogError(f"{p}: compacted event logs have dropped events and can't be judged")
    if path.is_dir():
        parts.sort(key=lambda p: int(p.name.split("_")[1]))
        if [int(p.name.split("_")[1]) for p in parts] != list(range(1, len(parts) + 1)):
            raise LogError(f"{path}: the log is incomplete (a part is missing)")
    return parts


def lines(part, left):
    """Lines of one file, unpacked if needed. left: [bytes still allowed for the whole log]"""
    with part.open("rb") as f:
        if part.name.removesuffix(".inprogress").endswith(ZSTD):
            f = io.BufferedReader(zstandard.ZstdDecompressor().stream_reader(f, read_across_frames=True))
        while line := f.readline(MAX_LINE + 1):
            left[0] -= len(line)
            if len(line) > MAX_LINE or left[0] < 0:
                raise LogError(f"{part}: too large to read safely")
            yield line


def events(path):
    bad, left = None, [MAX_BYTES]
    for part in files(path):
        for number, line in enumerate(lines(part, left), 1):
            if bad:  # only the very last line may be cut off
                raise LogError(f"{bad}: not a Spark event log line")
            try:
                event = json.loads(line.decode("utf-8"))
                event["Event"]
            except UnicodeDecodeError:
                raise
            except (ValueError, KeyError, TypeError):
                bad = f"{part}:{number}"
                continue
            yield event
    if bad:
        raise LogError(f"{bad}: the log is incomplete (last line is cut off)")


def walk(node):
    yield node
    for child in node["children"]:
        yield from walk(child)


def side_size_id(node):
    """Accumulator of the "data size" of the shuffle feeding one side of a join."""
    while node["nodeName"] != "Exchange":
        # another join, a union or a reused shuffle: this side's size is not known
        if len(node["children"]) != 1:
            return None
        node = node["children"][0]
    return next((m["accumulatorId"] for m in node["metrics"] if m["name"] == "data size"), None)


def plan_joins(plan):
    """{accumulator of the join's output rows: (join type, left size id, right size id)}"""
    found = {}
    for node in walk(plan):
        if not node["nodeName"].startswith("SortMergeJoin"):
            continue
        after_keys = node["simpleString"].rsplit("], ", 1)[-1]
        kind = next((t for t in JOIN_TYPES if after_keys.startswith(t)), "")
        rows = next((m["accumulatorId"] for m in node["metrics"] if m["name"] == "number of output rows"), None)
        if rows is not None and len(node["children"]) == 2:
            found[rows] = (kind, *map(side_size_id, node["children"]))
    return found


def read(path):
    try:
        return _read(path)
    except (KeyError, TypeError, IndexError, AttributeError) as e:
        raise LogError(f"{path}: unexpected event layout ({e!r})") from e
    except (UnicodeDecodeError, ValueError, zstandard.ZstdError) as e:
        raise LogError(f"{path}: not a plain-text or zstd Spark event log ({e})") from e


def _read(path):
    live = {}  # executor -> cores
    env, cores, started, ended, end_ms, result, sql_jobs = {}, 0, None, False, None, None, []
    stage_query, query_conf, joins = {}, {}, {}
    tasks, updates = {}, {}  # stage id -> {partition: Task}, stage id -> {partition: {accumulator: n}}
    for e in events(path):
        kind = e["Event"]
        if kind == "SparkListenerEnvironmentUpdate":
            env = e["Spark Properties"]
        elif kind == "SparkListenerExecutorAdded":
            live[e.get("Executor ID", len(live))] = e["Executor Info"]["Total Cores"]
            cores = max(cores, sum(live.values()))  # the most at one time: a replaced executor counts once
        elif kind == "SparkListenerExecutorRemoved":
            live.pop(e["Executor ID"], None)
        elif kind == "SparkListenerLogStart":
            version = e["Spark Version"]
            if tuple(map(int, version.split(".")[:2])) < (3, 2):  # adaptive execution was off by default
                raise LogError(f"{path}: written by Spark {version}; the rules need Spark 3.2 or newer")
        elif kind == "SparkListenerApplicationEnd":
            ended, end_ms = True, e.get("Timestamp")
        elif kind == "SparkListenerApplicationStart":
            started = e["Timestamp"]
        elif kind == "SparkListenerJobStart":
            conf = e.get("Properties") or {}
            query = conf.get("spark.sql.execution.id")
            if query is not None:
                sql_jobs.append({k: v for k, v in conf.items() if k.startswith("spark.sql.")})
            for stage in e["Stage IDs"]:
                stage_query[stage] = None if query is None else int(query)
        elif kind == "SparkListenerJobEnd":
            result = e["Job Result"]["Result"]
        elif kind.endswith(("SQLExecutionStart", "SQLAdaptiveExecutionUpdate")):
            query = e["executionId"]
            if "modifiedConfigs" in e:
                query_conf[query] = e["modifiedConfigs"]
            # every plan version: a join that AQE replaced never gets a task, so it drops out
            joins.setdefault(query, {}).update(plan_joins(e["sparkPlanInfo"]))
        elif kind == "SparkListenerTaskEnd" and e["Task End Reason"]["Reason"] == "Success":
            info, m = e["Task Info"], e["Task Metrics"]
            shuffle = m["Shuffle Read Metrics"]
            # keyed by partition, so retried stages and speculative copies count once
            part = info.get("Partition ID", info["Index"])
            tasks.setdefault(e["Stage ID"], {})[part] = Task(
                info["Finish Time"] - info["Launch Time"],
                shuffle["Local Bytes Read"] + shuffle["Remote Bytes Read"],
                m["Disk Bytes Spilled"],
                m["Shuffle Write Metrics"]["Shuffle Bytes Written"])
            updates.setdefault(e["Stage ID"], {})[part] = {
                a["ID"]: int(a["Update"]) for a in info.get("Accumulables", [])
                if a.get("Name") in ("data size", "number of output rows")}
    if not ended:
        raise LogError(f"{path}: the log is incomplete (the application never ended)")
    if result is not None and result != "JobSucceeded":
        raise LogError(f"{path}: the last Spark job failed")
    if not tasks:
        raise LogError(f"{path}: no finished tasks in the log")

    totals = {}
    for parts in updates.values():
        for accs in parts.values():
            for acc, n in accs.items():
                totals[acc] = totals.get(acc, 0) + n

    stages = []
    for stage, parts in sorted(tasks.items()):
        query = stage_query.get(stage)
        seen = set().union(*updates[stage].values())
        here = [Join(kind, totals.get(left), totals.get(right))
                for rows, (kind, left, right) in joins.get(query, {}).items() if rows in seen]
        stages.append(Stage(stage, {**env, **query_conf.get(query, {})}, list(parts.values()), here))
    ms = None if None in (started, end_ms) else end_ms - started
    return Run(cores, stages, ms, env, sql_jobs)
