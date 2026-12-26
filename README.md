# Spark Fix and Prove

[![Tests](https://github.com/Praveen1403/spark-fix-prove/actions/workflows/test.yml/badge.svg)](https://github.com/Praveen1403/spark-fix-prove/actions/workflows/test.yml)

**Find why a Spark job is slow, test the fix, and keep it only if the job is clearly faster and its output is exactly the same.**

"This setting should make the job faster" is a guess. This tool reads the job's event log, names the problem, changes a setting and runs the old and new settings against each other.

Everything runs on your own machine in Docker, with made-up data and only open-source software. The rules are fixed; there is no AI model in it.

## Results

Seven sample jobs, run on 2026-12-24 with `make fix-all`:

| Job | Problem found | Verdict | Median before | Median after | Time saved |
|---|---|---|---|---|---|
| `p1_skew_join` | skewed join | **kept** | 10.19 s | 6.09 s | 40% |
| `p2_no_broadcast` | small table not broadcast | **kept** | 4.38 s | 3.34 s | 24% |
| `p3_many_partitions` | far too many shuffle partitions | **kept** | 32.70 s | 4.89 s | 85% |
| `p4_few_partitions` | far too few shuffle partitions | **kept** | 11.52 s | 10.25 s | 11% |
| `stubborn_skew` | skewed join | **rejected** | 7.09 s | 6.97 s | 2% |
| `healthy_rollup` | none | nothing to fix | | | |
| `healthy_join` | none | nothing to fix | | | |

### Why one fix was rejected

`stubborn_skew` is the reason this tool exists. Its log shows the same problem as `p1_skew_join`, so the usual advice is the same. But it uses a left join, where Spark can't split the skewed side, and the fix does not make this job clearly faster.

How to read these results:

- **Partition count matters.** `p1_skew_join` has 200 shuffle partitions, `stubborn_skew` only 16. The fix also turns on adaptive execution, which merges small partitions. In the logs of one `p1_skew_join` pair, about a third of the time saved came from merging, not from splitting the skew.
- **"Rejected" applies to this job with these settings,** not to every left join. In one extra test of `stubborn_skew` with 200 partitions, the same fix was **kept**: 8.86 s before, 6.57 s after, faster in 5 of 5 pairs. The gain most likely comes from merging small partitions. That test is not saved in this repository.
- **`p4_few_partitions` only just passed the 10% limit.** Another run could reject it.

### Every run

Seconds, in the order of the pairs. No timed run is left out.

| Job | Settings | Pair 1 | Pair 2 | Pair 3 | Pair 4 | Pair 5 | Median |
|---|---|---|---|---|---|---|---|
| `p1_skew_join` | old | 9.80 | 9.80 | 10.19 | 10.24 | 10.21 | 10.19 |
| | new | 5.89 | 6.09 | 5.83 | 7.36 | 7.25 | 6.09 |
| `p2_no_broadcast` | old | 4.38 | 4.42 | 4.37 | 4.23 | 4.40 | 4.38 |
| | new | 3.40 | 3.34 | 3.34 | 3.38 | 3.28 | 3.34 |
| `p3_many_partitions` | old | 33.04 | 32.07 | 33.69 | 32.70 | 32.42 | 32.70 |
| | new | 5.12 | 4.96 | 4.89 | 4.87 | 4.89 | 4.89 |
| `p4_few_partitions` | old | 11.23 | 11.52 | 11.76 | 11.56 | 11.49 | 11.52 |
| | new | 9.78 | 10.04 | 10.56 | 10.25 | 10.34 | 10.25 |
| `stubborn_skew` | old | 7.09 | 7.07 | 7.07 | 7.10 | 7.24 | 7.09 |
| | new | 6.92 | 6.97 | 6.86 | 7.10 | 7.04 | 6.97 |

The raw record, with the warm-up runs, the tested settings and the exact milliseconds, is in [results/runs.jsonl](results/runs.jsonl). `make test` works out every verdict in it again.

## Requirements

- Docker with at least 5 GB of memory. The Spark image takes about 2 GB on disk
- [uv](https://docs.astral.sh/uv/getting-started/installation/)
- `make`
- Java and Spark are not needed

| System | Status |
|---|---|
| macOS | Developed and tested here (Apple M5). The published timings are from this machine |
| Linux | Tested on Ubuntu 24.04 (ARM), in a container with its own Docker Engine. On x86, only the fast tests run (on every push). `data/` and `results/eventlogs/` belong to root there, so deleting them needs `sudo` |
| Windows | Not tested. Use [WSL 2](https://learn.microsoft.com/windows/wsl/install) and clone the project into its own file system, not under `/mnt/c` |

## Quick start

This repeats one kept and one rejected result. Run every command from the project folder.

```sh
make up
make data
make fix JOB=p1_skew_join
make fix JOB=stubborn_skew
make down
```

`make data` writes about 160 MB to `data/`. Each `make fix` takes about 2 minutes; close other heavy programs first. They should end like this:

```
== verdicts
p1_skew_join         kept
```

```
== verdicts
stubborn_skew        rejected
```

Your times will differ. Your runs are added to `results/runs.jsonl`. It holds the values of the five settings this tool can change, but only the names of any others, because a `.conf` can contain passwords. For the same reason, a failed job's error is shown on screen but not saved.

### Other commands

| Command | Does |
|---|---|
| `make fix-all` | all seven jobs, about 17 minutes |
| `make run JOB=<name>` | runs a job once with its old settings |
| `make diagnose JOB=<name or path to an event log>` | names the problem in the newest log of `make run`, or in any log you have. Changes nothing |
| `make test` | the fast tests, without Docker |
| `make test-spark` | real Spark runs of a job that misbehaves on purpose, about 4 minutes; needs `make up` |

**Your own job:** put `my_job.py` and `my_job.conf` (its current settings) in `jobs/` and its data in the project folder, which the job sees as `/work`. The job must be PySpark, run SQL or DataFrame queries, and write Parquet to the folder given by `--output`. It must not write anywhere else, because it is run 12 times.

## How it works

```
run the job -> read its event log -> pick one fix -> run old and new settings, 5 pairs
    -> same rows? -> faster? -> kept / rejected / cannot_prove
```

A change is kept only if all three are true:

1. **Same output:** every run gives exactly the same rows, duplicates included.
2. **Clearly faster:** the median time is at least 10% lower.
3. **Reliably faster:** the new settings win at least 4 of the 5 pairs.

If the old settings don't give the same rows twice, the answer is `cannot_prove`: nothing can be proven about a job that isn't repeatable.

| Problem | Sign in the event log | Setting changed |
|---|---|---|
| Skewed join | one task far larger and slower than the typical one | `spark.sql.adaptive.enabled`, `spark.sql.adaptive.skewJoin.enabled` |
| Small table not broadcast | sort-merge join with one side under 10 MB | `spark.sql.autoBroadcastJoinThreshold` or `spark.sql.adaptive.enabled` |
| Far too many shuffle partitions | 1000 or more tiny, short tasks | `spark.sql.adaptive.coalescePartitions.enabled` or `spark.sql.shuffle.partitions` |
| Far too few shuffle partitions | large partitions that spill to disk | `spark.sql.shuffle.partitions` |

- **Fair timing:** one warm-up run is thrown away, and the pairs switch which version goes first. The time is Spark's own, from the start to the end of the application, without Docker's start-up.
- **One cause:** after each run, the tool checks in the log that the settings really applied and that no other setting changed.
- **Nothing is changed for you:** job code and `.conf` files stay as they are. The tool reports the setting, and you decide.

## Limits

- **One laptop is not a cluster.** These speedups won't carry over exactly. All runs were made on one Apple M5 Mac with 4 cores and 2 GB for Spark, in a container of at most 4 GB, with a browser and an editor open.
- **The samples are built to have these problems.** Modern Spark avoids many of them by default, so the jobs carry old settings, as can happen after an upgrade.
- **Only these four problems** and five settings. No memory or cluster settings, no streaming, no changes to job code.
- **Rows are compared, not their order** or the number of output files. If your job must write sorted output, check that yourself.
- **`spark.master` and `spark.driver.memory` can't be set in a `.conf`:** the tool always uses 4 local cores and 2 GB, and refuses the job.
- **Disk space:** a full `make fix-all` leaves about 400 MB of event logs in `results/eventlogs/`. You can delete them.
- **Only one problem at a time:** the first one its rules find that a setting can fix.
- **A busy machine can fool it.** In a simulation, a change with no effect was wrongly kept in about 2 of 1,000 tries when run times varied by 5%, but in about 1 of 20 when they varied by 10%. If the old times are far apart, close other programs and repeat.
- **Parquet output only,** without map or variant columns. Anything else is `cannot_prove`.
- **A job that writes today's date** gives the same rows all day, so the tool can't see that it uses the clock.
- **Event logs** must be plain or zstd, complete, from Spark 3.2 or newer, and from a job that succeeded.

## Versions

Apache Spark 4.3.0 (the official Docker image, pinned by digest), Python 3.12, `zstandard` 0.26.0.

## License

MIT, see [LICENSE](LICENSE). Not affiliated with the Apache Software Foundation. Apache Spark is a trademark of the Apache Software Foundation.
