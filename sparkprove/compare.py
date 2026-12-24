"""Runs inside the container: compare.py <base> <other>... Prints {"rows": n, "differences": {other: text or null}}.

Anything it can't compare exactly makes it fail, so an unreadable output is never called the same.
"""
import json
import sys
from pathlib import Path
from urllib.parse import unquote, urlparse

from pyspark.sql import SparkSession


def load(spark, path):
    df = spark.read.option("mergeSchema", "true").parquet(path)
    # Spark skips files it does not expect, and a skipped file would be a skipped difference
    there = {str(p) for p in Path(path).rglob("*")
             if p.is_file() and p.name != "_SUCCESS" and not p.name.endswith(".crc")}
    read = {unquote(urlparse(name).path) for name in df.inputFiles()}
    if there != read:
        raise ValueError(f"{path}: not one plain Parquet dataset, files not read: {sorted(there ^ read)[:3]}")
    return df


def as_text(df):
    return df.rdd.map(lambda row: (repr(tuple(row)),)).toDF("row string")


def difference(base, other):
    if base.schema != other.schema:
        return f"schema differs: {base.schema.simpleString()} / {other.schema.simpleString()}"
    # exceptAll counts duplicates and compares values, not hashes. Each form sees what the other can't:
    # SQL calls 0.0 and -0.0 equal (and "a" and "A" in some collations); Python text loses nanoseconds and broken UTF-8
    for left, right in ((base, other), (as_text(base), as_text(other))):
        lost, added = left.exceptAll(right).count(), right.exceptAll(left).count()
        if lost or added:
            return f"rows differ: {lost} only in the first output, {added} only in this one"
    return None


def main(paths):
    # partition folders stay text: as numbers, p=01 and p=1 would look the same
    spark = (SparkSession.builder.config("spark.sql.sources.partitionColumnTypeInference.enabled", "false")
             .getOrCreate())
    base = load(spark, paths[0])
    print(json.dumps({"rows": base.count(),
                      "differences": {p: difference(base, load(spark, p)) for p in paths[1:]}}))


if __name__ == "__main__":
    main(sys.argv[1:])
