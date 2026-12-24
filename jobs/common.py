import argparse

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


def start():
    parser = argparse.ArgumentParser()
    parser.add_argument("--output", required=True)
    return SparkSession.builder.getOrCreate(), parser.parse_args().output


def read(spark, name):
    return spark.read.parquet(f"/work/data/{name}")


def with_note(df, key):
    """Add 256 characters that don't compress, so shuffled rows have a realistic width."""
    half = lambda salt: F.sha2(F.concat_ws("-", F.lit(salt), key), 512)
    return df.withColumn("note", F.concat(half("a"), half("b")))
