"""A test job that misbehaves on purpose. Two shuffle partitions are the "fix": they skip a 3 second wait."""
import argparse
import time

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

parser = argparse.ArgumentParser()
parser.add_argument("--output", required=True)
output = parser.parse_args().output
spark = SparkSession.builder.getOrCreate()
mode, fixed = spark.conf.get("spark.probe.mode"), spark.conf.get("spark.sql.shuffle.partitions") == "2"

if mode == "override":
    spark.conf.set("spark.sql.shuffle.partitions", "4")
if not fixed:
    time.sleep(3)
elif mode == "crash":
    raise SystemExit("probe: crash on purpose")

df = (spark.range(1000).groupBy((F.col("id") % 100).alias("k"))
      .agg(F.sum("id").alias("n"), F.sum(F.col("id").cast("decimal(12,2)")).alias("amount")))
if mode == "clock":
    df = df.withColumn("loaded_at", F.current_timestamp())
if mode == "one_changed_row" and output.endswith("/7-new"):  # in one of the five pairs only
    df = df.withColumn("n", F.when(F.col("k") == 7, F.col("n") + 1).otherwise(F.col("n")))
if mode == "one_duplicate_row" and fixed:
    df = df.union(df.where("k = 7"))
df.write.parquet(output)
