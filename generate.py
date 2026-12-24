"""Sample data. Every value is a hash of the row id and a fixed seed, so reruns give the same rows."""
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

SEED = 42
CUSTOMERS = 1_000_000
ORDERS = 5_000_000
# one customer with this many clicks: its shuffle partition must pass Spark's 256 MB skew limit
HOT_CLICKS = 1_400_000
OTHER_CLICKS = 400_000


def pick(n, salt):
    return F.pmod(F.xxhash64("id", F.lit(SEED), F.lit(salt)), F.lit(n))


def money():
    return (pick(100_000, "amount") / 100).cast("decimal(12,2)").alias("amount")


spark = SparkSession.builder.getOrCreate()


def save(df, name):
    df.write.mode("overwrite").parquet(f"/work/data/{name}")


save(spark.range(CUSTOMERS).select(
    F.col("id").alias("customer_id"),
    F.sha2(F.concat_ws("-", F.lit(SEED), "id"), 256).alias("name"),
    pick(50, "region").alias("region")), "customers")
save(spark.range(1000).select(
    F.col("id").alias("product_id"), pick(20, "category").alias("category")), "products")
save(spark.range(ORDERS).select(
    F.col("id").alias("order_id"),
    pick(CUSTOMERS, "customer").alias("customer_id"),
    pick(1000, "product").alias("product_id"),
    money()), "orders")
save(spark.range(HOT_CLICKS + OTHER_CLICKS).select(
    F.col("id").alias("click_id"),
    F.when(F.col("id") < HOT_CLICKS, F.lit(0)).otherwise(pick(CUSTOMERS, "click"))
    .alias("customer_id"),
    money()), "clicks")
