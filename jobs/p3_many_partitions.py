"""Sales per customer."""
from pyspark.sql import functions as F

from common import read, start

spark, output = start()
(read(spark, "orders").groupBy("customer_id")
 .agg(F.count("*").alias("orders"), F.sum("amount").alias("amount"))
 .write.parquet(output))
