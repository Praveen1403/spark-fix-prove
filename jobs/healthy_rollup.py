"""Sales per product. Nothing wrong with it."""
from pyspark.sql import functions as F

from common import read, start

spark, output = start()
(read(spark, "orders").groupBy("product_id")
 .agg(F.count("*").alias("orders"), F.sum("amount").alias("amount"))
 .write.parquet(output))
