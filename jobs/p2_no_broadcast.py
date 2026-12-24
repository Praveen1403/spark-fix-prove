"""Sales per product category. The product table is tiny."""
from pyspark.sql import functions as F

from common import read, start

spark, output = start()
(read(spark, "orders").join(read(spark, "products"), "product_id")
 .groupBy("category")
 .agg(F.count("*").alias("orders"), F.sum("amount").alias("amount"))
 .write.parquet(output))
