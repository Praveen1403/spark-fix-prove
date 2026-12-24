"""Sales per region. A join of two large, even tables: sort-merge is the right choice."""
from pyspark.sql import functions as F

from common import read, start

spark, output = start()
(read(spark, "orders").join(read(spark, "customers"), "customer_id")
 .groupBy("region")
 .agg(F.count("*").alias("orders"), F.sum("amount").alias("amount"),
      F.sum(F.length("name")).alias("name_chars"))
 .write.parquet(output))
