"""Every customer with their clicks. Looks like P1, but Spark cannot split the right side of a left join."""
from pyspark.sql import functions as F

from common import read, start, with_note

spark, output = start()
clicks = with_note(read(spark, "clicks"), "click_id")
(read(spark, "customers").join(clicks, "customer_id", "left")
 .groupBy("region")
 .agg(F.count("click_id").alias("clicks"), F.sum("amount").alias("amount"),
      F.sum(F.length("note")).alias("note_chars"), F.sum(F.length("name")).alias("name_chars"))
 .write.parquet(output))
