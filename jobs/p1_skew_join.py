"""Clicks per region. One customer owns most of the clicks."""
from pyspark.sql import functions as F

from common import read, start, with_note

spark, output = start()
clicks = with_note(read(spark, "clicks"), "click_id")
(clicks.join(read(spark, "customers"), "customer_id")
 .groupBy("region")
 .agg(F.count("*").alias("clicks"), F.sum("amount").alias("amount"),
      F.sum(F.length("note")).alias("note_chars"), F.sum(F.length("name")).alias("name_chars"))
 .write.parquet(output))
