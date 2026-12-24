"""Each customer's biggest running total."""
from pyspark.sql import Window
from pyspark.sql import functions as F

from common import read, start, with_note

spark, output = start()
# ordering by note (unique) is repeatable, and stops Spark from building note after the shuffle
window = Window.partitionBy("customer_id").orderBy("note")
(with_note(read(spark, "orders"), "order_id")
 .withColumn("running", F.sum("amount").over(window))
 .groupBy("customer_id")
 .agg(F.max("running").alias("top_total"), F.sum(F.length("note")).alias("note_chars"))
 .write.parquet(output))
