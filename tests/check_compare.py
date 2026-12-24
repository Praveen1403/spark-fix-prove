"""Runs inside the container: the output comparison on real Parquet files, one small difference at a time."""
import sys
import tempfile
from pathlib import Path

sys.path.insert(0, "/work")
from py4j.protocol import Py4JJavaError  # noqa: E402
from pyspark.errors import PySparkException  # noqa: E402
from pyspark.sql import SparkSession  # noqa: E402

from sparkprove import compare  # noqa: E402

spark = (SparkSession.builder.config("spark.sql.sources.partitionColumnTypeInference.enabled", "false")
         .getOrCreate())
spark.sparkContext.setLogLevel("ERROR")
folder = tempfile.TemporaryDirectory()
count = 0


def saved(df, parts=1, by=()):
    global count
    count += 1
    path = f"{folder.name}/{count}"
    df.repartition(parts).write.partitionBy(*by).parquet(path)
    return path


def sql(*rows):
    return spark.sql(" UNION ALL ".join(f"SELECT {row}" for row in rows))


def check(name, left, right, same, by=()):
    found = compare.difference(compare.load(spark, saved(left, by=by)), compare.load(spark, saved(right, 3, by)))
    assert (found is None) == same, f"{name}: {found}"
    print("PASS", name, "->", found or "same")


def refused(name, path, error, other=None):
    try:
        compare.difference(compare.load(spark, path), compare.load(spark, other or path))
    except error as e:
        print("PASS", name, "-> refused:", str(e).splitlines()[0][:90])
    else:
        raise AssertionError(f"{name}: not refused")


a, b = "1 AS k, 'x' AS v", "2 AS k, 'y' AS v"
check("other order and file count", sql(a, b, b), sql(b, a, b), True)
check("one changed row", sql(a, b), sql(a, "2 AS k, 'z' AS v"), False)
check("one duplicate row", sql(a, b), sql(a, b, b), False)
check("same rows and total, other duplicates", sql(a, a, b), sql(a, b, b), False)
check("one missing row", sql(a, b), sql(a), False)
check("both empty", sql(a).where("false"), sql(a).where("false"), True)
check("int and bigint", sql("1 AS k"), sql("1L AS k"), False)
check("decimal scale", sql("1.5BD AS k"), sql("1.50BD AS k"), False)
check("column name", sql("1 AS k"), sql("1 AS j"), False)
check("column order", sql("1 AS k, 2 AS j"), sql("2 AS j, 1 AS k"), False)
check("null and 'None'", sql("CAST(NULL AS STRING) AS k"), sql("'None' AS k"), False)
check("0.0 and -0.0", sql("0.0D AS k"), sql("-0.0D AS k"), False)
check("NaN twice", sql("double('NaN') AS k"), sql("double('NaN') AS k"), True)
check("last digit of a double", sql("0.3D AS k"), sql("0.1D + 0.2D AS k"), False)
check("nested value", sql("array(struct(1 AS a)) AS k"), sql("array(struct(2 AS a)) AS k"), False)
check("case-blind collation", sql("'a' COLLATE UTF8_LCASE AS k"), sql("'A' COLLATE UTF8_LCASE AS k"), False)
check("broken UTF-8", sql("CAST(X'FF' AS STRING) AS k"), sql("CAST(X'FE' AS STRING) AS k"), False)
check("partition folders 01 and 1", sql("1 AS k, '01' AS p"), sql("1 AS k, '1' AS p"), False, by=("p",))
check("partition folder with a space", sql("1 AS k, 'a b/%' AS p"), sql("1 AS k, 'a b/%' AS p"), True, by=("p",))
refused("map column", saved(sql("map(1, 2) AS k")), PySparkException)
stray = saved(sql(a))
Path(stray, "_notes.txt").write_text("x")
refused("file that Spark silently skips", stray, ValueError)
nested = saved(sql(a))
sql(b).write.parquet(f"{nested}/more")
refused("second dataset below the first", nested, (ValueError, PySparkException, Py4JJavaError))
folder.cleanup()
