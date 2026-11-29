from pyspark.sql import SparkSession

spark = (SparkSession.builder
    .appName("delta-smoke")
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    .getOrCreate())

# write delta
spark.range(0, 100).write.format("delta").mode("overwrite").save("/tmp/out/delta_nums")
print("OK: delta written")

# read back
cnt = spark.read.format("delta").load("/tmp/out/delta_nums").count()
print("read back count:", cnt)

# time travel (доказывает, что это настоящий Delta, а не просто parquet)
df_v0 = spark.read.format("delta").option("versionAsOf", 0).load("/tmp/out/delta_nums")
print("version 0 count:", df_v0.count())

spark.stop()
