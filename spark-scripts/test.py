from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("smoke-test").getOrCreate()
df = spark.range(0, 1000)
print("=== COUNT ===")
print(df.count())
df.show(5)
print("=== SPARK VERSION ===")
print(spark.version)
spark.stop()
