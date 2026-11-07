from pyspark.sql import SparkSession

spark = (SparkSession.builder
    .appName("s3-delta-smoke")
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    # S3A → MinIO
    .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000")
    .config("spark.hadoop.fs.s3a.access.key", "admin")
    .config("spark.hadoop.fs.s3a.secret.key", "admin")
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
    .getOrCreate())

path = "s3a://lakehouse-data/test/delta_nums"
spark.range(0, 100).write.format("delta").mode("overwrite").save(path)
print("OK: delta written to", path)

print("read back count:", spark.read.format("delta").load(path).count())
spark.stop()
