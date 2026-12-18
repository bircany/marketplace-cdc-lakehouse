from pyspark.sql import SparkSession  # type: ignore[reportMissingImports]

spark = (SparkSession.builder.appName("check_kafka").master("local[2]").getOrCreate())
df = spark.read.format("kafka").option("kafka.bootstrap.servers","kafka:9092").option("subscribe","marketplace.public.orders").option("startingOffsets","earliest").load()
print("Toplam mesaj sayisi: ",df.count())
df.selectExpr("CAST(value AS STRING) AS json").show(3,truncate=120)
spark.stop()