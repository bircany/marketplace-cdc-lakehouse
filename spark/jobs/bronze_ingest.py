from pyspark.sql import functions as F
from spark_session import get_spark
KAFKA_SERVERS = "kafka:9092"
TOPIC_PATTERN = "marketplace\\.public\\..*"
BRONZE_PATH = "/opt/lake/bronze/cdc_events"
CHECKPOINT_PATH = "/opt/lake/_checkpoints/bronze_cdc_events"

def read_kafka(spark):
    return (spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", KAFKA_SERVERS)
            .option("subscribePattern", TOPIC_PATTERN)
            .option("startingOffsets", "earliest")
            .load())

def to_bronze(raw):
    return raw.select(
        F.col("topic"),
        F.col("partition"),
        F.col("offset"),
        F.col("timestamp").alias("kafka_timestamp"),
        F.col("key").cast("string").alias("key"),
        F.col("value").cast("string").alias("value"),
        F.current_timestamp().alias("ingested_at"),
    )

def write_bronze(bronze):
    return (bronze.writeStream.format("delta")
            .option("checkpointLocation", CHECKPOINT_PATH)
            .partitionBy("topic")
            .trigger(availableNow=True)
            .start(BRONZE_PATH))




def main():
    spark = get_spark("bronze_ingest")
    query = write_bronze(to_bronze(read_kafka(spark)))
    query.awaitTermination()
    spark.stop()
  

if __name__ == "__main__":
    main()