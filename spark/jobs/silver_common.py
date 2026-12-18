from pyspark.sql import Window
from pyspark.sql import functions as F

BRONZE_PATH = "/opt/lake/bronze/cdc_events"
SILVER_ROOT = "/opt/lake/silver"


def read_bronze(spark, topic):
    return spark.read.format("delta").load(BRONZE_PATH).filter(F.col("topic") == topic)


def parse_events(bronze, row_ddl):
    event_ddl = f"op STRING, before STRUCT<{row_ddl}>, after STRUCT<{row_ddl}>"
    return bronze.select(
        F.col("offset"),
        F.from_json("value", event_ddl).alias("event"),
    ).select(
        "offset",
        F.col("event.op").alias("op"),
        F.col("event.before").alias("before"),
        F.col("event.after").alias("after"),
    )


def keep_latest(events, key_columns):
    keyed = events
    for key in key_columns:
        keyed = keyed.withColumn(
            key, F.coalesce(F.col(f"after.{key}"), F.col(f"before.{key}"))
        )
    latest_first = Window.partitionBy(*key_columns).orderBy(F.col("offset").desc())
    return (
        keyed.withColumn("rn", F.row_number().over(latest_first))
        .filter(F.col("rn") == 1)
        .filter(F.col("op") != "d")
        .select("after.*")
    )


def to_timestamps(df, timestamp_columns):
    for column in timestamp_columns:
        df = df.withColumn(column, (F.col(column) / 1000000).cast("timestamp"))
    return df


def build_silver(spark, name, table):
    bronze = read_bronze(spark, f"marketplace.public.{name}")
    events = parse_events(bronze, table["ddl"])
    silver = to_timestamps(keep_latest(events, table["keys"]), table["timestamps"])
    silver.write.format("delta").mode("overwrite").save(f"{SILVER_ROOT}/{name}")
    return silver