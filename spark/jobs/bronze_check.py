from spark_session import get_spark

BRONZE_PATH = "/opt/lake/bronze/cdc_events"

def main(): 
    spark = get_spark("bronze_check")
    df = spark.read.format("delta").load(BRONZE_PATH)
    df.groupBy("topic").count().orderBy("topic").show(truncate=False)
    df.select("topic", "offset", "value").show(3, truncate=80)
    spark.stop()



if __name__ == "__main__":
    main()
    