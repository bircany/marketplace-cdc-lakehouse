from silver_common import build_silver
from silver_tables import TABLES
from spark_session import get_spark


def main():
    spark = get_spark("silver_all")
    for name, table in TABLES.items():
        silver = build_silver(spark, name, table)
        print(f"{name}: {silver.count()} satir")
    spark.stop()


if __name__ == "__main__":
    main()