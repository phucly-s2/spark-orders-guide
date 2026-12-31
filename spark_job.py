"""Read raw orders, keep the latest version of each, and summarise them."""
import argparse

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

SCHEMA = """
    marketplace_code STRING,
    order_id STRING,
    order_state STRING,
    total_price STRING,
    updated_at TIMESTAMP
"""


def get_spark():
    return (
        SparkSession.builder.appName("orders")
        .master("local[*]")  # use every CPU core of this one machine
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )


def read_raw(spark, path):
    # FAILFAST: stop on broken JSON instead of silently loading empty values.
    return spark.read.schema(SCHEMA).option("mode", "FAILFAST").json(path)


def latest_orders(raw):
    """One row per order: the most recently updated version."""
    newest_first = Window.partitionBy("marketplace_code", "order_id").orderBy(
        F.col("updated_at").desc()
    )
    return (
        raw.withColumn("total_price", F.col("total_price").cast("decimal(12,2)"))
        .withColumn("position", F.row_number().over(newest_first))
        .filter("position = 1")
        .drop("position")
    )


def summarise(orders):
    return orders.groupBy("marketplace_code", "order_state").agg(
        F.count("*").alias("orders"), F.sum("total_price").alias("revenue")
    )


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--input", default="data/raw")
    parser.add_argument("--output", default="data/orders")
    parser.add_argument("--explain", action="store_true", help="print Spark's plan")
    parser.add_argument("--keep-ui", action="store_true", help="keep the Spark UI open")
    args = parser.parse_args()

    spark = get_spark()
    spark.sparkContext.setLogLevel("ERROR")

    raw = read_raw(spark, args.input)
    orders = latest_orders(raw)
    # Overwrite, so running twice gives the same result.
    orders.write.mode("overwrite").partitionBy("marketplace_code").parquet(args.output)

    saved = spark.read.parquet(args.output)
    print(f"Raw rows: {raw.count()}  Orders: {saved.count()}")
    summary = summarise(saved).orderBy("marketplace_code", "order_state")
    summary.show()
    if args.explain:
        summarise(orders).explain()
    if args.keep_ui:
        try:
            input("Spark UI: http://localhost:4040  Press Enter to stop. ")
        except EOFError:
            print("No keyboard attached: run the container with -it.")
    spark.stop()


if __name__ == "__main__":
    main()
