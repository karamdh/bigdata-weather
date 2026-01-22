import os

from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, window, avg, sum as fsum, to_timestamp
from pyspark.sql.types import StructType, StructField, DoubleType, BooleanType, StringType


KAFKA_BROKER = os.getenv("KAFKA_BROKER", "kafka:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "weather_transformed")

HDFS_OUTPUT_DIR = os.getenv(
    "HDFS_OUTPUT_DIR",
    "hdfs://namenode:9000/user/jovyan/weather_agg_csv"
)
CHECKPOINT_DIR = os.getenv(
    "CHECKPOINT_DIR",
    "hdfs://namenode:9000/user/jovyan/checkpoints/weather_agg"
)


def main():
    spark = (
        SparkSession.builder
        .appName("WeatherAggregationToHDFS")
        .master("spark://spark-master:7077")
        .config("spark.jars.ivy", "/tmp/ivy")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    schema = StructType([
        StructField("temperature", DoubleType(), True),
        StructField("windspeed", DoubleType(), True),
        StructField("temp_f", DoubleType(), True),
        StructField("high_wind_alert", BooleanType(), True),
        StructField("time", StringType(), True),  # ex: 2026-01-22T12:00
    ])

    # Kafka stream (on garde aussi la colonne kafka timestamp)
    raw_df = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BROKER)
        .option("subscribe", KAFKA_TOPIC)
        .option("startingOffsets", "earliest")
        .load()
    )

    parsed = (
        raw_df
        .select(
            col("timestamp").alias("kafka_ts"),
            col("value").cast("string").alias("json")
        )
        .select(
            col("kafka_ts"),
            from_json(col("json"), schema).alias("data")
        )
        .select("kafka_ts", "data.*")
        # event_time = timestamp kafka (progresse à chaque message)
        .withColumn("event_time", col("kafka_ts"))
        # parse optionnel du champ time (juste pour info)
        .withColumn("payload_time", to_timestamp(col("time"), "yyyy-MM-dd'T'HH:mm"))
        .filter(col("event_time").isNotNull())
    )

    agg = (
        parsed
        .withWatermark("event_time", "2 minutes")
        .groupBy(window(col("event_time"), "1 minute"))
        .agg(
            avg("temperature").alias("avg_temp_c"),
            fsum(col("high_wind_alert").cast("int")).alias("alert_count"),
        )
        .select(
            col("window.start").alias("window_start"),
            col("window.end").alias("window_end"),
            col("avg_temp_c"),
            col("alert_count"),
        )
    )

    query = (
        agg.writeStream
        .format("csv")
        .option("path", HDFS_OUTPUT_DIR)
        .option("checkpointLocation", CHECKPOINT_DIR)
        .option("header", "false")
        .outputMode("append")
        .start()
    )

    query.awaitTermination()


if __name__ == "__main__":
    main()
