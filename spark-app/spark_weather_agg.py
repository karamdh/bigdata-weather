from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, window, avg, sum as fsum
from pyspark.sql.types import StructType, StructField, DoubleType, BooleanType, StringType, TimestampType

KAFKA_BROKER = "kafka:9092"
KAFKA_TOPIC = "weather_transformed"

def main():
    spark = (
        SparkSession.builder
        .appName("WeatherAggregation")
        .master("spark://spark-master:7077")  # PAS local[*]
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    schema = StructType([
        StructField("temperature", DoubleType(), True),
        StructField("windspeed", DoubleType(), True),
        StructField("temp_f", DoubleType(), True),
        StructField("high_wind_alert", BooleanType(), True),
        StructField("time", StringType(), True),
    ])

    raw_df = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BROKER)
        .option("subscribe", KAFKA_TOPIC)
        .option("startingOffsets", "earliest")
        .load()
    )

    json_df = raw_df.selectExpr("CAST(value AS STRING) AS json")
    parsed = json_df.select(from_json(col("json"), schema).alias("data")).select("data.*")
    parsed = parsed.withColumn("event_time", col("time").cast(TimestampType()))

    agg = (
        parsed.groupBy(window(col("event_time"), "1 minute"))
        .agg(
            avg("temperature").alias("avg_temp_c"),
            fsum(col("high_wind_alert").cast("int")).alias("alert_count"),
        )
    )

    query = (
        agg.writeStream
        .outputMode("complete")
        .format("console")
        .option("truncate", "false")
        .start()
    )

    query.awaitTermination()

if __name__ == "__main__":
    main()
