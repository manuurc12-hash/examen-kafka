import os

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    avg,
    cast,
    from_json,
    round,
    to_timestamp,
    window,
)
from pyspark.sql.types import (
    DoubleType,
    StringType,
    StructField,
    StructType,
)


BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
TOPIC = os.getenv("ALERT_TOPIC", "alertas-criticas")

schema = StructType([
    StructField("sensor_id", StringType(), False),
    StructField("temperatura", DoubleType(), False),
    StructField("timestamp", StringType(), False),
])

spark = (
    SparkSession.builder.appName("KafkaVentanaAlertas")
    .config("spark.sql.shuffle.partitions", "3")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

raw = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", BOOTSTRAP_SERVERS)
    .option("subscribe", TOPIC)
    .option("startingOffsets", "earliest")
    .load()
)

datos = (
    raw.select(cast("value", "string").alias("json"))
    .select(from_json("json", schema).alias("dato"))
    .select(
        "dato.sensor_id",
        "dato.temperatura",
        to_timestamp("dato.timestamp").alias("event_time"),
    )
)

ventanas = (
    datos.withWatermark("event_time", "30 seconds")
    .groupBy(window("event_time", "30 seconds", "10 seconds"), "sensor_id")
    .agg(avg("temperatura").alias("temp_media"))
)

resultado = ventanas.select(
    "window",
    "sensor_id",
    round("temp_media", 2).alias("temp_media"),
)

query = (
    resultado.writeStream.outputMode("update")
    .format("console")
    .option("truncate", "false")
    .trigger(processingTime="10 seconds")
    .start()
)

query.awaitTermination()
