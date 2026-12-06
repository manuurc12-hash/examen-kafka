import os

from pyspark.sql import SparkSession


BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
TOPIC = os.getenv("ALERT_TOPIC", "alertas-criticas")

spark = (
    SparkSession.builder.appName("KafkaConteoAlertas")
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
    raw.selectExpr("CAST(value AS STRING) AS json")
    .selectExpr("get_json_object(json, '$.sensor_id') AS sensor_id")
)

query = (
    datos.groupBy("sensor_id")
    .count()
    .writeStream.outputMode("complete")
    .format("console")
    .option("truncate", "false")
    .trigger(processingTime="5 seconds")
    .start()
)

query.awaitTermination()
