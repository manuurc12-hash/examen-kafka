import json
import os

from kafka import KafkaConsumer
from pymongo import MongoClient


BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
MONGO_URI = os.getenv("MONGO_URI", "mongodb://localhost:27017")
ALERT_TOPIC = os.getenv("ALERT_TOPIC", "alertas-criticas")

mongo = MongoClient(MONGO_URI)
coleccion = mongo["invernadero"]["alertas_temperatura"]

consumer = KafkaConsumer(
    ALERT_TOPIC,
    bootstrap_servers=BOOTSTRAP_SERVERS,
    group_id="grupo-alertas-mongodb",
    auto_offset_reset="earliest",
    value_deserializer=lambda value: json.loads(value.decode("utf-8")),
)

print("Guardando alertas criticas...")
for mensaje in consumer:
    dato = mensaje.value
    if dato["temperatura"] <= 30:
        continue
    coleccion.insert_one(dato)
    print(f"Guardado: {dato}")
