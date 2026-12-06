import json
import os
from datetime import datetime

from kafka import KafkaConsumer
from pymongo import MongoClient


BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
MONGO_URI = os.getenv("MONGO_URI", "mongodb://localhost:27017")
TOPIC = os.getenv("IOT_TOPIC", "telemetria-iot")

sensores_info = {
    "S-01": {"ubicacion": "Invernadero Norte", "responsable": "Ana"},
    "S-02": {"ubicacion": "Invernadero Sur", "responsable": "Pedro"},
    "S-03": {"ubicacion": "Almacen Semillas", "responsable": "Laura"},
    "S-04": {"ubicacion": "Zona de Cuarentena", "responsable": "Marc"},
}

mongo = MongoClient(MONGO_URI)
coleccion = mongo["invernadero"]["telemetria_enriquecida"]

consumer = KafkaConsumer(
    TOPIC,
    bootstrap_servers=BOOTSTRAP_SERVERS,
    group_id="grupo-invernadero",
    auto_offset_reset="earliest",
    value_deserializer=lambda value: json.loads(value.decode("utf-8")),
)

print("Esperando telemetria para enriquecer...")
for mensaje in consumer:
    dato = mensaje.value
    metadatos = sensores_info[dato["sensor_id"]]
    documento = {
        **dato,
        **metadatos,
        "timestamp": datetime.now().isoformat(),
    }
    coleccion.insert_one(documento)
    print(f"Guardado: {documento}")
