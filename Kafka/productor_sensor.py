import json
import os
import random
import time
from datetime import datetime

from kafka import KafkaProducer


BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
TOPIC = os.getenv("RAW_TOPIC", "telemetria-bruta")

producer = KafkaProducer(
    bootstrap_servers=BOOTSTRAP_SERVERS,
    value_serializer=lambda value: json.dumps(value).encode("utf-8"),
)

sensor_ids = ["S-01", "S-02", "S-03", "S-04"]

print("Enviando telemetria bruta...")
try:
    while True:
        mensaje = {
            "sensor_id": random.choice(sensor_ids),
            "temperatura": round(random.uniform(15, 38), 2),
            "timestamp": datetime.now().isoformat(),
        }
        producer.send(TOPIC, value=mensaje)
        producer.flush()
        print(f"Enviado: {mensaje}")
        time.sleep(1)
except KeyboardInterrupt:
    print("Productor de sensores detenido.")
finally:
    producer.close()
