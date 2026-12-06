import json
import os
import random
import time

from kafka import KafkaProducer


BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
TOPIC = os.getenv("IOT_TOPIC", "telemetria-iot")

producer = KafkaProducer(
    bootstrap_servers=BOOTSTRAP_SERVERS,
    value_serializer=lambda value: json.dumps(value).encode("utf-8"),
)

sensor_ids = ["S-01", "S-02", "S-03", "S-04"]

print("Enviando telemetria IoT...")
try:
    while True:
        mensaje = {
            "sensor_id": random.choice(sensor_ids),
            "temperatura": round(random.uniform(15, 38), 2),
        }
        producer.send(TOPIC, value=mensaje)
        producer.flush()
        print(f"Enviado: {mensaje}")
        time.sleep(2)
except KeyboardInterrupt:
    print("Productor IoT detenido.")
finally:
    producer.close()
