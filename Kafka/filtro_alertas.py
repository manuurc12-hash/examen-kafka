import json
import os

from kafka import KafkaConsumer, KafkaProducer


BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
RAW_TOPIC = os.getenv("RAW_TOPIC", "telemetria-bruta")
ALERT_TOPIC = os.getenv("ALERT_TOPIC", "alertas-criticas")

consumer = KafkaConsumer(
    RAW_TOPIC,
    bootstrap_servers=BOOTSTRAP_SERVERS,
    group_id="grupo-filtro-alertas",
    auto_offset_reset="earliest",
    value_deserializer=lambda value: json.loads(value.decode("utf-8")),
)

producer = KafkaProducer(
    bootstrap_servers=BOOTSTRAP_SERVERS,
    value_serializer=lambda value: json.dumps(value).encode("utf-8"),
)

print("Filtrando alertas criticas...")
try:
    for mensaje in consumer:
        dato = mensaje.value
        if dato["temperatura"] > 30:
            producer.send(ALERT_TOPIC, value=dato)
            producer.flush()
            print(f"Alerta publicada: {dato}")
        else:
            print(f"Descartado: {dato}")
except KeyboardInterrupt:
    print("Filtro de alertas detenido.")
finally:
    producer.close()
    consumer.close()
