# Practicas de Apache Kafka

Repositorio: https://github.com/manuurc12-hash/examen-kafka

Proyecto con Docker Compose y scripts Python para las tres actividades del modulo.

## Requisitos

- Docker y Docker Compose
- Java para PySpark
- Python 3.12
- Java 11 o 17 para PySpark

## Entorno Python

```bash
source $HOME/.local/bin/env
uv python install 3.12
uv venv --python 3.12 --clear .venv
source .venv/bin/activate
pip install -r Kafka/requirements.txt
```

## Inicio

```bash
docker compose up -d
.venv/bin/python -m pip install -r requirements.txt
```

Si Kafka tarda en iniciar, espera unos segundos antes de crear los topics.

## Crear topics

```bash
docker exec -it kafka-broker-1 bash
kafka-topics --bootstrap-server kafka-broker-1:9092 --create --topic telemetria-iot --partitions 1
kafka-topics --bootstrap-server kafka-broker-1:9092 --create --topic telemetria-bruta --partitions 1
kafka-topics --bootstrap-server kafka-broker-1:9092 --create --topic alertas-criticas --partitions 1
exit
```

## Actividad 1

Terminal 1:

```bash
.venv/bin/python Kafka/productor_iot.py
```

Terminal 2:

```bash
.venv/bin/python Kafka/consumidor_iot.py
```

Comprueba los documentos en MongoDB:

```bash
docker exec -it mongodb mongosh invernadero --eval 'db.telemetria_enriquecida.find().limit(10).pretty()'
```

## Actividad 2

Abre tres terminales desde la raiz del proyecto:

```bash
.venv/bin/python Kafka/productor_sensor.py
.venv/bin/python Kafka/filtro_alertas.py
.venv/bin/python Kafka/consumidor_mongodb.py
```

Comprueba las alertas:

```bash
docker exec -it mongodb mongosh invernadero --eval 'db.alertas_temperatura.find().pretty()'
```

## Actividad 3

Ejecuta con el conector de Kafka:

```bash
.venv/bin/spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 Kafka/spark_conteo.py
.venv/bin/spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 Kafka/spark_ventana.py
```

El segundo comando necesita ejecutar cada script en una terminal distinta.
