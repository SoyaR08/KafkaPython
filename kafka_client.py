from confluent_kafka.admin import AdminClient, NewTopic
from confluent_kafka import Producer, Consumer
from config import BROKERS, IMGS, IMG_PATH
from datetime import datetime
from pathlib import Path
import socket
import json
import base64

# Archivo que interacturá con Kafka

def getAdminClient():
    admin_client = AdminClient({'bootstrap.servers': BROKERS})
    return admin_client

def show_cluster_info(admin):

    # Obtener metadatos completos del clúster
    cluster_metadata = admin.list_topics(timeout=10)

    print("=== Brokers del clúster ===")
    for broker_id, broker in cluster_metadata.brokers.items():
        print(f"Broker ID: {broker_id}, Host: {broker.host}, Port: {broker.port}")

    # Identificar el controller activo
    controller_id = cluster_metadata.controller_id
    controller = cluster_metadata.brokers[controller_id]

    print("\n=== Controller activo ===")
    print(f"Broker ID: {controller_id}, Host: {controller.host}, Port: {controller.port}")

def create_topics(admin_client):
    topics = [
        NewTopic("demo-topic-csv", num_partitions=6, replication_factor=2),
        NewTopic("demo-topic-img", num_partitions=3, replication_factor=2)
    ]

    fs = admin_client.create_topics(topics)

    for topic, future in fs.items():
        try:
            future.result()
            print(f"Topic '{topic}' creado correctamente.")
        except Exception as e:
            print(f"Error al crear '{topic}': {e}")

def create_producer():

    conf = {
        "bootstrap.servers": BROKERS,
        "client.id": socket.gethostname()
    }

    producer = Producer(conf)

    return producer

def create_consumer(topic_name, group_id):

    consumer_conf = {
        "bootstrap.servers": BROKERS,
        "group.id": group_id,
        "auto.offset.reset": "earliest"
    }

    consumer = Consumer(consumer_conf)
    consumer.subscribe([topic_name])

    return consumer

def send_csv_messages(producer, topic, messages):

    key = "IloveCSV"
    i = 1
    for line in messages:
        # Para que no se mande el header como mensaje
        if i == 1:
            i += 1
            continue

        producer.produce(
            topic=topic,
            key=key,
            value=f"aqi,station_id,station_name,timestamp_iso,temperature_c\n{line}" 
            # Esto de aquí se usará luego para obtener los mensajes leídos en el consumidor y guardarlos en un csv
        )

    return producer.flush()

def read_csv_messages(consumer):
    print("Leyendo mensajes csv...")

    messages = []

    for _ in range(10):
        msg = consumer.poll(1.0)

        if msg is None:
            continue

        if msg.error():
            print(f"Error: {msg.error()}")
        else:
            messages.append(msg.value().decode('utf-8'))
            # print(msg.value().decode('utf-8'))

    consumer.close()
    return messages if len(messages) > 0 else None

def send_img_messages(producer):

    key = "IloveIMG"

    print(len(IMGS))

    for img in IMGS:

        with open(f"{IMG_PATH}{img}", "rb") as f:
            img_bytes = f.read()

        payload = {
            "timestamp": datetime.now().isoformat(),
            "format": Path(img).suffix.replace(".", ""),
            "image_base64": base64.b64encode(img_bytes).decode("utf-8")
        }

        producer.produce(
            topic="demo-topic-img",
            key=key,
            value=json.dumps(payload)
        )


    return producer.flush()

def read_img_messages(consumer):
    print("Leyendo mensajes img...")

    messages = []

    for _ in range(10):
        msg = consumer.poll(1.0)

        if msg is None:
            continue

        if msg.error():
            print(f"Error: {msg.error()}")
        else:

            data = json.loads(msg.value().decode('utf-8'))

            img_bytes = base64.b64decode(data["image_base64"])

            messages.append(img_bytes)
            # print(img_bytes)

    consumer.close()
    return messages if len(messages) > 0 else None