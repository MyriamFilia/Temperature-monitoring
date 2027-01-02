import random
import json
import time
import os
from datetime import datetime, timezone
from confluent_kafka import Producer

# Configuration du producteur Kafka
producer = Producer({
    "bootstrap.servers": os.environ["KAFKA_BOOTSTRAP"],
    "enable.idempotence": True
})

# Nom du topic Kafka
topic = "temperature-readings"

# Liste des trois capteurs
sensors = ["srv-01", "srv-02", "srv-03"]
scenario = os.getenv("SCENARIO", "normal")
# Vérification de la livraison des messages
def delivery_report(err, msg):
    if err is not None:
        print("Erreur d'envoi :", err)
    else:
        print("Message confirmé :", msg.value().decode("utf-8"))

# Génération continue des températures
while True:

    second = int(time.time())
    event_time = datetime.fromtimestamp(
        second, timezone.utc
    ).strftime("%Y-%m-%dT%H:%M:%SZ")

    for sensor_id in sensors:
        if scenario == "hot" and sensor_id == "srv-01":
            temperature_c = round(random.uniform(34, 36), 1)
        else:
            temperature_c = round(random.uniform(22, 26), 1)

        message = {
            "sensor_id": sensor_id,
            "event_time": event_time,
            "temperature_c": temperature_c
        }

        # Envoi du message à Kafka
        producer.produce(
            topic,
            key=sensor_id,
            value=json.dumps(message),
            callback=delivery_report
        )

    # Attendre les confirmations de Kafka
    producer.flush()

    # Attendre la seconde suivante
    time.sleep(max(0, second + 1 - time.time()))