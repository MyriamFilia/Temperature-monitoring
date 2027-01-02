import random
import json
import time
import os
import sys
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

# Choix du scénario
scenario = os.getenv("SCENARIO", "normal")
if scenario not in ("normal", "hot", "duplicate", "late"):
    sys.exit(f"Scénario inconnu : {scenario} (choisir normal, hot, duplicate ou late)")

# Vérification de la livraison des messages
def delivery_report(err, msg):
    if err is not None:
        print("Erreur d'envoi :", err)
    else:
        print("Message confirmé :", msg.value().decode("utf-8"))

# Envoi d'une mesure à Kafka
def send(sensor_id, second, temperature_c):
    message = {
        "sensor_id": sensor_id,
        "event_time": datetime.fromtimestamp(
            second, timezone.utc
        ).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "temperature_c": temperature_c
    }
    producer.produce(
        topic,
        key=sensor_id,
        value=json.dumps(message),
        callback=delivery_report
    )

# Scénarios envoyés une seule fois au démarrage, puis les mesures normales suivent
start = int(time.time())
if scenario == "duplicate":
    # Deux fois le même message : Spark doit en compter un seul
    send("srv-test", start, 24.0)
    send("srv-test", start, 24.0)
elif scenario == "late":
    # Mesure datée de 10 minutes plus tôt : Spark doit l'ignorer
    send("srv-01", start - 600, 35.0)

# Génération continue des températures
while True:

    second = int(time.time())

    for sensor_id in sensors:
        if scenario == "hot" and sensor_id == "srv-01":
            temperature_c = round(random.uniform(34, 36), 1)
        else:
            temperature_c = round(random.uniform(22, 26), 1)

        send(sensor_id, second, temperature_c)

    # Attendre les confirmations de Kafka
    producer.flush()

    # Attendre la seconde suivante
    time.sleep(max(0, second + 1 - time.time()))
