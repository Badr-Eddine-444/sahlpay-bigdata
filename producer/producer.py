import json
import time
import random
from datetime import datetime, timezone

from kafka import KafkaProducer

# Connexion à Kafka
producer = KafkaProducer(
    bootstrap_servers="localhost:29092",
    value_serializer=lambda value: json.dumps(value).encode("utf-8")
)

print("SahlPay Producer démarré...")

merchants = ["CASABLANCA", "RABAT", "MARRAKECH", "FES"]
accounts = ["ACC001", "ACC002", "ACC003", "ACC004"]

try:
    for i in range(1, 11):
        transaction = {
            "transaction_id": f"TX{i:03d}",
            "account_id": random.choice(accounts),
            "amount": round(random.uniform(50, 5000), 2),
            "currency": "MAD",
            "merchant": random.choice(merchants),
            "status": "SUCCESS",
            "timestamp": datetime.now(timezone.utc).isoformat()
        }

        producer.send("transactions", value=transaction)
        print("Transaction envoyée :", transaction)

        time.sleep(1)

    producer.flush()
    print("10 transactions envoyées avec succès.")

except KeyboardInterrupt:
    print("Arrêt du producteur.")

finally:
    producer.close()
