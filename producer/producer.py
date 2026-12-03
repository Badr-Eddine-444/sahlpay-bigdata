import argparse
import json
import random
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path

from kafka import KafkaProducer


ROOT_DIR = Path(__file__).resolve().parent.parent
MERCHANTS_FILE = ROOT_DIR / "data" / "merchants.json"
TOPIC = "transactions"
BOOTSTRAP_SERVERS = "localhost:29092"

TRANSACTION_TYPES = ["P2M", "P2P", "BILL_PAY", "TOPUP"]
CHANNELS = ["APP_ANDROID", "APP_IOS", "USSD", "QR_CODE"]
STATUSES = ["COMPLETED", "FAILED", "PENDING"]
CITIES = ["Casablanca", "Rabat", "Marrakech", "Tanger", "Fès", "Agadir"]


def load_merchants():
    with MERCHANTS_FILE.open("r", encoding="utf-8") as file:
        return [json.loads(line) for line in file if line.strip()]


def generate_transaction(merchants):
    tx_type = random.choice(TRANSACTION_TYPES)
    payer_wallet = f"W_{random.randint(1, 5000):05d}"

    if tx_type == "P2M":
        merchant = random.choice(merchants)
        payee_id = merchant["merchant_id"]
        city = merchant["city"]
    else:
        payee_id = f"W_{random.randint(1, 5000):05d}"
        city = random.choice(CITIES)

    return {
        "tx_id": str(uuid.uuid4()),
        "type": tx_type,
        "payer_wallet": payer_wallet,
        "payee_id": payee_id,
        "device_id": f"DEV_{random.randint(1, 2500):04d}",
        "city": city,
        "channel": random.choice(CHANNELS),
        "status": random.choice(STATUSES),
        "amount_mad": round(random.uniform(5, 15000), 2),
        "event_time": datetime.now(timezone.utc).isoformat()
    }


def main():
    parser = argparse.ArgumentParser(description="SahlPay Kafka Producer")
    parser.add_argument("--rate", type=float, default=20,
                        help="Nombre de transactions par seconde (défaut: 20)")
    parser.add_argument("--max-events", type=int, default=None,
                        help="Nombre maximal de transactions (optionnel)")
    args = parser.parse_args()

    if args.rate <= 0:
        parser.error("--rate doit être supérieur à 0")

    merchants = load_merchants()
    print(f"{len(merchants)} commerçants chargés.")

    producer = KafkaProducer(
        bootstrap_servers=BOOTSTRAP_SERVERS,
        key_serializer=lambda key: key.encode("utf-8"),
        value_serializer=lambda value: json.dumps(
            value, ensure_ascii=False
        ).encode("utf-8")
    )

    print(f"SahlPay Producer démarré : {args.rate} transactions/seconde")

    count = 0
    delay = 1 / args.rate

    try:
        while args.max_events is None or count < args.max_events:
            transaction = generate_transaction(merchants)

            producer.send(
                TOPIC,
                key=transaction["payer_wallet"],
                value=transaction
            )

            count += 1
            print(f"[{count}] Transaction envoyée : {transaction['tx_id']}")

            time.sleep(delay)

        producer.flush()
        print(f"{count} transactions envoyées avec succès.")

    except KeyboardInterrupt:
        print("\nArrêt du producteur.")

    finally:
        producer.flush()
        producer.close()


if __name__ == "__main__":
    main()
