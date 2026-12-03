import json
import random
import uuid
from datetime import datetime, timezone
from pathlib import Path

# Reproductibilité des données
random.seed(42)

# Chemins du projet
ROOT_DIR = Path(__file__).resolve().parent.parent
DATA_DIR = ROOT_DIR / "data"

MERCHANTS_FILE = DATA_DIR / "merchants.json"
TRANSACTIONS_FILE = DATA_DIR / "transactions_batch.json"

# Référentiels
CITIES = [
    "Casablanca", "Rabat", "Marrakech",
    "Tanger", "Fès", "Agadir"
]

CATEGORIES = [
    "Alimentation", "Carburant", "Restauration",
    "Télécom", "E-commerce", "Pharmacie"
]

TRANSACTION_TYPES = ["P2M", "P2P", "BILL_PAY", "TOPUP"]
CHANNELS = ["APP_ANDROID", "APP_IOS", "USSD", "QR_CODE"]
STATUSES = ["COMPLETED", "FAILED", "PENDING"]


def generate_merchants():
    merchants = []

    for i in range(1, 301):
        merchant = {
            "merchant_id": f"M_{i:04d}",
            "name": f"Merchant_{i:04d}",
            "city": random.choice(CITIES),
            "category": random.choice(CATEGORIES),
            "latitude": round(random.uniform(27.0, 35.9), 6),
            "longitude": round(random.uniform(-13.0, -1.0), 6)
        }
        merchants.append(merchant)

    with MERCHANTS_FILE.open("w", encoding="utf-8") as file:
        for merchant in merchants:
            file.write(json.dumps(merchant, ensure_ascii=False) + "\n")

    return merchants


def generate_transactions(merchants):
    transactions = []
    used_ids = []

    for i in range(50000):
        tx_type = random.choice(TRANSACTION_TYPES)
        payer_wallet = f"W_{random.randint(1, 5000):05d}"

        if tx_type == "P2M":
            merchant = random.choice(merchants)
            payee_id = merchant["merchant_id"]
            city = merchant["city"]
        else:
            payee_id = f"W_{random.randint(1, 5000):05d}"
            city = random.choice(CITIES)

        transaction = {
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

        # Environ 1 % de montants anormaux
        if random.random() < 0.01:
            transaction["amount_mad"] = random.choice([0, -random.uniform(1, 500)])

        # Environ 1 % de doublons volontaires
        if transactions and random.random() < 0.01:
            transaction["tx_id"] = random.choice(used_ids)

        used_ids.append(transaction["tx_id"])
        transactions.append(transaction)

    with TRANSACTIONS_FILE.open("w", encoding="utf-8") as file:
        for transaction in transactions:
            file.write(json.dumps(transaction, ensure_ascii=False) + "\n")

    return transactions


if __name__ == "__main__":
    DATA_DIR.mkdir(parents=True, exist_ok=True)

    print("Génération des commerçants...")
    merchants = generate_merchants()

    print("Génération des transactions...")
    transactions = generate_transactions(merchants)

    print(f"{len(merchants)} commerçants générés.")
    print(f"{len(transactions)} transactions générées.")
    print(f"Fichier commerçants : {MERCHANTS_FILE}")
    print(f"Fichier transactions : {TRANSACTIONS_FILE}")
