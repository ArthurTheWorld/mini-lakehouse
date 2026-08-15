from __future__ import annotations

import json
import random
from datetime import datetime, timedelta
from pathlib import Path

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parent.parent
REL = ROOT / "sources" / "relational"
NOSQL = ROOT / "sources" / "nosql"
SEED = 42

random.seed(SEED)
np.random.seed(SEED)

CITIES = ["Brasilia", "Sao Paulo", "Rio de Janeiro", "Belo Horizonte", "Curitiba"]
CATEGORIES = ["skincare", "cosmeticos", "perfumaria", "cabelos", "maquiagem"]
STATUS = ["concluido", "pendente", "cancelado", "reembolsado"]


def gen_customers(n: int = 1200) -> None:
    rows = []
    for i in range(1, n + 1):
        rows.append(
            {
                "customer_id": i,
                "name": f"Cliente {i}",
                "cpf": f"{random.randint(100000000, 999999999):09d}",
                "email": f"cliente{i}@example.com",
                "city": random.choice(CITIES),
                "created_at": (
                    datetime(2025, 6, 1) + timedelta(days=random.randint(0, 400))
                ).strftime("%Y-%m-%d"),
            }
        )
    pd.DataFrame(rows).to_csv(REL / "customers.csv", index=False)


def gen_orders(n: int = 50000) -> None:
    start = datetime(2025, 6, 1)
    rows = []
    for i in range(1, n + 1):
        ts = start + timedelta(minutes=random.randint(0, 400 * 24 * 60))
        rows.append(
            {
                "order_id": i,
                "customer_id": random.randint(1, 1200),
                "product_id": random.randint(1, 300),
                "product_category": random.choice(CATEGORIES),
                "qty": random.randint(1, 5),
                "unit_price_brl": round(random.uniform(19.9, 399.9), 2),
                "order_date": ts.strftime("%Y-%m-%d %H:%M:%S"),
                "status": random.choice(STATUS),
            }
        )
    pd.DataFrame(rows).to_csv(REL / "orders.csv", index=False)


def gen_mongo_events(n: int = 20000) -> None:
    devices = ["web", "mobile", "app"]
    browsers = ["chrome", "safari", "firefox", "edge"]
    locations = ["BR", "US", "AR", "MX"]
    with open(NOSQL / "mongo_events.jsonl", "w") as fh:
        for i in range(1, n + 1):
            doc = {
                "_id": f"evt_{i:06d}",
                "event_type": random.choice(["view", "click", "add_to_cart", "purchase"]),
                "product_id": random.randint(1, 300),
                "ts": (
                    datetime(2025, 6, 1) + timedelta(minutes=random.randint(0, 400 * 24 * 60))
                ).isoformat(),
                "device": random.choice(devices),
            }
            if random.random() < 0.6:
                doc["browser"] = random.choice(browsers)
            if random.random() < 0.4:
                doc.setdefault("session", {})["user_agent"] = f"Mozilla/5.0 {random.choice(browsers)}"
            if random.random() < 0.3:
                doc["geo"] = {"country": random.choice(locations)}
            if random.random() < 0.2:
                doc["dimensions"] = {"resolution": f"{random.choice([1920, 1366, 1440])}x900"}
            fh.write(json.dumps(doc, ensure_ascii=False) + "\n")


def main() -> None:
    REL.mkdir(parents=True, exist_ok=True)
    NOSQL.mkdir(parents=True, exist_ok=True)
    gen_customers()
    gen_orders()
    gen_mongo_events()
    print("sources criadas: relational/customers.csv, relational/orders.csv, nosql/mongo_events.jsonl")


if __name__ == "__main__":
    main()