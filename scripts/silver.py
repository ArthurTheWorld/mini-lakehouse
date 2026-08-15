from __future__ import annotations

import hashlib
import json
from pathlib import Path

import pandas as pd

ROOT = Path(__file__).resolve().parent.parent
BRONZE = ROOT / "bronze"
SILVER = ROOT / "silver"
CPF_SALT = "mini-lakehouse:lgpd"

CUSTOMER_SCHEMA = {
    "customer_id": "int64",
    "name": "string",
    "cpf_hash": "string",
    "email": "string",
    "city": "string",
    "created_at": "datetime64[ns]",
}

ORDER_SCHEMA = {
    "order_id": "int64",
    "customer_id": "int64",
    "product_id": "int64",
    "product_category": "string",
    "qty": "int64",
    "unit_price_brl": "float64",
    "order_date": "datetime64[ns]",
    "status": "string",
}

EVENT_SCHEMA = {
    "event_id": "string",
    "event_type": "string",
    "product_id": "int64",
    "ts": "datetime64[ns]",
    "device": "string",
    "browser": "string",
    "geo_country": "string",
}


def load_mongo_flat() -> pd.DataFrame:
    rows = []
    with open(BRONZE / "nosql" / "mongo_events.jsonl", encoding="utf-8") as fh:
        for line in fh:
            doc = json.loads(line)
            rows.append(
                {
                    "event_id": doc["_id"],
                    "event_type": doc["event_type"],
                    "product_id": doc["product_id"],
                    "ts": doc["ts"],
                    "device": doc.get("device"),
                    "browser": doc.get("browser"),
                    "geo_country": (doc.get("geo") or {}).get("country"),
                }
            )
    return pd.DataFrame(rows)


def main() -> None:
    SILVER.mkdir(parents=True, exist_ok=True)

    customers = pd.read_csv(BRONZE / "relational" / "customers.csv", dtype={"customer_id": "int64"})
    customers["cpf_hash"] = customers["cpf"].map(
        lambda c: hashlib.sha256((CPF_SALT + str(c)).encode()).hexdigest()[:16]
    )
    customers["created_at"] = pd.to_datetime(customers["created_at"])
    silver_customers = customers.drop(columns=["cpf"]).astype(CUSTOMER_SCHEMA)

    orders = pd.read_csv(BRONZE / "relational" / "orders.csv", dtype={"order_id": "int64"})
    orders["order_date"] = pd.to_datetime(orders["order_date"])
    silver_orders = orders.astype(ORDER_SCHEMA)

    events = load_mongo_flat()
    events["ts"] = pd.to_datetime(events["ts"])  # schema imposto na leitura (schema-on-read)
    silver_events = events.astype(EVENT_SCHEMA)

    silver_customers.to_parquet(SILVER / "customers.parquet")
    silver_orders.to_parquet(SILVER / "orders.parquet")
    silver_events.to_parquet(SILVER / "events.parquet")
    print(
        "silver pronta: schema imposto + coluna PII (cpf) minimizada/mascarada -> cpf_hash\n"
        "  customers {}, orders {}, events {}".format(
            len(silver_customers), len(silver_orders), len(silver_events)
        )
    )


if __name__ == "__main__":
    main()