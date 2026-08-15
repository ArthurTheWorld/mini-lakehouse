from __future__ import annotations

from pathlib import Path

import pandas as pd

ROOT = Path(__file__).resolve().parent.parent
SILVER = ROOT / "silver"
GOLD = ROOT / "gold"


def main() -> None:
    GOLD.mkdir(parents=True, exist_ok=True)

    customers = pd.read_parquet(SILVER / "customers.parquet")
    orders = pd.read_parquet(SILVER / "orders.parquet")

    dim_customer = customers[["customer_id", "name", "email", "city", "created_at"]].copy()
    dim_product = (
        orders[["product_id", "product_category"]]
        .drop_duplicates(subset=["product_id"])
        .sort_values("product_id")
        .reset_index(drop=True)
    )
    dim_product["product_name"] = "Produto " + dim_product["product_id"].astype(str)

    fact_orders = orders[
        ["order_id", "customer_id", "product_id", "qty", "unit_price_brl", "order_date", "status"]
    ].copy()
    fact_orders["net_value_brl"] = fact_orders["qty"] * fact_orders["unit_price_brl"]

    dim_customer.to_parquet(GOLD / "dim_customer.parquet")
    dim_product.to_parquet(GOLD / "dim_product.parquet")
    fact_orders.to_parquet(GOLD / "fact_orders.parquet")
    print(
        "gold (Star Schema) pronta: dim_customer {}, dim_product {}, fact_orders {}".format(
            len(dim_customer), len(dim_product), len(fact_orders)
        )
    )


if __name__ == "__main__":
    main()