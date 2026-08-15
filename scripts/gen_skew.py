from __future__ import annotations

import json
import random
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
SRC = ROOT / "sources" / "relational"


def gen_skew(n: int = 400_000) -> None:
    random.seed(7)
    rows = []
    for i in range(1, n + 1):
        bucket = "LOJA_A" if random.random() < 0.9 else f"LOJA_{random.randint(2, 20):02d}"
        rows.append({"event_id": i, "store": bucket, "amount": round(random.uniform(1, 100), 2)})
    import pandas as pd

    pd.DataFrame(rows).to_csv(SRC / "skew_events.csv", index=False)


if __name__ == "__main__":
    gen_skew()
    print("skew_events.csv gerado com ~90% das linhas em LOJA_A")