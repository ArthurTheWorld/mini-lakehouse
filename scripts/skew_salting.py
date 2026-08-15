from __future__ import annotations

import zlib
from collections import Counter
from pathlib import Path

import pandas as pd

ROOT = Path(__file__).resolve().parent.parent
SRC = ROOT / "sources" / "relational" / "skew_events.csv"
N_WORKERS = 8


def bucket_hash(value: str, modulo: int) -> int:
    return zlib.crc32(value.encode()) % modulo


def partition_counts(df: pd.DataFrame, key: str) -> Counter:
    return Counter(bucket_hash(row, N_WORKERS) for row in df[key])


def report(title: str, counts: Counter) -> None:
    total = sum(counts.values())
    share = max(counts.values()) / total * 100
    print(f"{title}: {share:.0f}% das linhas em 1 worker (todos os workers: {dict(sorted(counts.items()))})")


def main() -> None:
    df = pd.read_csv(SRC)

    report("SEM salting  | chave=store", partition_counts(df, "store"))
    df["salted"] = df["store"].astype(str) + "_" + (df["event_id"] % 100).astype(str)
    report("COM salting  | chave=store_salt", partition_counts(df, "salted"))


if __name__ == "__main__":
    main()