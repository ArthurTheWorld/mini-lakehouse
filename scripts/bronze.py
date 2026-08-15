from __future__ import annotations

import hashlib
import json
import shutil
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
SRC = ROOT / "sources"
BRONZE = ROOT / "bronze"


def sha256(path: Path) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as fh:
        for chunk in iter(lambda: fh.read(65536), b""):
            h.update(chunk)
    return h.hexdigest()


def main() -> None:
    manifest = []
    for rel in SRC.rglob("*"):
        if not rel.is_file():
            continue
        dest = BRONZE / rel.relative_to(SRC)
        dest.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(rel, dest)
        manifest.append({"file": str(rel.relative_to(SRC)), "sha256": sha256(dest)})
    (BRONZE / "manifest.json").write_text(
        json.dumps(manifest, indent=2, ensure_ascii=False), encoding="utf-8"
    )
    print(f"bronze carregada fiel (n={len(manifest)} arquivos + manifest.json)")


if __name__ == "__main__":
    main()