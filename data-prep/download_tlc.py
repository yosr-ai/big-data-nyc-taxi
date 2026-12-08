#!/usr/bin/env python3
"""
F01 - Acquisition officielle des données NYC Taxi TLC (Janvier, Février, Mars 2025)
et génération du manifeste d'audit (tailles, empreintes SHA-256, schéma Parquet).
"""
import argparse
import hashlib
import json
from datetime import datetime, timezone
from pathlib import Path
import requests
import pyarrow.parquet as pq

TLC_BASE_URL = "https://d37ci6vzurychx.cloudfront.net"

FILES_TO_DOWNLOAD = {
    "2025-01": f"{TLC_BASE_URL}/trip-data/yellow_tripdata_2025-01.parquet",
    "2025-02": f"{TLC_BASE_URL}/trip-data/yellow_tripdata_2025-02.parquet",
    "2025-03": f"{TLC_BASE_URL}/trip-data/yellow_tripdata_2025-03.parquet",
}
ZONE_LOOKUP_URL = f"{TLC_BASE_URL}/misc/taxi_zone_lookup.csv"
DICTIONARY_URL = "https://www.nyc.gov/assets/tlc/downloads/pdf/data_dictionary_trip_records_yellow.pdf"


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


def download_file(url: str, dest: Path, force: bool = False) -> None:
    if dest.exists() and not force:
        print(f"[SKIP] Déjà présent : {dest}")
        return
    dest.parent.mkdir(parents=True, exist_ok=True)
    print(f"[GET] {url} -> {dest}")
    with requests.get(url, stream=True, timeout=120) as r:
        r.raise_for_status()
        with dest.open("wb") as f:
            for chunk in r.iter_content(chunk_size=1024 * 1024):
                if chunk:
                    f.write(chunk)
    print(f"[OK] Téléchargé : {dest} ({dest.stat().st_size / (1024 * 1024):.2f} Mo)")


def main() -> None:
    parser = argparse.ArgumentParser(description="Téléchargement officiel NYC TLC 2025 + manifeste")
    parser.add_argument("--raw-dir", default="/workspace/data/raw", help="Répertoire de destination")
    parser.add_argument("--force", action="store_true", help="Forcer le re-téléchargement")
    args = parser.parse_args()

    raw_dir = Path(args.raw_dir)
    raw_dir.mkdir(parents=True, exist_ok=True)

    zone_path = raw_dir / "taxi_zone_lookup.csv"
    download_file(ZONE_LOOKUP_URL, zone_path, force=args.force)

    manifest = {
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "provider": "New York City Taxi & Limousine Commission (TLC)",
        "portal": "https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page",
        "dictionary_url": DICTIONARY_URL,
        "license_notice": "Données officielles NYC TLC soumises aux conditions de réutilisation NYC Open Data. Ne pas redistribuer comme propriété du groupe.",
        "zone_lookup": {
            "file": zone_path.name,
            "url": ZONE_LOOKUP_URL,
            "size_bytes": zone_path.stat().st_size,
            "sha256": sha256_file(zone_path),
        },
        "parquet_files": [],
    }

    for month, url in FILES_TO_DOWNLOAD.items():
        dest = raw_dir / f"yellow_tripdata_{month}.parquet"
        download_file(url, dest, force=args.force)

        pf = pq.ParquetFile(dest)
        schema_cols = [
            {"name": field.name, "type": str(field.type)}
            for field in pf.schema_arrow
        ]
        manifest["parquet_files"].append({
            "month": month,
            "split": "train_historical" if month in ("2025-01", "2025-02") else "replay_evaluation",
            "file": dest.name,
            "url": url,
            "size_bytes": dest.stat().st_size,
            "sha256": sha256_file(dest),
            "num_rows": pf.metadata.num_rows,
            "num_row_groups": pf.metadata.num_row_groups,
            "columns": schema_cols,
        })

    manifest_path = raw_dir / "manifest.json"
    manifest_path.write_text(json.dumps(manifest, indent=2, ensure_ascii=False), encoding="utf-8")
    print(f"[DONE] Manifeste écrit : {manifest_path}")


if __name__ == "__main__":
    main()
