#!/usr/bin/env python3
"""
F02 - Conversion reproductible Parquet -> CSV normalisé UTF-8 + contrôle qualité
+ gestion explicite du fuseau America/New_York (DST) + génération du calendrier explicite (T03/T04).

Contrat des colonnes en sortie :
pickup_datetime,dropoff_datetime,PULocationID,DOLocationID,trip_distance
- pickup_datetime, dropoff_datetime : YYYY-MM-DD HH:MM:SS (heure locale America/New_York)
- PULocationID, DOLocationID : identifiants entiers de zones TLC
- trip_distance : distance en miles (float >= 0)
"""
import argparse
import csv
import json
from collections import Counter
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

import pandas as pd
import pyarrow.parquet as pq

NY_TZ = ZoneInfo("America/New_York")

REQUIRED_COLUMNS = [
    "tpep_pickup_datetime",
    "tpep_dropoff_datetime",
    "PULocationID",
    "DOLocationID",
    "trip_distance",
]

TIER_LIMITS = {
    "small": 10_000,
    "medium": 100_000,
    "large": 500_000,
    "full": None,
}


def load_valid_zones(zone_lookup_path: Path) -> set[int]:
    if not zone_lookup_path.exists():
        raise FileNotFoundError(f"Fichier taxi_zone_lookup.csv introuvable : {zone_lookup_path}")
    df = pd.read_csv(zone_lookup_path)
    # Exclure les zones explicitement inconnues (264/265 = Unknown/NV) si souhaité, ou documenter :
    # Ici nous acceptons 1..263 (zones géographiques connues) et comptons 264/265 dans unknown_zone
    valid = set(
        int(z)
        for z in df["LocationID"].dropna().astype(int).tolist()
        if 1 <= int(z) <= 263
    )
    return valid


def is_valid_ny_local_time(dt_naive: datetime) -> bool:
    """
    Vérifie qu'une heure locale America/New_York existe réellement (gère le passage
    à l'heure d'été du 9 mars 2025 à 02:00 -> 03:00 où 02:00..02:59 n'existe pas).
    """
    if dt_naive is None:
        return False
    dt0 = dt_naive.replace(tzinfo=NY_TZ, fold=0)
    # Round-trip UTC -> NY : si l'heure locale change, c'est un créneau inexistant (spring-forward gap)
    rt = dt0.astimezone(ZoneInfo("UTC")).astimezone(NY_TZ)
    return (
        rt.year == dt_naive.year
        and rt.month == dt_naive.month
        and rt.day == dt_naive.day
        and rt.hour == dt_naive.hour
        and rt.minute == dt_naive.minute
        and rt.second == dt_naive.second
    )


def process_parquet_files(
    files_with_expected_months: list[tuple[Path, str]],
    allowed_months: set[str],
    valid_zones: set[int],
    output_csv: Path,
    max_rows_per_file: int | None,
    seed: int = 42,
) -> tuple[dict, set[tuple[str, int, int]], set[int]]:
    """
    Convertit une liste de fichiers Parquet vers un CSV normalisé déterministe.
    Retourne (rapport_qualité, ensemble_(date, day_of_week, hour)_couverts, zones_actives).
    """
    stats = Counter()
    covered_date_hours: set[tuple[str, int, int]] = set()
    active_zones: set[int] = set()
    seen_records: set[tuple[str, str, int, int, str]] = set()

    output_csv.parent.mkdir(parents=True, exist_ok=True)

    with output_csv.open("w", newline="", encoding="utf-8") as f_out:
        writer = csv.writer(f_out)
        writer.writerow([
            "pickup_datetime",
            "dropoff_datetime",
            "PULocationID",
            "DOLocationID",
            "trip_distance",
        ])

        for parquet_path, expected_month in files_with_expected_months:
            if not parquet_path.exists():
                raise FileNotFoundError(f"Fichier Parquet absent : {parquet_path}")

            pf = pq.ParquetFile(parquet_path)
            col_names = set(pf.schema_arrow.names)
            missing_cols = [c for c in REQUIRED_COLUMNS if c not in col_names]
            if missing_cols:
                raise ValueError(f"Schéma invalide dans {parquet_path} : colonnes manquantes {missing_cols}")

            read_rows = 0
            for batch in pf.iter_batches(batch_size=50_000, columns=REQUIRED_COLUMNS):
                df = batch.to_pandas()
                if max_rows_per_file is not None:
                    remaining = max_rows_per_file - read_rows
                    if remaining <= 0:
                        break
                    if len(df) > remaining:
                        df = df.iloc[:remaining]
                read_rows += len(df)

                for row in df.itertuples(index=False):
                    stats["total_rows_read"] += 1
                    pu_dt_raw, do_dt_raw, pu_loc, do_loc, dist = row

                    # 1. Dates lisibles
                    if pd.isna(pu_dt_raw) or pd.isna(do_dt_raw):
                        stats["rejected_unreadable_date"] += 1
                        continue
                    try:
                        pu_dt = pd.Timestamp(pu_dt_raw).to_pydatetime().replace(microsecond=0)
                        do_dt = pd.Timestamp(do_dt_raw).to_pydatetime().replace(microsecond=0)
                    except Exception:
                        stats["rejected_unreadable_date"] += 1
                        continue

                    # 2. Validation fuseau America/New_York (DST spring-forward 2025-03-09 02h)
                    if not is_valid_ny_local_time(pu_dt) or not is_valid_ny_local_time(do_dt):
                        stats["rejected_dst_nonexistent"] += 1
                        continue

                    # 3. Séparation temporelle stricte (anti-fuite)
                    ym = f"{pu_dt.year:04d}-{pu_dt.month:02d}"
                    if ym not in allowed_months or ym != expected_month:
                        stats["rejected_out_of_period"] += 1
                        continue

                    # 4. Durée négative
                    if do_dt < pu_dt:
                        stats["rejected_negative_duration"] += 1
                        continue

                    # 5. Zone valide
                    if pd.isna(pu_loc) or pd.isna(do_loc):
                        stats["rejected_unknown_zone"] += 1
                        continue
                    try:
                        pu_id = int(pu_loc)
                        do_id = int(do_loc)
                    except (TypeError, ValueError):
                        stats["rejected_unknown_zone"] += 1
                        continue

                    if pu_id not in valid_zones:
                        stats["rejected_unknown_zone"] += 1
                        continue

                    # 6. Distance valide
                    if pd.isna(dist):
                        dist_str = ""
                        stats["neutralized_missing_distance"] += 1
                    else:
                        dist_val = float(dist)
                        if dist_val < 0:
                            stats["rejected_negative_distance"] += 1
                            continue
                        dist_str = f"{dist_val:.3f}"

                    pu_str = pu_dt.strftime("%Y-%m-%d %H:%M:%S")
                    do_str = do_dt.strftime("%Y-%m-%d %H:%M:%S")

                    # 7. Doublon strict
                    dedup_key = (pu_str, do_str, pu_id, do_id, dist_str)
                    if dedup_key in seen_records:
                        stats["rejected_strict_duplicate"] += 1
                        continue
                    seen_records.add(dedup_key)

                    writer.writerow([pu_str, do_str, pu_id, do_id, dist_str])
                    stats["accepted_rows"] += 1

                    date_str = pu_dt.strftime("%Y-%m-%d")
                    dow = pu_dt.isoweekday()
                    covered_date_hours.add((date_str, dow, pu_dt.hour))
                    active_zones.add(pu_id)

                if max_rows_per_file is not None and read_rows >= max_rows_per_file:
                    break

    report = {
        "output_csv": str(output_csv),
        "allowed_months": sorted(allowed_months),
        "max_rows_per_file": max_rows_per_file,
        "seed": seed,
        "counts": dict(stats),
    }
    return report, covered_date_hours, active_zones


def write_calendar_slots(
    calendar_csv: Path,
    covered_date_hours: set[tuple[str, int, int]],
    zones: set[int],
) -> int:
    """
    Génère le calendrier explicite des créneaux couverts (zone_id,date,day_of_week,hour)
    pour MR2 afin de distinguer un vrai zéro d'une journée/collecte manquante.
    """
    calendar_csv.parent.mkdir(parents=True, exist_ok=True)
    sorted_slots = sorted(covered_date_hours)
    sorted_zones = sorted(zones)
    count = 0
    with calendar_csv.open("w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow(["zone_id", "date", "day_of_week", "hour"])
        for z in sorted_zones:
            for date_str, dow, hour in sorted_slots:
                writer.writerow([z, date_str, dow, hour])
                count += 1
    return count


def main() -> None:
    parser = argparse.ArgumentParser(description="Conversion Parquet TLC -> CSV normalisé + qualité")
    parser.add_argument("--raw-dir", default="/workspace/data/raw")
    parser.add_argument("--prepared-dir", default="/workspace/data/prepared")
    parser.add_argument("--tier", choices=list(TIER_LIMITS.keys()), default="medium")
    parser.add_argument("--max-rows-per-file", type=int, default=None, help="Surcharge le palier")
    args = parser.parse_args()

    raw_dir = Path(args.raw_dir)
    prep_dir = Path(args.prepared_dir)
    limit = args.max_rows_per_file if args.max_rows_per_file is not None else TIER_LIMITS[args.tier]

    valid_zones = load_valid_zones(raw_dir / "taxi_zone_lookup.csv")

    # 1. Split Historique (Janvier + Février 2025 uniquement)
    train_files = [
        (raw_dir / "yellow_tripdata_2025-01.parquet", "2025-01"),
        (raw_dir / "yellow_tripdata_2025-02.parquet", "2025-02"),
    ]
    train_csv = prep_dir / "train" / "train_historical_2025_01_02.csv"
    train_report, covered_dh, active_zones = process_parquet_files(
        train_files, {"2025-01", "2025-02"}, valid_zones, train_csv, limit
    )
    (prep_dir / "quality_report_train.json").write_text(
        json.dumps(train_report, indent=2), encoding="utf-8"
    )
    cal_count = write_calendar_slots(prep_dir / "calendar_slots.csv", covered_dh, active_zones)
    print(f"[TRAIN] {train_report['counts']} | Calendar slots={cal_count}")

    # 2. Split Rejeu (Mars 2025 uniquement)
    replay_files = [
        (raw_dir / "yellow_tripdata_2025-03.parquet", "2025-03"),
    ]
    replay_csv = prep_dir / "replay" / "replay_march_2025.csv"
    replay_report, _, _ = process_parquet_files(
        replay_files, {"2025-03"}, valid_zones, replay_csv, limit
    )
    (prep_dir / "quality_report_replay.json").write_text(
        json.dumps(replay_report, indent=2), encoding="utf-8"
    )
    print(f"[REPLAY] {replay_report['counts']}")


if __name__ == "__main__":
    main()
