#!/usr/bin/env python3
"""
Génère des jeux de contrôle déterministes (T01..T10) ainsi qu'un jeu de démonstration
autonome (janvier-février 2025 pour MR1/MR2 et mars 2025 pour Kafka) permettant
de valider et démontrer tout le pipeline sans dépendre immédiatement du téléchargement
des fichiers Parquet volumineux.
"""
import argparse
import csv
import random
from datetime import datetime, timedelta
from pathlib import Path

DEMO_ZONES = [
    (161, "Manhattan", "Midtown Center", "Yellow Zone"),
    (162, "Manhattan", "Midtown East", "Yellow Zone"),
    (237, "Manhattan", "Upper East Side South", "Yellow Zone"),
    (230, "Manhattan", "Times Sq/Theatre District", "Yellow Zone"),
    (132, "Queens", "JFK Airport", "Airports"),
    (138, "Queens", "LaGuardia Airport", "Airports"),
    (79, "Manhattan", "East Village", "Yellow Zone"),
    (260, "Queens", "Woodside", "Boro Zone"),  # Zone laissée sans historique pour T08
]


def ensure_zone_lookup(raw_dir: Path) -> None:
    lookup = raw_dir / "taxi_zone_lookup.csv"
    if lookup.exists():
        return
    raw_dir.mkdir(parents=True, exist_ok=True)
    with lookup.open("w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["LocationID", "Borough", "Zone", "service_zone"])
        for z_id, borough, zone, sz in DEMO_ZONES:
            w.writerow([z_id, borough, zone, sz])
    print(f"[OK] Table lookup démo créée : {lookup}")


def generate_demo_dataset(prepared_dir: Path, seed: int = 2025) -> None:
    rng = random.Random(seed)
    train_csv = prepared_dir / "train" / "train_historical_2025_01_02.csv"
    cal_csv = prepared_dir / "calendar_slots.csv"
    replay_csv = prepared_dir / "replay" / "replay_march_2025.csv"

    train_csv.parent.mkdir(parents=True, exist_ok=True)
    replay_csv.parent.mkdir(parents=True, exist_ok=True)

    # Zones actives dans l'historique (260 volontairement omise pour tester T08)
    hist_zones = [161, 162, 237, 230, 132, 138, 79]
    base_rates = {161: 12, 162: 9, 237: 10, 230: 14, 132: 7, 138: 6, 79: 5}

    # Générer 4 semaines de Janvier-Février 2025 (ex: mercredis, jeudis, samedis) sur heures 07..11
    train_dates = [
        datetime(2025, 1, 8), datetime(2025, 1, 15), datetime(2025, 1, 22), datetime(2025, 1, 29),
        datetime(2025, 2, 5), datetime(2025, 2, 12), datetime(2025, 2, 19), datetime(2025, 2, 26),
        datetime(2025, 1, 11), datetime(2025, 1, 18), datetime(2025, 1, 25), datetime(2025, 2, 1),
    ]
    hours = [7, 8, 9, 10, 11]

    with train_csv.open("w", newline="", encoding="utf-8") as f_tr:
        w = csv.writer(f_tr)
        w.writerow(["pickup_datetime", "dropoff_datetime", "PULocationID", "DOLocationID", "trip_distance"])
        for d in train_dates:
            for h in hours:
                for z in hist_zones:
                    # Inclure quelques créneaux à zéro volontaires pour tester MR2
                    if z == 79 and h == 7 and d.day in (8, 15):
                        n_trips = 0
                    else:
                        hour_boost = 4 if h in (8, 9) else 0
                        n_trips = max(0, base_rates[z] + hour_boost + rng.randint(-2, 2))

                    for _ in range(n_trips):
                        minute = rng.randint(0, 58)
                        sec = rng.randint(0, 59)
                        pu = d.replace(hour=h, minute=minute, second=sec)
                        dur_min = rng.randint(6, 28)
                        do = pu + timedelta(minutes=dur_min)
                        do_zone = rng.choice(hist_zones)
                        dist = round(rng.uniform(0.8, 7.5), 2)
                        w.writerow([
                            pu.strftime("%Y-%m-%d %H:%M:%S"),
                            do.strftime("%Y-%m-%d %H:%M:%S"),
                            z,
                            do_zone,
                            dist,
                        ])

    with cal_csv.open("w", newline="", encoding="utf-8") as f_cal:
        w = csv.writer(f_cal)
        w.writerow(["zone_id", "date", "day_of_week", "hour"])
        for z in hist_zones:
            for d in train_dates:
                for h in hours:
                    w.writerow([z, d.strftime("%Y-%m-%d"), d.isoweekday(), h])

    # Générer Mars 2025 (ex: Mercredi 2025-03-05, heures 07..10) avec :
    # - Trafic normal sur la plupart des zones
    # - Hausse synthétique forte sur Zone 161 à 08h (38 trajets vs moyenne ~16 -> alerte T07)
    # - Activité sur Zone 260 sans historique -> REFERENCE_INSUFFISANTE (T08)
    march_day = datetime(2025, 3, 5)
    events = []
    for h in [7, 8, 9, 10]:
        for z in hist_zones:
            if z == 161 and h == 8:
                n_trips = 38  # Pic synthétique explicable !
            elif z == 230 and h == 9:
                n_trips = 35  # Deuxième pic synthétique
            else:
                hour_boost = 4 if h in (8, 9) else 0
                n_trips = max(1, base_rates[z] + hour_boost + rng.randint(-2, 2))
            for _ in range(n_trips):
                pu = march_day.replace(hour=h, minute=rng.randint(0, 59), second=rng.randint(0, 59))
                do = pu + timedelta(minutes=rng.randint(6, 25))
                events.append((pu, do, z, rng.choice(hist_zones), round(rng.uniform(0.9, 6.5), 2)))

        # Zone 260 sans historique (T08)
        if h == 8:
            for _ in range(4):
                pu = march_day.replace(hour=h, minute=rng.randint(0, 59), second=rng.randint(0, 59))
                do = pu + timedelta(minutes=10)
                events.append((pu, do, 260, 161, 3.2))

    events.sort(key=lambda x: x[0])
    with replay_csv.open("w", newline="", encoding="utf-8") as f_rep:
        w = csv.writer(f_rep)
        w.writerow(["pickup_datetime", "dropoff_datetime", "PULocationID", "DOLocationID", "trip_distance"])
        for pu, do, z, do_z, dist in events:
            w.writerow([pu.strftime("%Y-%m-%d %H:%M:%S"), do.strftime("%Y-%m-%d %H:%M:%S"), z, do_z, dist])

    print(f"[OK] Jeu de démonstration généré dans {prepared_dir} ({len(events)} trajets mars 2025)")


def main() -> None:
    parser = argparse.ArgumentParser(description="Générateur de jeux de contrôle et démo P04")
    parser.add_argument("--raw-dir", default="/workspace/data/raw")
    parser.add_argument("--prepared-dir", default="/workspace/data/prepared")
    args = parser.parse_args()

    ensure_zone_lookup(Path(args.raw_dir))
    generate_demo_dataset(Path(args.prepared_dir))


if __name__ == "__main__":
    main()
