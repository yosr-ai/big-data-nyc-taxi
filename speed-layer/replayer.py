#!/usr/bin/env python3
"""
F06 - Rejoueur temporel contrôlé (Mars 2025 uniquement) vers Kafka.
Trie les événements par horodatage métier (tpep_pickup_datetime), affecte un
identifiant stable déterministe, et publie à cadence configurable (--speed-factor).
Enregistre event_time, replay_time et session_id.
"""
import argparse
import csv
import hashlib
import json
import os
import time
from collections import Counter
from datetime import datetime, timedelta
from pathlib import Path

from confluent_kafka import Producer


def make_stable_event_id(row: tuple[str, str, int, int, str], occurrence_idx: int) -> str:
    raw = f"{row[0]}|{row[1]}|{row[2]}|{row[3]}|{row[4]}|{occurrence_idx}"
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()[:20]


def load_march_events(csv_path: Path, max_events: int | None = None) -> list[dict]:
    if not csv_path.exists():
        raise FileNotFoundError(f"Fichier de rejeu introuvable : {csv_path}")

    events = []
    occ_counter: Counter = Counter()

    with csv_path.open("r", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        for row in reader:
            pu_str = row["pickup_datetime"].strip()
            do_str = row["dropoff_datetime"].strip()
            pu_dt = datetime.strptime(pu_str, "%Y-%m-%d %H:%M:%S")

            # Garde-fou strict : uniquement mars 2025
            if not (pu_dt.year == 2025 and pu_dt.month == 3):
                raise ValueError(f"Donnée hors mars 2025 interdite dans le rejoueur : {pu_str}")

            zone_id = int(row["PULocationID"].strip())
            do_id = int(row["DOLocationID"].strip())
            dist_str = row.get("trip_distance", "").strip()

            sig = (pu_str, do_str, zone_id, do_id, dist_str)
            occ_idx = occ_counter[sig]
            occ_counter[sig] += 1

            events.append({
                "event_id": make_stable_event_id(sig, occ_idx),
                "event_time_dt": pu_dt,
                "event_time": pu_str,
                "dropoff_time": do_str,
                "zone_id": zone_id,
                "do_zone_id": do_id,
                "trip_distance": float(dist_str) if dist_str else 0.0,
            })

    # Tri chronologique strict selon l'horodatage métier
    events.sort(key=lambda e: (e["event_time_dt"], e["event_id"]))
    if max_events is not None:
        events = events[:max_events]
    return events


def main() -> None:
    parser = argparse.ArgumentParser(description="Rejoueur temporel contrôlé Mars 2025 -> Kafka")
    parser.add_argument("--input-csv", default="/workspace/data/prepared/replay/replay_march_2025.csv")
    parser.add_argument("--bootstrap-servers", default=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092"))
    parser.add_argument("--topic", default=os.getenv("KAFKA_TOPIC", "nyc-taxi-trips"))
    parser.add_argument("--speed-factor", type=float, default=float(os.getenv("REPLAY_SPEED_FACTOR", "3600")),
                        help="Facteur d'accélération (ex: 3600 = 1h métier en 1s ; 0 = rafale maximale)")
    parser.add_argument("--session-id", default=os.getenv("REPLAY_SESSION_ID", "session_mars_01"))
    parser.add_argument("--max-events", type=int, default=None)
    parser.add_argument("--inject-late-test", action="store_true",
                        help="Injecte un événement tardif hors-ordre (T06) en fin de flux")
    parser.add_argument("--log-dir", default="/workspace/logs")
    args = parser.parse_args()

    events = load_march_events(Path(args.input_csv), args.max_events)
    if not events:
        print("[WARN] Aucun événement mars 2025 à rejouer.")
        return

    if args.inject_late_test and len(events) >= 2:
        last_dt = events[-1]["event_time_dt"]
        late_dt = last_dt - timedelta(minutes=120)
        events.append({
            "event_id": "t06_late_event_001",
            "event_time_dt": late_dt,
            "event_time": late_dt.strftime("%Y-%m-%d %H:%M:%S"),
            "dropoff_time": (late_dt + timedelta(minutes=10)).strftime("%Y-%m-%d %H:%M:%S"),
            "zone_id": 161,
            "do_zone_id": 237,
            "trip_distance": 1.8,
        })

    producer = Producer({"bootstrap.servers": args.bootstrap_servers, "acks": "all"})

    log_dir = Path(args.log_dir)
    log_dir.mkdir(parents=True, exist_ok=True)
    log_path = log_dir / f"replay_{args.session_id}.jsonl"

    print(f"[REPLAYER] Session={args.session_id} | Events={len(events)} | SpeedFactor={args.speed_factor}x | Topic={args.topic}")

    prev_event_dt = events[0]["event_time_dt"]
    sent_count = 0

    with log_path.open("w", encoding="utf-8") as f_log:
        for ev in events:
            cur_dt = ev["event_time_dt"]
            delta_sec = (cur_dt - prev_event_dt).total_seconds()
            if args.speed_factor > 0 and delta_sec > 0:
                sleep_sec = min(delta_sec / args.speed_factor, 2.0)  # borne de sécurité démo
                if sleep_sec > 0.001:
                    time.sleep(sleep_sec)
            if cur_dt > prev_event_dt:
                prev_event_dt = cur_dt

            replay_time = datetime.utcnow().strftime("%Y-%m-%dT%H:%M:%S.%fZ")
            payload = {
                "event_id": ev["event_id"],
                "event_time": ev["event_time"],
                "zone_id": ev["zone_id"],
                "dropoff_time": ev["dropoff_time"],
                "trip_distance": ev["trip_distance"],
                "replay_time": replay_time,
                "session_id": args.session_id,
                "source_mode": "TEMPS_REEL_SIMULE",
            }
            producer.produce(
                topic=args.topic,
                key=str(ev["zone_id"]).encode("utf-8"),
                value=json.dumps(payload).encode("utf-8"),
            )
            f_log.write(json.dumps(payload) + "\n")
            sent_count += 1
            if sent_count % 100 == 0:
                producer.poll(0)

    producer.flush(15)
    print(f"[REPLAYER] Terminé : {sent_count} événements publiés. Journal : {log_path}")


if __name__ == "__main__":
    main()
