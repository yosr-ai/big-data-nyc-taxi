#!/usr/bin/env python3
"""
F07/F08 - Consommateur continu Kafka (Branche Rapide Lambda) :
- Construit des fenêtres horaires tumbling par zone_id en temps événementiel.
- Gère un watermark global + tolérance de retard (ALLOWED_LATENESS_MINUTES) pour T06.
- Assure l'idempotence (zéro double comptage après arrêt/redémarrage, T07/T10) via SQLite + commit manuel Kafka.
- Compare chaque fenêtre aux profils batch figés MR2 et produit des alertes explicables.
"""
import csv
import json
import os
import signal
import sqlite3
import sys
import time
from datetime import datetime, timedelta
from pathlib import Path

from confluent_kafka import Consumer, KafkaException

sys.path.insert(0, str(Path(__file__).resolve().parent))
from rules import evaluate_window, load_profiles


RUNNING = True


def handle_sigterm(_signum, _frame):
    global RUNNING
    RUNNING = False


signal.signal(signal.SIGTERM, handle_sigterm)
signal.signal(signal.SIGINT, handle_sigterm)


def init_db(conn: sqlite3.Connection) -> None:
    conn.executescript("""
        PRAGMA journal_mode=WAL;
        CREATE TABLE IF NOT EXISTS processed_events (
            event_id TEXT PRIMARY KEY,
            event_time TEXT NOT NULL,
            zone_id INTEGER NOT NULL,
            window_start TEXT NOT NULL,
            replay_session TEXT,
            processed_at TEXT NOT NULL
        );

        CREATE TABLE IF NOT EXISTS window_evaluations (
            zone_id INTEGER NOT NULL,
            window_start TEXT NOT NULL,
            day_of_week INTEGER NOT NULL,
            hour INTEGER NOT NULL,
            observed_count INTEGER NOT NULL,
            expected_mean REAL,
            expected_std REAL,
            n_days INTEGER NOT NULL,
            ecart REAL,
            score REAL,
            threshold REAL,
            status TEXT NOT NULL,
            window_state TEXT NOT NULL,
            rule_formula TEXT NOT NULL,
            profile_version TEXT NOT NULL,
            scientific_note TEXT NOT NULL,
            last_replay_time TEXT,
            alert_produced_at TEXT NOT NULL,
            latency_ms REAL,
            PRIMARY KEY (zone_id, window_start)
        );

        CREATE TABLE IF NOT EXISTS late_events (
            event_id TEXT PRIMARY KEY,
            event_time TEXT NOT NULL,
            zone_id INTEGER NOT NULL,
            window_start TEXT NOT NULL,
            watermark_at_arrival TEXT NOT NULL,
            reason TEXT NOT NULL,
            logged_at TEXT NOT NULL
        );

        CREATE TABLE IF NOT EXISTS metadata (
            key TEXT PRIMARY KEY,
            value TEXT NOT NULL
        );
    """)
    conn.commit()


def export_alerts_csv(conn: sqlite3.Connection, alerts_csv: Path) -> None:
    alerts_csv.parent.mkdir(parents=True, exist_ok=True)
    rows = conn.execute("""
        SELECT zone_id, window_start, day_of_week, hour, observed_count,
               expected_mean, expected_std, n_days, ecart, score, threshold,
               status, window_state, rule_formula, profile_version,
               latency_ms, alert_produced_at, scientific_note
        FROM window_evaluations
        ORDER BY window_start ASC, zone_id ASC
    """).fetchall()

    with alerts_csv.open("w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow([
            "zone_id", "window_start", "day_of_week", "hour", "observed_count",
            "expected_mean", "expected_std", "n_days", "ecart", "score", "threshold",
            "status", "window_state", "rule_formula", "profile_version",
            "latency_ms", "alert_produced_at", "scientific_note",
        ])
        w.writerows(rows)


def compute_latency_ms(replay_time_iso: str, now_utc: datetime) -> float | None:
    if not replay_time_iso:
        return None
    try:
        rt = datetime.strptime(replay_time_iso, "%Y-%m-%dT%H:%M:%S.%fZ")
        return round((now_utc - rt).total_seconds() * 1000.0, 2)
    except ValueError:
        return None


def main() -> None:
    bootstrap = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
    topic = os.getenv("KAFKA_TOPIC", "nyc-taxi-trips")
    group_id = os.getenv("KAFKA_CONSUMER_GROUP", "p04-speed-consumer-v1")
    allowed_lateness_min = int(os.getenv("ALLOWED_LATENESS_MINUTES", "15"))
    alert_k = float(os.getenv("ALERT_K", "2.0"))
    alert_s_min = float(os.getenv("ALERT_S_MIN", "5.0"))
    min_profile_days = int(os.getenv("MIN_PROFILE_DAYS", "3"))
    profile_version = os.getenv("RUN_ID", "run_2025_v1")
    profile_csv = Path(os.getenv("PROFILE_CSV_PATH", f"/workspace/data/serving/historical_profiles_{profile_version}.csv"))
    db_path = Path(os.getenv("SERVING_DB_PATH", "/workspace/data/serving/p04_serving.db"))
    alerts_csv = Path(os.getenv("ALERTS_CSV_PATH", "/workspace/data/serving/alerts.csv"))

    db_path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(str(db_path), timeout=30.0)
    init_db(conn)

    # Restaurer le watermark depuis SQLite en cas de redémarrage (T10)
    row_wm = conn.execute("SELECT value FROM metadata WHERE key='max_event_time'").fetchone()
    max_event_time: datetime | None = (
        datetime.strptime(row_wm[0], "%Y-%m-%d %H:%M:%S") if row_wm else None
    )

    profiles = load_profiles(profile_csv)
    profile_mtime = profile_csv.stat().st_mtime if profile_csv.exists() else 0.0
    print(f"[CONSUMER] Démarrage | Topic={topic} | Group={group_id} | Profils chargés={len(profiles)} ({profile_csv})")

    consumer = Consumer({
        "bootstrap.servers": bootstrap,
        "group.id": group_id,
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,  # Commit manuel après transaction SQLite -> zéro double comptage (T10)
    })
    consumer.subscribe([topic])

    last_profile_reload = time.time()
    last_csv_export = time.time()

    try:
        while RUNNING:
            # Rechargement dynamique si le fichier de profil batch MR2 apparaît ou est mis à jour
            if (time.time() - last_profile_reload) > 5.0:
                last_profile_reload = time.time()
                if profile_csv.exists():
                    cur_mtime = profile_csv.stat().st_mtime
                    if cur_mtime != profile_mtime or not profiles:
                        profiles = load_profiles(profile_csv)
                        profile_mtime = cur_mtime
                        print(f"[CONSUMER] Profils batch chargés/actualisés : {len(profiles)} clés.")

            msg = consumer.poll(timeout=1.0)
            if msg is None:
                if (time.time() - last_csv_export) > 3.0:
                    export_alerts_csv(conn, alerts_csv)
                    last_csv_export = time.time()
                continue

            if msg.error():
                raise KafkaException(msg.error())

            payload = json.loads(msg.value().decode("utf-8"))
            event_id = str(payload["event_id"])
            event_time_str = str(payload["event_time"])
            zone_id = int(payload["zone_id"])
            replay_time_str = str(payload.get("replay_time", ""))
            session_id = str(payload.get("session_id", ""))

            event_dt = datetime.strptime(event_time_str, "%Y-%m-%d %H:%M:%S")
            window_start_dt = event_dt.replace(minute=0, second=0, microsecond=0)
            window_end_dt = window_start_dt + timedelta(hours=1)
            window_start_str = window_start_dt.strftime("%Y-%m-%d %H:00:00")
            now_utc = datetime.utcnow()
            now_iso = now_utc.strftime("%Y-%m-%dT%H:%M:%S.%fZ")

            # Avancement du watermark en temps événementiel
            if max_event_time is None or event_dt > max_event_time:
                max_event_time = event_dt
            watermark_dt = max_event_time - timedelta(minutes=allowed_lateness_min)

            with conn:
                # 1. Idempotence : vérifier si event_id déjà traité (T07 / T10)
                cur = conn.execute(
                    """
                    INSERT OR IGNORE INTO processed_events
                    (event_id, event_time, zone_id, window_start, replay_session, processed_at)
                    VALUES (?, ?, ?, ?, ?, ?)
                    """,
                    (event_id, event_time_str, zone_id, window_start_str, session_id, now_iso),
                )
                if cur.rowcount == 0:
                    # Déjà traité avant arrêt/redémarrage -> ignorer sans double comptage
                    consumer.commit(message=msg, asynchronous=False)
                    continue

                # 2. Politique de retard événementiel (T06)
                if window_end_dt <= watermark_dt:
                    conn.execute(
                        """
                        INSERT OR IGNORE INTO late_events
                        (event_id, event_time, zone_id, window_start, watermark_at_arrival, reason, logged_at)
                        VALUES (?, ?, ?, ?, ?, ?, ?)
                        """,
                        (
                            event_id,
                            event_time_str,
                            zone_id,
                            window_start_str,
                            watermark_dt.strftime("%Y-%m-%d %H:%M:%S"),
                            f"WINDOW_CLOSED_BEFORE_WATERMARK (allowed_lateness={allowed_lateness_min}m)",
                            now_iso,
                        ),
                    )
                    consumer.commit(message=msg, asynchronous=False)
                    continue

                # 3. Incrémenter la fenêtre tumbling (zone_id, window_start)
                existing = conn.execute(
                    "SELECT observed_count FROM window_evaluations WHERE zone_id=? AND window_start=?",
                    (zone_id, window_start_str),
                ).fetchone()
                new_count = (existing[0] + 1) if existing else 1

                dow = window_start_dt.isoweekday()
                hour = window_start_dt.hour
                profile = profiles.get((zone_id, dow, hour))
                ev_res = evaluate_window(
                    zone_id=zone_id,
                    window_start=window_start_str,
                    day_of_week=dow,
                    hour=hour,
                    observed_count=new_count,
                    profile=profile,
                    k=alert_k,
                    s_min=alert_s_min,
                    min_profile_days=min_profile_days,
                    profile_version=profile_version,
                )

                latency_ms = compute_latency_ms(replay_time_str, now_utc)

                conn.execute(
                    """
                    INSERT INTO window_evaluations (
                        zone_id, window_start, day_of_week, hour, observed_count,
                        expected_mean, expected_std, n_days, ecart, score, threshold,
                        status, window_state, rule_formula, profile_version,
                        scientific_note, last_replay_time, alert_produced_at, latency_ms
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'OPEN_UPDATING', ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(zone_id, window_start) DO UPDATE SET
                        observed_count=excluded.observed_count,
                        expected_mean=excluded.expected_mean,
                        expected_std=excluded.expected_std,
                        n_days=excluded.n_days,
                        ecart=excluded.ecart,
                        score=excluded.score,
                        threshold=excluded.threshold,
                        status=excluded.status,
                        last_replay_time=excluded.last_replay_time,
                        alert_produced_at=excluded.alert_produced_at,
                        latency_ms=excluded.latency_ms
                    """,
                    (
                        ev_res.zone_id, ev_res.window_start, ev_res.day_of_week, ev_res.hour,
                        ev_res.observed_count, ev_res.expected_mean, ev_res.expected_std,
                        ev_res.n_days, ev_res.ecart, ev_res.score, ev_res.threshold,
                        ev_res.status, ev_res.rule_formula, ev_res.profile_version,
                        ev_res.scientific_note, replay_time_str, now_iso, latency_ms,
                    ),
                )

                # 4. Fermeture explicite des fenêtres dont window_end <= watermark
                # window_start <= (watermark - 1h) <=> window_end <= watermark
                close_cutoff = (watermark_dt - timedelta(hours=1)).strftime("%Y-%m-%d %H:00:00")
                conn.execute(
                    """
                    UPDATE window_evaluations
                    SET window_state = 'CLOSED'
                    WHERE window_state = 'OPEN_UPDATING' AND window_start <= ?
                    """,
                    (close_cutoff,),
                )

                conn.execute(
                    "INSERT OR REPLACE INTO metadata (key, value) VALUES ('max_event_time', ?)",
                    (max_event_time.strftime("%Y-%m-%d %H:%M:%S"),),
                )

            consumer.commit(message=msg, asynchronous=False)

    finally:
        export_alerts_csv(conn, alerts_csv)
        consumer.close()
        conn.close()
        print("[CONSUMER] Arrêt propre.")


if __name__ == "__main__":
    main()
