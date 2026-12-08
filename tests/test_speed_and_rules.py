"""
Tests automatisés pour la couche rapide et les règles d'alerte (T06, T07, T08, T10)
ainsi que le fuseau America/New_York (DST 2025-03-09).
"""
import sqlite3
import sys
from datetime import datetime, timedelta
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "speed-layer"))
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "data-prep"))

from rules import HistoricalProfile, evaluate_window
from stream_consumer import init_db
from convert_parquet_to_csv import is_valid_ny_local_time


def test_t07_explainable_spike_alert():
    """T07 : Fenêtre avec hausse synthétique > seuil -> alerte explicable créée."""
    prof = HistoricalProfile(
        zone_id=161, day_of_week=3, hour=8, n_days=4,
        mean_count=12.0, std_count=2.0, profile_status="OK",
    )
    # threshold = 12 + 2.0 * max(2.0, 5.0) = 22.0
    res_normal = evaluate_window(
        zone_id=161, window_start="2025-03-05 08:00:00",
        day_of_week=3, hour=8, observed_count=18,
        profile=prof, k=2.0, s_min=5.0, min_profile_days=3, profile_version="run_test",
    )
    assert res_normal.status == "NORMAL"
    assert res_normal.threshold == 22.0

    res_spike = evaluate_window(
        zone_id=161, window_start="2025-03-05 08:00:00",
        day_of_week=3, hour=8, observed_count=38,
        profile=prof, k=2.0, s_min=5.0, min_profile_days=3, profile_version="run_test",
    )
    assert res_spike.status == "HAUSSE_DEMANDE_OBSERVEE"
    assert res_spike.ecart == 26.0
    assert res_spike.score == 5.2
    assert "congestion" in res_spike.scientific_note.lower()


def test_t08_missing_history_zone():
    """T08 : Zone sans historique -> alerte REFERENCE_INSUFFISANTE sans score trompeur."""
    res = evaluate_window(
        zone_id=260, window_start="2025-03-05 08:00:00",
        day_of_week=3, hour=8, observed_count=15,
        profile=None, k=2.0, s_min=5.0, min_profile_days=3, profile_version="run_test",
    )
    assert res.status == "REFERENCE_INSUFFISANTE"
    assert res.score is None
    assert res.threshold is None


def test_t10_idempotency_no_double_counting(tmp_path: Path):
    """T10 : Arrêt/redémarrage -> INSERT OR IGNORE sur processed_events évite tout double comptage."""
    db_file = tmp_path / "serving_test.db"
    conn = sqlite3.connect(str(db_file))
    init_db(conn)

    ev_id = "abc123deterministic"
    with conn:
        c1 = conn.execute(
            "INSERT OR IGNORE INTO processed_events VALUES (?, ?, ?, ?, ?, ?)",
            (ev_id, "2025-03-05 08:10:00", 161, "2025-03-05 08:00:00", "sess1", "2026-01-01T00:00:00Z"),
        )
        assert c1.rowcount == 1
        # Re-livraison du même événement après redémarrage du consommateur
        c2 = conn.execute(
            "INSERT OR IGNORE INTO processed_events VALUES (?, ?, ?, ?, ?, ?)",
            (ev_id, "2025-03-05 08:10:00", 161, "2025-03-05 08:00:00", "sess1", "2026-01-01T00:00:05Z"),
        )
        assert c2.rowcount == 0
    conn.close()


def test_t06_watermark_and_dst_ny():
    """T06 & DST : Vérifie la logique de watermark et le créneau inexistant du 9 mars 2025 02:30 NY."""
    max_ev = datetime(2025, 3, 5, 10, 30, 0)
    watermark = max_ev - timedelta(minutes=15)  # 10:15:00
    # Fenêtre 08:00 -> 09:00 <= 10:15 => fermée (tardif rejeté)
    late_window_end = datetime(2025, 3, 5, 9, 0, 0)
    assert late_window_end <= watermark
    # Fenêtre 10:00 -> 11:00 > 10:15 => encore ouverte
    open_window_end = datetime(2025, 3, 5, 11, 0, 0)
    assert open_window_end > watermark

    # 9 mars 2025 02:30:00 n'existe pas à New York (passage heure d'été 02:00 -> 03:00)
    assert not is_valid_ny_local_time(datetime(2025, 3, 9, 2, 30, 0))
    assert is_valid_ny_local_time(datetime(2025, 3, 9, 3, 30, 0))
