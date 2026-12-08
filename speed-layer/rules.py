"""
Règles explicables de comparaison et d'alerte (F08, NF09) pour la branche rapide.
"""
import csv
from dataclasses import dataclass
from pathlib import Path
from typing import Optional


@dataclass(frozen=True)
class HistoricalProfile:
    zone_id: int
    day_of_week: int  # 1 (Lundi) .. 7 (Dimanche)
    hour: int         # 0 .. 23
    n_days: int
    mean_count: float
    std_count: float
    profile_status: str


@dataclass(frozen=True)
class EvaluationResult:
    zone_id: int
    window_start: str
    day_of_week: int
    hour: int
    observed_count: int
    expected_mean: Optional[float]
    expected_std: Optional[float]
    n_days: int
    ecart: Optional[float]
    score: Optional[float]
    threshold: Optional[float]
    status: str
    rule_formula: str
    profile_version: str
    scientific_note: str


def load_profiles(profile_csv: Path) -> dict[tuple[int, int, int], HistoricalProfile]:
    """Charge les profils batch figés produits par MR2."""
    profiles: dict[tuple[int, int, int], HistoricalProfile] = {}
    if not profile_csv.exists():
        return profiles

    with profile_csv.open("r", encoding="utf-8") as f:
        reader = csv.reader(f)
        for row in reader:
            if not row or row[0].strip().lower() in ("zone", "zone_id"):
                continue
            if len(row) < 7:
                continue
            zone_id = int(row[0].strip())
            dow = int(row[1].strip())
            hour = int(row[2].strip())
            n_days = int(row[3].strip())
            mean_count = float(row[4].strip())
            std_count = float(row[5].strip())
            p_status = row[6].strip()
            profiles[(zone_id, dow, hour)] = HistoricalProfile(
                zone_id=zone_id,
                day_of_week=dow,
                hour=hour,
                n_days=n_days,
                mean_count=mean_count,
                std_count=std_count,
                profile_status=p_status,
            )
    return profiles


def evaluate_window(
    zone_id: int,
    window_start: str,
    day_of_week: int,
    hour: int,
    observed_count: int,
    profile: Optional[HistoricalProfile],
    k: float = 2.0,
    s_min: float = 5.0,
    min_profile_days: int = 3,
    profile_version: str = "unknown",
) -> EvaluationResult:
    """
    Évalue une fenêtre horaire observée par rapport au profil historique batch figé.
    Règle explicable : observed > mean + k * max(std, s_min)
    """
    formula = f"observed > mean + {k} * max(std, {s_min})"
    sci_note = "Signal de demande de prise en charge TLC observée (ne mesure pas la congestion routière)."

    if profile is None or profile.n_days < min_profile_days or profile.profile_status != "OK":
        n_d = profile.n_days if profile is not None else 0
        return EvaluationResult(
            zone_id=zone_id,
            window_start=window_start,
            day_of_week=day_of_week,
            hour=hour,
            observed_count=observed_count,
            expected_mean=profile.mean_count if profile else None,
            expected_std=profile.std_count if profile else None,
            n_days=n_d,
            ecart=None,
            score=None,
            threshold=None,
            status="REFERENCE_INSUFFISANTE",
            rule_formula=formula,
            profile_version=profile_version,
            scientific_note=sci_note,
        )

    effective_std = max(profile.std_count, s_min)
    threshold = profile.mean_count + k * effective_std
    ecart = observed_count - profile.mean_count
    score = ecart / effective_std

    status = "HAUSSE_DEMANDE_OBSERVEE" if observed_count > threshold else "NORMAL"

    return EvaluationResult(
        zone_id=zone_id,
        window_start=window_start,
        day_of_week=day_of_week,
        hour=hour,
        observed_count=observed_count,
        expected_mean=round(profile.mean_count, 4),
        expected_std=round(profile.std_count, 4),
        n_days=profile.n_days,
        ecart=round(ecart, 4),
        score=round(score, 4),
        threshold=round(threshold, 4),
        status=status,
        rule_formula=formula,
        profile_version=profile_version,
        scientific_note=sci_note,
    )
