#!/usr/bin/env python3
"""
Extension FACULTATIVE (Section 9.3 & 11 du cahier des charges) :
Comparaison du score statistique explicable avec Isolation Forest (scikit-learn).
- Entraînement STRICTEMENT sur les agrégats horaires MR1 de Janvier-Février 2025.
- Évaluation sur Mars 2025 + perturbations synthétiques contrôlées.
- Aucun Deep Learning ; ne prétend pas disposer de labels réels de congestion.
"""
import argparse
import glob
from pathlib import Path

import numpy as np
import pandas as pd
from sklearn.ensemble import IsolationForest


def load_mr1_csvs(mr1_dir: Path) -> pd.DataFrame:
    files = sorted(glob.glob(str(mr1_dir / "part-*")))
    if not files:
        raise FileNotFoundError(f"Aucun fichier MR1 part-* trouvé dans {mr1_dir}")
    dfs = [
        pd.read_csv(
            f,
            names=["zone_id", "date", "hour", "count", "sum_dur", "sum_dist", "avg_dur", "avg_dist"],
            header=None,
        )
        for f in files
    ]
    df = pd.concat(dfs, ignore_index=True)
    dt = pd.to_datetime(df["date"])
    df["day_of_week"] = dt.dt.isoweekday()
    return df


def main() -> None:
    parser = argparse.ArgumentParser(description="Extension Isolation Forest (Jan-Fév -> Mars)")
    parser.add_argument("--mr1-dir", required=True, help="Répertoire local contenant les sorties MR1 Jan-Fév")
    parser.add_argument("--alerts-csv", default="/workspace/data/serving/alerts.csv")
    parser.add_argument("--contamination", type=float, default=0.05)
    args = parser.parse_args()

    train_df = load_mr1_csvs(Path(args.mr1_dir))
    features = ["zone_id", "day_of_week", "hour", "count"]
    X_train = train_df[features].values

    model = IsolationForest(
        n_estimators=100,
        contamination=args.contamination,
        random_state=42,
    )
    model.fit(X_train)
    print(f"[ML-EXT] Isolation Forest entraîné sur {len(X_train)} fenêtres Jan-Fév 2025.")

    alerts_df = pd.read_csv(args.alerts_csv)
    eval_df = alerts_df.rename(columns={"observed_count": "count"}).copy()
    X_eval = eval_df[features].values

    eval_df["iforest_pred"] = model.predict(X_eval)  # -1 = anomalie, 1 = normal
    eval_df["iforest_score"] = model.decision_function(X_eval)

    # Perturbation synthétique contrôlée (+300% sur un échantillon)
    X_synth = X_eval.copy()
    X_synth[:, 3] = X_synth[:, 3] * 4
    synth_preds = model.predict(X_synth)
    synth_rate = float(np.mean(synth_preds == -1)) * 100.0

    anomalies = eval_df[eval_df["iforest_pred"] == -1]
    both = eval_df[(eval_df["iforest_pred"] == -1) & (eval_df["status"] == "HAUSSE_DEMANDE_OBSERVEE")]

    print(f"[ML-EXT] Fenêtres Mars évaluées : {len(eval_df)}")
    print(f"[ML-EXT] Anomalies Isolation Forest : {len(anomalies)} | Accord avec règle explicable : {len(both)}")
    print(f"[ML-EXT] Taux détection sur perturbation synthétique x4 : {synth_rate:.1f}% (caractère synthétique documenté)")

    out_path = Path(args.alerts_csv).parent / "ml_isolation_forest_comparison.csv"
    eval_df.to_csv(out_path, index=False)
    print(f"[ML-EXT] Résultats comparatifs exportés : {out_path}")


if __name__ == "__main__":
    main()
