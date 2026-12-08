"""
F09 - Tableau de bord Streamlit : Observatoire de demande de taxi NYC (Architecture Lambda).
Affiche :
- Sémantique claire : « Temps réel simulé (rejeu chronologique mars 2025) »
- Profil batch figé (MR1 + MR2) vs Observations continues Kafka
- Alertes explicables (observé, attendu, écart, score, seuil, version de profil)
- Comparaison par Borough (fonctionnalité optionnelle)
"""
import os
import sqlite3
from pathlib import Path

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st

st.set_page_config(
    page_title="P04 — Observatoire Demande Taxi NYC (Lambda)",
    page_icon="🚕",
    layout="wide",
)

PROJECT_ROOT = Path(__file__).resolve().parents[1]
RUN_ID = os.getenv("RUN_ID", "run_2025_v1")
SERVING_DB_PATH = Path(os.getenv("SERVING_DB_PATH", str(PROJECT_ROOT / "data" / "serving" / "p04_serving.db")))
PROFILE_CSV_PATH = Path(os.getenv("PROFILE_CSV_PATH", str(PROJECT_ROOT / "data" / "serving" / f"historical_profiles_{RUN_ID}.csv")))
ZONES_CSV_PATH = Path(os.getenv("ZONES_CSV_PATH", str(PROJECT_ROOT / "data" / "raw" / "taxi_zone_lookup.csv")))

DOW_LABELS = {1: "Lundi", 2: "Mardi", 3: "Mercredi", 4: "Jeudi", 5: "Vendredi", 6: "Samedi", 7: "Dimanche"}


@st.cache_data(ttl=3)
def load_zones(path: Path) -> pd.DataFrame:
    if not path.exists():
        return pd.DataFrame(columns=["LocationID", "Borough", "Zone"])
    df = pd.read_csv(path)
    return df[["LocationID", "Borough", "Zone"]]


@st.cache_data(ttl=2)
def load_serving_data(db_path: Path) -> tuple[pd.DataFrame, pd.DataFrame, int]:
    if not db_path.exists():
        return pd.DataFrame(), pd.DataFrame(), 0
    conn = sqlite3.connect(str(db_path))
    try:
        df_eval = pd.read_sql_query("SELECT * FROM window_evaluations ORDER BY window_start, zone_id", conn)
        df_late = pd.read_sql_query("SELECT * FROM late_events ORDER BY logged_at DESC", conn)
        processed_count = conn.execute("SELECT COUNT(*) FROM processed_events").fetchone()[0]
    except Exception:
        return pd.DataFrame(), pd.DataFrame(), 0
    finally:
        conn.close()
    return df_eval, df_late, processed_count


@st.cache_data(ttl=5)
def load_profiles_df(path: Path) -> pd.DataFrame:
    if not path.exists():
        return pd.DataFrame()
    return pd.read_csv(
        path,
        names=["zone_id", "day_of_week", "hour", "n_days", "mean_count", "std_count", "profile_status"],
        header=None,
    )


st.title("🚕 P04 — Observatoire des flux de demande de taxi NYC (Architecture Lambda)")

st.info(
    "**Sémantique scientifique & temporelle** : Mode **« Temps réel simulé »** "
    "(rejeu chronologique des trajets de **mars 2025** via Kafka) confronté à une "
    f"référence historique figée (**janvier–février 2025**, version `{RUN_ID}`). "
    "Les alertes mesurent une **hausse de demande de prise en charge observée**, "
    "et ne constituent **pas** une mesure directe de congestion routière."
)

zones_df = load_zones(ZONES_CSV_PATH)
df_eval, df_late, processed_count = load_serving_data(SERVING_DB_PATH)
profiles_df = load_profiles_df(PROFILE_CSV_PATH)

col_refresh, _ = st.columns([1, 5])
with col_refresh:
    if st.button("🔄 Rafraîchir"):
        st.cache_data.clear()
        st.rerun()

if df_eval.empty:
    st.warning(
        "Aucune observation rapide disponible dans la couche de service pour le moment. "
        "Lancez le rejeu Kafka (`replayer.py`) après avoir exécuté MR1 et MR2."
    )
    if not profiles_df.empty:
        st.subheader("Profils historiques batch figés (MR2)")
        st.dataframe(profiles_df.head(50), use_container_width=True)
    st.stop()

# Jointure avec les noms de zones et boroughs
if not zones_df.empty:
    df_eval = df_eval.merge(zones_df, left_on="zone_id", right_on="LocationID", how="left")
else:
    df_eval["Borough"] = "Inconnu"
    df_eval["Zone"] = df_eval["zone_id"].astype(str)

df_eval["Borough"] = df_eval["Borough"].fillna("Inconnu")
df_eval["Zone"] = df_eval["Zone"].fillna("Zone " + df_eval["zone_id"].astype(str))
df_eval["Jour"] = df_eval["day_of_week"].map(DOW_LABELS)

# === KPIs Globaux ===
k1, k2, k3, k4, k5 = st.columns(5)
alerts_df = df_eval[df_eval["status"] == "HAUSSE_DEMANDE_OBSERVEE"]
insuff_df = df_eval[df_eval["status"] == "REFERENCE_INSUFFISANTE"]
avg_lat = df_eval["latency_ms"].dropna().mean() if "latency_ms" in df_eval else 0.0

k1.metric("Événements traités (dédupliqués)", f"{processed_count:,}")
k2.metric("Fenêtres horaires évaluées", f"{len(df_eval):,}")
k3.metric("Alertes hausse de demande", f"{len(alerts_df):,}")
k4.metric("Référence insuffisante", f"{len(insuff_df):,}")
k5.metric("Latence moyenne rejeu (prototype)", f"{avg_lat:.1f} ms" if pd.notna(avg_lat) else "N/A")

# === Filtres latéraux ===
st.sidebar.header("Filtres d'exploration")
boroughs = ["Tous"] + sorted(df_eval["Borough"].unique().tolist())
sel_borough = st.sidebar.selectbox("Borough", boroughs)

filtered = df_eval.copy()
if sel_borough != "Tous":
    filtered = filtered[filtered["Borough"] == sel_borough]

zones_avail = sorted(filtered["zone_id"].unique().tolist())
sel_zone = st.sidebar.selectbox(
    "Zone TLC (PULocationID)",
    zones_avail,
    format_func=lambda z: f"{z} — {filtered.loc[filtered['zone_id'] == z, 'Zone'].iloc[0]}",
)

statuses = ["Tous"] + sorted(df_eval["status"].unique().tolist())
sel_status = st.sidebar.selectbox("Statut d'alerte", statuses)
if sel_status != "Tous":
    filtered = filtered[filtered["status"] == sel_status]

# === Graphique 1 : Observé vs Référence historique & Seuil pour la zone sélectionnée ===
st.subheader(f"📈 Suivi horaire — Zone {sel_zone}")
zone_df = df_eval[df_eval["zone_id"] == sel_zone].sort_values("window_start")

fig = go.Figure()
fig.add_trace(go.Bar(
    x=zone_df["window_start"],
    y=zone_df["observed_count"],
    name="Demande observée (Mars 2025)",
    marker_color=[
        "#d62728" if s == "HAUSSE_DEMANDE_OBSERVEE" else ("#ff7f0e" if s == "REFERENCE_INSUFFISANTE" else "#1f77b4")
        for s in zone_df["status"]
    ],
))
if zone_df["expected_mean"].notna().any():
    fig.add_trace(go.Scatter(
        x=zone_df["window_start"],
        y=zone_df["expected_mean"],
        mode="lines+markers",
        name="Moyenne historique (MR2 Jan-Fév)",
        line=dict(color="#2ca02c", width=2),
    ))
    fig.add_trace(go.Scatter(
        x=zone_df["window_start"],
        y=zone_df["threshold"],
        mode="lines",
        name="Seuil d'alerte explicable",
        line=dict(color="#d62728", width=2, dash="dash"),
    ))

fig.update_layout(
    xaxis_title="Fenêtre horaire (temps événementiel)",
    yaxis_title="Nombre de prises en charge",
    legend_title="Séries",
    height=400,
)
st.plotly_chart(fig, use_container_width=True)

# === Graphique 2 : Comparaison par Borough (fonctionnalité optionnelle) ===
col_left, col_right = st.columns(2)
with col_left:
    st.subheader("🏙️ Demande observée vs attendue par Borough")
    borough_agg = (
        df_eval.groupby("Borough", as_index=False)
        .agg(observé=("observed_count", "sum"), attendu=("expected_mean", "sum"))
    )
    fig_b = px.bar(
        borough_agg.melt(id_vars="Borough", value_vars=["observé", "attendu"]),
        x="Borough",
        y="value",
        color="variable",
        barmode="group",
        labels={"value": "Volume de prises en charge", "variable": "Source"},
    )
    st.plotly_chart(fig_b, use_container_width=True)

with col_right:
    st.subheader("🚨 Répartition des statuts d'alerte")
    status_counts = df_eval["status"].value_counts().reset_index()
    status_counts.columns = ["Statut", "Nombre de fenêtres"]
    fig_s = px.pie(status_counts, names="Statut", values="Nombre de fenêtres")
    st.plotly_chart(fig_s, use_container_width=True)

# === Tableau détaillé et explicable des alertes ===
st.subheader("📋 Journal explicable des fenêtres et alertes (F08 / NF09)")
display_cols = [
    "zone_id", "Borough", "Zone", "window_start", "Jour", "hour",
    "observed_count", "expected_mean", "expected_std", "n_days",
    "ecart", "score", "threshold", "status", "window_state",
    "rule_formula", "profile_version", "latency_ms",
]
st.dataframe(
    filtered[display_cols].sort_values(["status", "window_start"], ascending=[True, False]),
    use_container_width=True,
)

# === Événements tardifs journalisés (T06) ===
with st.expander(f"⏱️ Événements tardifs hors watermark rejetés ({len(df_late)}) — Test T06"):
    if df_late.empty:
        st.write("Aucun événement tardif reçu hors fenêtre de tolérance.")
    else:
        st.dataframe(df_late, use_container_width=True)
