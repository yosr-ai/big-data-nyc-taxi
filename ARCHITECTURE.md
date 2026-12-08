# Architecture Big Data — Projet P04 (Lambda)

## 1. Diagramme d'architecture Lambda

```mermaid
flowchart LR
    TLC["NYC Taxi TLC Parquet (2025)"] --> Prep["Conversion & Qualité CSV (pyarrow)"]
    Prep -->|"Jan-Fév 2025 + Calendrier"| HDFS["HDFS /p04/prepared/train"]
    Prep -->|"Mars 2025 uniquement"| Replay["Rejoueur chronologique Kafka"]

    subgraph Batch["Branche Batch (Hadoop MapReduce Java)"]
        HDFS --> MR1["MR1 : Agrégation (zone, date, heure)"]
        MR1 --> MR2["MR2 : Profils (zone, jour_sem, heure) + zéros calendrier"]
        MR2 --> Frozen["Profil figé versionné (CSV)"]
    end

    subgraph Speed["Branche Rapide (Streaming événementiel)"]
        Replay -->|"JSON event_id, event_time, zone_id"| Kafka["Kafka Topic: nyc-taxi-trips"]
        Kafka --> Consumer["Consommateur continu (fenêtres tumbling 1h + watermark)"]
    end

    Frozen --> Consumer
    Consumer --> Serving["Couche de service (SQLite + alerts.csv)"]
    Serving --> Dashboard["Tableau de bord Streamlit"]
```

## 2. Justification : Pourquoi Lambda plutôt que Kappa ou Lakehouse ?

| Critère | Lambda (Retenue) | Kappa | Lakehouse |
| :--- | :--- | :--- | :--- |
| **Principe** | Deux branches complémentaires : Batch (historique) + Speed (flux) | Flux unique avec rejeu complet | Stockage unifié gouverné (Delta/Iceberg) |
| **Conformité P04** | Intègre naturellement **Hadoop MapReduce Java** en batch et **Kafka** en flux rapide | Difficile d'y justifier deux jobs MapReduce Java natifs hors moteur de flux | N'apporte pas à lui seul la surveillance événementielle à faible latence |
| **Séparation temporelle** | Garantit physiquement l'absence de fuite entre Jan–Fév (HDFS/MR) et Mars (Kafka) | Risque de mélange lors des rejeux sur un bus unique | Nécessite une couche streaming additionnelle |
| **Coût de maintenance** | **Deux pipelines à maintenir et synchroniser** (logique de schéma et fuseau partagée) | Un seul code métier | Infrastructure catalogue/métadonnées plus lourde |

## 3. Politique temporelle, fuseau horaire et limites scientifiques

1. **Temps réel simulé :** Les événements de mars 2025 proviennent d'archives rejouées à cadence accélérée (`speed_factor`). La latence mesurée (`replay_time` → `alert_produced_at`) concerne uniquement le prototype durant le rejeu.
2. **Fuseau `America/New_York` et changement d'heure (DST) :**  
   - Janvier–Février 2025 : heure normale de l'Est (EST, UTC-5), sans transition DST.  
   - Mars 2025 : passage à l'heure d'été (EDT, UTC-4) le **dimanche 9 mars 2025 à 02:00** (l'intervalle `02:00–02:59` n'existe pas). Le convertisseur Python détecte et rejette explicitement tout horodatage local inexistant sous le compteur `rejected_dst_nonexistent`.
3. **Limite scientifique impérative :** Une hausse des prises en charge (`PULocationID`) est un **signal de demande taxi observée**, pas une mesure directe de vitesse routière ou de congestion automobile.
