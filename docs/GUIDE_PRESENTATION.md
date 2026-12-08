# Guide de Présentation & Soutenance — Projet P04 (ISIMa Mastère 1 IA & DS)

Ce guide explique **chaque brique du projet** et prépare vos réponses aux questions classiques du jury.

---

## 1. Structure recommandée pour votre présentation (10–12 min)

### Slide 1 — Problématique & Limite scientifique (1 min)
- **Objectif :** Construire un observatoire de demande de taxis NYC capable de comparer la demande observée sur une période récente (mars 2025) à un profil historique normal (janvier–février 2025).
- **Point clé à dire au jury :** *"Les données TLC ne contiennent ni vitesse routière ni capteurs de trafic ; nos alertes mesurent uniquement une **hausse de demande observée**, jamais une congestion routière causale."*

### Slide 2 — Pourquoi l'architecture Lambda ? (1 min 30)
- **Branche Batch (lente, exacte, distribuée) :** Stockage HDFS + 2 jobs Java Hadoop MapReduce natifs (`MR1`, `MR2`) qui produisent une **référence historique figée et versionnée**.
- **Branche Rapide (faible latence) :** Un rejoueur publie mars 2025 dans **Kafka** en respectant l'ordre chronologique métier ; un consommateur continu agrège en **fenêtres tumbling d'1 heure en temps événementiel** et confronte chaque fenêtre au profil figé.
- **Honnêteté technique (coût de maintenance) :** Le jury attend que vous mentionniez le défaut principal de Lambda : **maintenir deux pipelines séparés** (Java MapReduce d'un côté, Python/Kafka de l'autre), ce qui impose des contrats d'interfaces stricts et des tests anti-fuite temporelle.

### Slide 3 — Préparation des données & Qualité (1 min 30)
- Source officielle : NYC TLC Yellow Taxi (`2025-01`, `2025-02`, `2025-03`) + `taxi_zone_lookup.csv`.
- Conversion `Parquet -> CSV UTF-8` via `pyarrow` (`data-prep/convert_parquet_to_csv.py`) avec :
  - Séparation physique `train/` (Jan–Fév) vs `replay/` (Mars).
  - Rejets tracés par cause dans `quality_report_*.json` (dates illisibles, zones inconnues, durées négatives, doublons stricts, créneau inexistant du passage à l'heure d'été du 9 mars 2025 à 02h à New York).
  - Génération de `calendar_slots.csv` pour MR2.

### Slide 4 — Le cœur distribué : MR1 et MR2 en Java Hadoop natif (3 min)
C'est le critère le plus lourd du barème (**30/100 points**) :
- **MR1 (`HourlyDemandJob`) :**
  - **Entrée :** CSV normalisé dans `/p04/prepared/train/`.
  - **Mapper :** Valide les lignes, vérifie l'anti-fuite (refuse mars 2025 !), neutralise une durée négative ou distance manquante sans perdre la prise en charge valide, émet `Clé = ZoneDateHourWritable(zone, date, heure)`, `Valeur = TripMetricsWritable(1, durée, validDur, distance, validDist)`.
  - **Combiner :** Additionne uniquement comptes et sommes (associatif ! Jamais de moyenne dans un Combiner).
  - **Reducer :** Calcule les sommes et moyennes finales avec contrôle de dénominateur. Sortie `/p04/mr1/hourly_counts/<run_ID>/` (refuse d'écraser si `run_ID` existe déjà).
- **MR2 (`HistoricalProfileJob`) :**
  - **Problème subtil résolu :** Si une zone n'a eu aucune course un mercredi à 08h, MR1 n'émet rien pour ce créneau. Or un vrai zéro doit entrer dans la moyenne ! À l'inverse, si une journée entière manque dans les données (panne de collecte), ce n'est **pas** un zéro.
  - **Solution (`MultipleInputs`) :** On croise les sorties `MR1` (tag `"MR1"`) avec `calendar_slots.csv` (tag `"CAL"`) sur la clé `ZoneDowHourWritable(zone, jour_semaine, heure)`.
  - **Reducer :** Pour chaque date présente dans `CAL`, prend la valeur `MR1` ou `0` si absente, puis calcule `n_days`, `mean_count`, `std_count` (écart-type de population : $\sqrt{\frac{1}{n}\sum (x_i - \mu)^2}$).

### Slide 5 — Branche Rapide Kafka & Règles d'alerte (2 min)
- **Rejoueur (`replayer.py`) :** Trie mars 2025 par `event_time`, affecte un `event_id` déterministe (hash SHA-256), publie dans Kafka avec un facteur d'accélération (`3600x` = 1h simulée en 1s) et journalise `event_time` et `replay_time`.
- **Consommateur continu (`stream_consumer.py`) :**
  - Fenêtres **tumbling d'1 heure en temps événementiel** (pas l'horloge du PC !).
  - **Watermark & retards (`T06`) :** `watermark = max_event_time - 15 min`. Tout événement arrivant pour une fenêtre déjà fermée est journalisé dans `late_events` sans corrompre la fenêtre fermée.
  - **Idempotence (`T10`) :** Transaction SQLite sur `processed_events(event_id PRIMARY KEY)` + commit manuel des offsets Kafka (`enable.auto.commit=False`) → zéro double comptage même si le conteneur redémarre.
- **Règle explicable (`rules.py`) :**  
  $$\text{observé} > \mu + k \times \max(\sigma, s_{\min})$$
  Si la zone n'a pas d'historique suffisant (`n_days < 3`), statut `REFERENCE_INSUFFISANTE` (pas de faux score).

### Slide 6 — Démonstration Live Docker (2 min)
Suivre un enregistrement de bout en bout devant le jury :
1. Montrer une ligne du CSV d'entraînement (`Zone 161`, `2025-01-15 08:12:00`).
2. Montrer son agrégat dans HDFS MR1, puis le profil moyen dans MR2 (`historical_profiles_run_2025_v1.csv`).
3. Montrer le rejeu Kafka de Mars 2025 sur `Zone 161` à `08:00` (pic synthétique de 38 courses vs moyenne ~16).
4. Afficher l'alerte explicable dans le Dashboard Streamlit (`http://localhost:8501`) avec `ecart`, `score`, `seuil`, `profile_version` et la note scientifique.

---

## 2. Questions fréquentes du jury (et réponses prêtes)

1. **« Pourquoi ne pas calculer la moyenne dans le Combiner MR1 ? »**  
   *Réponse :* Parce que la moyenne n'est pas associative : $\text{moy}(\text{moy}(A), \text{moy}(B)) \neq \text{moy}(A \cup B)$ quand les tailles des partitions diffèrent. On additionne donc uniquement `(count, sum_duration, valid_count)` dans le Combiner, et on divise dans le Reducer.

2. **« Comment évitez-vous qu'une journée manquante soit comptée comme zéro ? »**  
   *Réponse :* Grâce à `calendar_slots.csv` injecté via `MultipleInputs` dans MR2. Seules les dates réellement couvertes figurent dans le calendrier ; un créneau absent de MR1 mais présent dans le calendrier devient `0` (`T03`), tandis qu'un jour absent du calendrier n'est pas transformé en zéro (`T04`).

3. **« Comment garantissez-vous que Mars 2025 ne contamine pas l'historique ? »**  
   *Réponse :* À deux niveaux : (1) séparation physique des dossiers `train/` et `replay/` lors de la conversion Parquet->CSV ; (2) garde-fou actif dans `HourlyDemandMapper.java` (`p04.allowed.train.months=2025-01,2025-02`, `p04.strict.leakage=true`) validé par le test automatisé `T05`.

4. **« Que se passe-t-il si votre consommateur Kafka plante et redémarre ? »**  
   *Réponse :* `enable.auto.commit` est désactivé. L'offset Kafka n'est commité qu'après validation de la transaction SQLite qui insère `event_id` dans `processed_events (PRIMARY KEY)`. En cas de re-livraison, `INSERT OR IGNORE` retourne `0` ligne insérée et l'événement est ignoré (`T10`).

5. **« Est-ce du vrai temps réel ? »**  
   *Réponse :* Non, c'est du **temps réel simulé** par rejeu chronologique d'archives de mars 2025. Le fenêtrage est basé sur `event_time` (temps métier du trajet), pas sur l'horloge système.
