# 🚕 Big Data NY Taxi — Urban Mobility Monitoring (Lambda Architecture + Docker)

> **Module:** Big Data — Master 1 AI & Data Science (ISIMa, University of Monastir)  
> **Dataset Scope:** NYC Taxi & Limousine Commission (TLC) Yellow Trips — **Jan–Feb 2025** (Batch Reference) & **March 2025** (Simulated Real-Time Replay)

An end-to-end, containerized **Lambda Architecture** platform that ingests NYC taxi trip records, builds statistically sound hourly historical baselines in **Hadoop MapReduce**, streams chronological March 2025 trips through **Apache Kafka (KRaft)** with event-time windowing and watermarks, and serves explainable demand-spike alerts in a live **Streamlit + Plotly** dashboard.

---

## 🧭 System Architecture

```mermaid
flowchart LR
    subgraph PREP["1. Data Preparation (Python)"]
        SRC["NYC TLC Parquet / Demo Generator"] --> CONV["convert_parquet_to_csv.py<br/>NY DST + Quality + Split"]
        CONV -->|"Jan–Feb 2025"| TRAIN["train_historical_2025_01_02.csv<br/>+ calendar_slots.csv"]
        CONV -->|"March 2025"| REPLAY["replay_march_2025.csv"]
    end

    subgraph BATCH["2. Batch Layer (Hadoop HDFS + YARN)"]
        TRAIN --> HDFS["HDFS /p04/prepared"]
        HDFS --> MR1["MR1: HourlyDemandJob<br/>(Anti-Leakage + Aggregation)"]
        MR1 --> MR2["MR2: HistoricalProfileJob<br/>(Calendar Join + Pop. StdDev)"]
        MR2 --> PROF["historical_profiles_<run_ID>.csv"]
    end

    subgraph SPEED["3. Speed Layer (Kafka KRaft + Python)"]
        REPLAY --> REP["replayer.py<br/>(Chronological + speed-factor)"]
        REP -->|"Topic: nyc-taxi-trips"| KAFKA["Apache Kafka 3.8.0 (KRaft)"]
        KAFKA --> CONS["stream_consumer.py<br/>(1h Tumbling Windows + 15m Watermark)"]
        PROF --> CONS
    end

    subgraph SERVE["4. Serving Layer & Visualization"]
        CONS -->|"Idempotent Upsert"| DB[("SQLite WAL<br/>p04_serving.db")]
        CONS --> ALERTS["alerts.csv"]
        DB --> UI["Streamlit Dashboard<br/>http://localhost:8501"]
        PROF --> UI
        MR1 -.->|"Optional"| ML["Isolation Forest<br/>isolation_forest_eval.py"]
        ALERTS -.-> ML
    end
```

### Core Design Guarantees

- **Strict Temporal Separation (Anti-Leakage):** March 2025 data is strictly blocked from entering the Jan–Feb 2025 batch baseline (`p04.strict.leakage=true`).
- **True Zero vs. Missing Day Distinction:** MR2 joins MR1 outputs against an explicit coverage calendar (`calendar_slots.csv`) so valid zero-trip hours count toward the mean/std, while uncollected/missing days are excluded.
- **Event-Time Watermarking & Idempotency:** The Kafka consumer tracks an event-time watermark (`ALLOWED_LATENESS_MINUTES=15`), logs out-of-window late arrivals separately, and commits Kafka offsets manually only after atomic SQLite `INSERT OR IGNORE` transactions (zero double counting on restart).
- **Explainable Alerts:** Every alert exposes `observed_count`, `expected_mean`, `expected_std`, `ecart`, `score`, `threshold`, `rule_formula`, and `profile_version`.
- **Network Isolation:** All services run on an internal Docker network (`p04-net`), with web UIs bound strictly to `127.0.0.1` (`localhost`).

---

## 🐳 Containerized Infrastructure

Defined in [docker-compose.yml](docker-compose.yml):

| Service                          | Technology                         | Role in Lambda Architecture                                 | Local UI / Port         |
| :------------------------------- | :--------------------------------- | :---------------------------------------------------------- | :---------------------- |
| `namenode`, `datanode`           | Hadoop 3.3.6 (Java 11)             | Distributed **HDFS** storage (`/p04/...`)                   | `http://127.0.0.1:9870` |
| `resourcemanager`, `nodemanager` | Hadoop YARN 3.3.6                  | Scheduling and execution for **MR1 & MR2**                  | `http://127.0.0.1:8088` |
| `hadoop-client`                  | Hadoop 3.3.6 + Maven               | Java compilation, unit testing, and `hadoop jar` submission | —                       |
| `kafka`                          | Apache Kafka 3.8.0 (KRaft)         | Zookeeper-less event bus (`nyc-taxi-trips`)                 | Internal (`kafka:9092`) |
| `stream-consumer`                | Python 3.11 + `confluent-kafka`    | Continuous 1h tumbling windows, watermark, SQLite upsert    | —                       |
| `dashboard`                      | Streamlit + Plotly                 | Interactive Serving Layer dashboard                         | `http://127.0.0.1:8501` |
| `python-tools`                   | Python 3.11 + `pyarrow` + `pytest` | TLC download, Parquet→CSV prep, Kafka replay, test suite    | —                       |

---

## 📁 Project Structure

```text
big-data-ny-taxi/
├── docker/                     # Dockerfiles for Hadoop & Python environments
├── data-prep/
│   ├── download_tlc.py         # Official NYC TLC Parquet downloader + SHA-256 manifest
│   ├── convert_parquet_to_csv.py # Parquet -> normalized CSV, NY DST check, calendar generation
│   └── generate_control_datasets.py # Standalone deterministic demo & test dataset generator
├── mapreduce-java/
│   ├── pom.xml                 # Maven config (Hadoop 3.3.6 + JUnit 5)
│   ├── src/main/java/.../mr1/  # HourlyDemandJob (Mapper, Combiner, Reducer)
│   ├── src/main/java/.../mr2/  # HistoricalProfileJob (MultipleInputs Calendar + MR1 join)
│   └── src/test/java/.../      # LocalJobRunner tests (Mr1Test.java, Mr2Test.java)
├── speed-layer/
│   ├── replayer.py             # Controlled March 2025 chronological Kafka producer
│   ├── stream_consumer.py      # Event-time tumbling windows + watermark + SQLite idempotency
│   └── rules.py                # Explainable statistical alerting rules
├── dashboard/
│   └── app.py                  # Streamlit + Plotly monitoring & explainability UI
├── ml-extension/
│   └── isolation_forest_eval.py # Optional scikit-learn Isolation Forest comparison
├── tests/
│   └── test_speed_and_rules.py # Pytest suite for speed layer, rules, idempotency & DST
├── scripts/
│   ├── run_demo_windows.ps1    # Full Windows end-to-end demo script
│   ├── run_all_tests.sh        # Automated test runner (Java + Python)
│   ├── 01_build_java.sh        # Maven clean test package
│   ├── 02_prepare_hdfs.sh      # Upload training CSV & calendar to HDFS
│   ├── 03_run_mr1.sh           # Execute MR1 on YARN & save logs
│   ├── 04_run_mr2.sh           # Execute MR2 on YARN & export serving profile CSV
│   └── 05_run_speed_demo.sh    # Create Kafka topic & run March 2025 replay
├── docker-compose.yml
└── .env.example
```

---

## 🚀 Quick Start

### Step 0 — Environment Setup

Make sure **Docker Desktop** (Linux containers) is running, then create `.env`:

```powershell
# Windows PowerShell
Copy-Item .env.example .env
```

```bash
# Linux / macOS
cp .env.example .env
```

### Option A — One-Command End-to-End Demo (Windows PowerShell)

Runs the entire pipeline automatically (Docker startup, demo data generation, Java build/tests, HDFS load, MR1 & MR2, Kafka replay with late-event injection, and Python tests):

```powershell
.\scripts\run_demo_windows.ps1
```

### Option B — Step-by-Step Execution (Linux / macOS / Windows)

1. **Start the Docker stack:**

   ```bash
   docker compose up -d --build
   ```

2. **Prepare datasets (choose one mode):**
   - **Fast standalone demo dataset** (includes synthetic spikes & missing-history zone):
     ```bash
     docker compose run --rm python-tools python /workspace/data-prep/generate_control_datasets.py
     ```
   - **Official NYC TLC 2025 Parquet data** (`--tier` supports `small` = 10k, `medium` = 100k, `large` = 500k rows/file, or `full`):
     ```bash
     docker compose run --rm python-tools python /workspace/data-prep/download_tlc.py
     docker compose run --rm python-tools python /workspace/data-prep/convert_parquet_to_csv.py --tier medium
     ```

3. **Compile and unit-test Java MapReduce jobs:**

   ```bash
   docker compose exec hadoop-client bash /workspace/scripts/01_build_java.sh
   ```

4. **Load HDFS and run Batch Jobs (MR1 → MR2):**

   ```bash
   docker compose exec hadoop-client bash /workspace/scripts/02_prepare_hdfs.sh
   docker compose exec hadoop-client bash /workspace/scripts/03_run_mr1.sh run_2025_v1
   docker compose exec hadoop-client bash /workspace/scripts/04_run_mr2.sh run_2025_v1
   ```

   > **Anti-Overwrite Protection:** MR1 and MR2 fail explicitly if the target HDFS output directory already exists. When re-running, increment the run ID (e.g., `run_2025_v2`) or reset volumes with `docker compose down -v`.

5. **Run the Speed Layer (Kafka topic + March 2025 chronological replay):**

   ```bash
   bash scripts/05_run_speed_demo.sh
   ```

   _(On Windows PowerShell, use the two `docker compose` commands inside `scripts/05_run_speed_demo.sh` or run `.\scripts\run_demo_windows.ps1`.)_

6. **Explore the Web UIs:**
   - **Streamlit Observability Dashboard:** http://localhost:8501
   - **HDFS NameNode UI:** http://localhost:9870
   - **YARN ResourceManager UI:** http://localhost:8088

---

## 🧪 Testing & Validation (T01–T10)

### Run the Automated Control Suite

**Linux / macOS / Git Bash:**

```bash
bash scripts/run_all_tests.sh
```

**Windows PowerShell:**

```powershell
# 1. Java MapReduce unit & LocalJobRunner integration tests (T01..T05 + non-overwrite)
docker compose exec -T hadoop-client bash -c "cd /workspace/mapreduce-java && mvn test"

# 2. Python Speed Layer, Alert Rules, Idempotency & NY DST tests (T06, T07, T08, T10)
docker compose run --rm python-tools pytest -v /workspace/tests/test_speed_and_rules.py
```

### Control Requirements Coverage

| Test ID | Requirement Tested                                                                       | Verification Method / Location                               |
| :------ | :--------------------------------------------------------------------------------------- | :----------------------------------------------------------- |
| **T01** | Exact hourly aggregation (`count`, `sum_duration`, `sum_distance`, averages)             | `Mr1Test.java` (`LocalJobRunner`)                            |
| **T02** | Malformed/invalid records rejected; negative duration & missing distance neutralized     | `Mr1Test.java` & `P04Counters`                               |
| **T03** | Valid zero-trip calendar slots included in `mean_count` & `std_count`                    | `Mr2Test.java` (`LocalJobRunner`)                            |
| **T04** | Missing/uncollected days excluded from `calendar_slots.csv` (not treated as zero)        | `Mr2Test.java` & `convert_parquet_to_csv.py`                 |
| **T05** | Temporal leakage guard rejects March 2025 records in Jan–Feb batch input                 | `Mr1Test.java` (`p04.strict.leakage=true`)                   |
| **T06** | Event-time watermark (`15m` lateness) rejects closed-window late events (+ NY DST check) | `test_speed_and_rules.py` & `replayer.py --inject-late-test` |
| **T07** | Explainable spike alert triggered when `observed > mean + k * max(std, s_min)`           | `test_speed_and_rules.py` & Demo Zone `161` at `08:00`       |
| **T08** | Zone with insufficient/missing history outputs `REFERENCE_INSUFFISANTE` (no fake score)  | `test_speed_and_rules.py` & Demo Zone `260`                  |
| **T09** | Scalability comparison across data tiers (`small` / `medium` / `large`)                  | Run MR1 across tiers & inspect `logs/mr1_<run_ID>.log`       |
| **T10** | Consumer restart idempotency (zero double counting via SQLite `processed_events`)        | `test_speed_and_rules.py` & manual Kafka offset commits      |

---

## 📊 Data Contracts & Alerting Formulas

- **Normalized Input CSV (`data-prep/convert_parquet_to_csv.py`):**  
  `pickup_datetime,dropoff_datetime,PULocationID,DOLocationID,trip_distance` _(Timezone `America/New_York`, duration in minutes, distance in miles)_.
- **MR1 Output (`/p04/mr1/hourly_counts/<run_ID>/`):**  
  `zone,date,hour,count,sum_duration,sum_distance,avg_duration,avg_distance`
- **MR2 Output (`/p04/mr2/historical_profiles/<run_ID>/`):**  
  `zone,day_of_week,hour,n_days,mean_count,std_count,status`  
  _(ISO `day_of_week`: `1`=Monday .. `7`=Sunday; **population standard deviation**: $\sigma = \sqrt{\frac{1}{n}\sum (x_i - \mu)^2}$)._
- **Explainable Alert Rule (`speed-layer/rules.py`):**  
  $$\text{threshold} = \mu + k \cdot \max(\sigma, s_{\min}) \quad (\text{defaults: } k = 2.0,\ s_{\min} = 5.0)$$
  - `HAUSSE_DEMANDE_OBSERVEE` if $\text{observed} > \text{threshold}$
  - `NORMAL` otherwise
  - `REFERENCE_INSUFFISANTE` if profile is missing or `n_days < MIN_PROFILE_DAYS` (default `3`)
    > **Scientific Note:** Alerts indicate an **observed surge in TLC pickup demand**, not a direct measurement of road traffic congestion.

---

## 🤖 Optional Machine Learning Extension

After running MR1 and producing alerts in `data/serving/alerts.csv`, you can benchmark the explainable statistical rule against a `scikit-learn` **Isolation Forest** trained strictly on Jan–Feb 2025 MR1 hourly counts:

```bash
docker compose run --rm python-tools python /workspace/ml-extension/isolation_forest_eval.py \
  --mr1-dir /workspace/data/serving/mr1_run_2025_v1
```

Outputs comparative predictions and synthetic perturbation (`x4`) detection rates to `data/serving/ml_isolation_forest_comparison.csv`.
