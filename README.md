<div>

# Network Observability & Security Data Platform

**A Network Monitoring and Threat Detection Data Platform** | DEPI Data Engineering Track | Team 3

The platform ingests firewall logs and network flows in real time through **Kafka**, processes them with **Spark Structured Streaming**, stores the complete history in **Delta Lake on Azure (ADLS Gen2)**, delivers fast analytics from **ClickHouse** to **Grafana** dashboards, detects threats first through explicit rules and then through a machine-learning model (**XGBoost + Isolation Forest**), and automatically sends alerts to **Telegram**.

<p align="center"><img src="docs/gifs/architecture.gif" width="820" alt="architecture"></p>

> The diagram is simplified: it does not show Telegram, Azure security, or DevOps (all of which are included in the project and documented in the sections below). It connects the AI-IPS model directly to the data sources.

> **About the animated images in this file:** These are code-generated illustrations (`docs/make_gifs.py`) intended to explain the concepts; they are not screen recordings of an actual machine. Real figures from the team's runs are explicitly identified (such as 49,999 and 1,119). Any other numbers shown in the illustrations (such as the Grafana dashboard and model example) are **for illustration only**.

## Table of Contents

1. [Problem and Objectives](#1-problem-and-objectives)
2. [Architecture and Data Flow](#2-architecture-and-data-flow)
3. [Technologies Used](#3-technologies-used)
4. [Data: CIC-IDS2017 and the Simulator](#4-data-cic-ids2017-and-the-simulator)
5. [Silver Schema](#5-silver-schema)
6. [Kafka](#6-kafka)
7. [Spark Processing](#7-spark-processing)
8. [Detection Rules](#8-detection-rules)
9. [Machine Learning Model (AI-IPS)](#9-machine-learning-model-ai-ips)
10. [ClickHouse anddbt](#10-clickhouse-anddbt)
11. [Grafana andTelegram](#11-grafana-andtelegram)
12. [Azure](#12-azure)
13. [Project Structure](#13-project-structure)
14. [Running the Project](#14-running-the-project)
15. [Verifying That Everything Works](#15-verifying-that-everything-works)
16. [Team Workflow and CI](#16-team-workflow-and-ci)
17. [Common Issues and Solutions](#17-common-issues-and-solutions)
18. [Current Status and Project Limitations](#18-current-status-and-project-limitations)
19. [Command Reference](#19-command-reference)

## 1. Problem and Objectives

Security teams cannot manually review millions of network records. This platform turns those records into metrics, dashboards, and actionable alerts.

**Measurable objectives:** Top Talkers, Bandwidth, Blocked Traffic, VPN Activity, Port Scan Detection, and Brute Force Detection (using rules first, then ML, followed by a comparison of both approaches).

**Instructor review decision (Mohamed Abdullah, October 2026):** The project was approved. Its core is open source (Kafka, Spark, ClickHouse, Grafana, and Airflow), with a small Azure layer. Implemented recommendations: labeled data plus a simulator, ADLS Gen2 instead of MinIO, Service Principal and Key Vault, fewer tools, rule-based detection before ML with a comparison between them, and a unified schema.

## 2. Architecture and Data Flow

1. **Sources:** A CIC-IDS2017 Replay script (topic `netflow`) and a FortiGate simulator (topic `fw_logs`).
2. **Kafka:** Separates data producers from data consumers.
3. **Spark:** Writes **Bronze** (raw) and **Silver** (clean and standardized) to Delta, sends valid records to `silver_events`, and sends rejected records to `dlq`.
4. **Detection rules (Spark):** Read `silver_events` and write alerts to `alerts`.
5. **ClickHouse:** Reads `silver_events` and `alerts` directly from Kafka (Kafka engine).
6. **dbt:** Builds and tests the **Gold** layer inside ClickHouse.
7. **Grafana:** Displays dashboards using data from ClickHouse.
8. **Telegram:** A script reads `alerts` and sends notifications to a phone.
9. **AI-IPS (ML):** A model reads the source data (CIC-IDS2017 files) directly, without passing through Kafka or Spark. It classifies Flows and is compared with the rule-based approach.

**Key design decisions:** ClickHouse stores the Gold layer and alerts (as recommended by the instructor), while ADLS stores only Bronze and Silver. No additional loader is needed because ClickHouse consumes data directly from Kafka.

## 3. Technologies Used

| Tool | Role |
|---|---|
| Apache Kafka (KRaft) | Message broker, without ZooKeeper |
| Spark Structured Streaming | Stream processing and detection rules |
| ADLS Gen2 + Delta Lake | Data lake (Bronze and Silver) on Azure |
| Service Principal + Key Vault | Secure access to Azure without embedding keys in code |
| ClickHouse | Fast analytical database (Silver, Alerts, and Gold) |
| dbt (dbt-clickhouse) | Gold layer and data quality tests |
| Grafana | Dashboards |
| Airflow (optional) | Scheduling `dbt run` and `dbt test` |
| Docker Compose | Run services locally with a single command |
| GitHub Actions | CI: code checks and tests |
| XGBoost + Isolation Forest | Detection model (AI-IPS) |

**Removed based on the recommendations:** MinIO (replaced by ADLS), Great Expectations (replaced by dbt tests), Superset, Alertmanager, SNMP Exporter, and OpenLineage.

## 4. Data: CIC-IDS2017 and the Simulator

- **CIC-IDS2017 (TrafficLabelling version):** Approximately 2.8 million Flows across 5 days, stored in 8 CSV files with a total size of approximately 1.1 GB. The data includes `Source IP` and `Timestamp`. Attacks: Tuesday (FTP/SSH-Patator), Wednesday (DoS and Heartbleed), Thursday (Web Attacks and Infiltration), and Friday (Botnet, PortScan, and DDoS).
- **Simulator (Python):** Generates FortiGate logs in syslog format (`key=value`) and VPN events, and injects attacks (Port Scan, Brute Force, and Blocked spike), because the original dataset does not include Firewall or VPN data.

**Data issues and their solutions:** Column names contain spaces (`strip`); `Infinity` and `NaN` values are converted to null; unusual characters in Thursday’s Labels are converted to `-`; hours 1 through 7 are interpreted as PM (12 hours are added); duplicate rows are removed.

### Timestamp Rebasing

<p align="center"><img src="docs/gifs/replay_rebase.gif" width="820" alt="timestamp rebasing"></p>

The Windows and Watermark depend on `event_time`, so the Replay process recalculates it: files are ordered by day on a single timeline (with a one-minute gap between days), starting **48 hours before execution**. The time intervals between Flows are preserved, and `--speed` changes only the sending rate.

## 5. Silver Schema

| Column | Type | Nullable? | Description |
|---|---|---|---|
| `event_time` | timestamp (UTC) | No | Event timestamp |
| `source_type` | string | No | `netflow` or `fw_logs` |
| `src_ip` | string | No | Source (for VPN: remote user address) |
| `dst_ip` | string | Yes | Destination |
| `dst_port` | int | Yes | Destination port |
| `protocol` | string | Yes | TCP / UDP / ICMP |
| `action` | string | Yes | `allow` or `deny` |
| `bytes` / `packets` | long | Yes | Total (sent + received) |
| `flow_duration` | long | Yes | In microseconds |
| `user` | string | Yes | VPN user |
| `vpn_event` | string | Yes | `login_success` / `login_failed` / `logout` |
| `label` | string | Yes | BENIGN or attack name (for evaluation and ML only) |

Rules: `label` is never used in detection rules. Records without `event_time` or `src_ip` are sent to `dlq`. Delta also includes an additional `event_date` column for partitioning.

## 6. Kafka

<p align="center"><img src="docs/gifs/kafka_topics.gif" width="820" alt="kafka topics"></p>

| Topic | Producer | Consumer |
|---|---|---|
| `netflow` | Replay | Spark |
| `fw_logs` | Simulator | Spark |
| `silver_events` | Spark Silver | ClickHouse andDetection Rules |
| `alerts` | Detection Rules | ClickHouse andTelegram |
| `dlq` | Spark Silver | Manual inspection |

- Port `9092` is for applications running on your host machine, while `19092` is for containers inside Docker.
- Automatic Topic creation is disabled, and the container `kafka-init` creates them (then exits with status `Exited (0)` which is expected).
- **Warning:** Kafka has no persistent volume, so every `docker compose down` deletes its messages. Afterward, Spark checkpoints must also be deleted.

## 7. Spark Processing

<p align="center"><img src="docs/gifs/spark_flow.gif" width="820" alt="spark bronze silver"></p>

Spark runs **locally on the Mac** (not in Docker) to save memory. It runs seven streaming jobs in a single session: Bronze, Silver, and five detection rules.

- **Bronze:** Raw messages exactly as received, partitioned by `topic` and`ingest_date`.
- **Silver:** Transforms records into the unified schema. Valid records are written to Delta and `silver_events`, while rejected records are sent to `dlq`.
- **Requirements:** Java 17 and Python **3.12** (not 3.13 or 3.14, because PySpark 3.5.1 does not support them).
- `LAKE_MODE=local` writes to a local directory on your machine, while`LAKE_MODE=azure` writes to `abfss://` (ADLS).
- **Azure authentication methods:** Service Principal + secret in `.env`, Service Principal + **Key Vault** (recommended), or Storage Key (temporary alternative).

```
python spark/run.py                         # Bronze + Silver + Detection
python spark/run.py --jobs silver detect    # Without Bronze to save memory
```

## 8. Detection Rules

<p align="center"><img src="docs/gifs/detection_rules.gif" width="820" alt="port scan rule"></p>

| Rule | Definition (Spark window) | Severity |
|---|---|---|
| Port Scan | The same `src_ip` reaches more than **100** different ports within **one minute** | High |
| Brute Force | More than **20** failed attempts within **5 minutes** | High |
| Blocked-traffic spike | More than **50** denied connections within **one minute** | Medium |
| Data Exfiltration | (Planned) | Critical |

- In `fw_logs`: Brute Force means `login_failed` events. In `netflow`: more than 20 connections to ports 21, 22, or 3389.
- Port Scan uses `approx_count_distinct` because Spark Streaming does not support exact `countDistinct` over windows.
- **Watermark = 5 minutes:** An alert appears after the data time advances beyond the window by five minutes, so the final window in a Replay file may not appear.
- All thresholds are defined in `detection/rules_config.py`.
- **Known limitation:** The Blocked-traffic rule uses a fixed threshold rather than three times the hourly baseline mentioned in the review.

## 9. Machine Learning Model (AI-IPS)

<p align="center"><img src="docs/gifs/ml_pipeline.gif" width="820" alt="AI-IPS pipeline"></p>

The model (developed by the team; its files are: `selector.pkl` and`scaler.pkl` and`xgb_binary.pkl` and`xgb_type.pkl` and`iforest.pkl` and`config.json`) operates in the following order, based on the notebook and file inspection:

1. **84 columns:** 78 columns from CICFlowMeter plus 6 derived columns:
   - `bytes_ratio` = `Total Fwd Packets / (Total Backward Packets + 1)`
   - `packet_ratio` = `Total Length of Fwd Packets / (Total Length of Bwd Packets + 1)`
   - `flow_intensity` = `Flow Bytes/s / (Flow Packets/s + 1)`
   - `fwd_bwd_diff` = `Total Fwd Packets - Total Backward Packets`
   - `total_pkts` = `Total Fwd Packets + Total Backward Packets`
   - `pkt_len_ratio` = `Total Length of Fwd Packets / (Total Length of Bwd Packets + Total Fwd Packets + 1)`
   - After calculation, any `inf` or `NaN` value is converted to `0`.
2. **`selector.pkl`:** `SelectKBest(mutual_info_classif, k=35)` selects 35 columns from the 84.
3. **`scaler.pkl`:** `StandardScaler` is applied to the 35 selected columns.
4. **`xgb_binary.pkl`:** Estimates the probability that a Flow is an attack. **`iforest.pkl`:** Produces an anomaly score (`-decision_function`, followed by min-max normalization).
5. **Combination:** `0.5 * XGBoost + 0.5 * IsolationForest` (`W_SUP=0.5` and `W_HST=0.5`). The decision is: a combined score `> THR_MAIN` (approximately 0.4932) means an attack.
6. **`xgb_type.pkl`:** Identifies one of 14 attack types (their order is defined in `attack_types` in `config.json`). It is applied only to Flows classified as attacks.

**Important considerations when connecting the model to the data:**
- The model requires the complete set of CICFlowMeter columns, while the current Producer sends only 13 fields to Kafka. Therefore, the model must either read directly from CSV files (for offline evaluation), or the Producer must be extended to send the required columns.
- The model requires the complete set of CICFlowMeter columns, while the current Producer sends only 13 fields to Kafka. Therefore, the model must either read directly from CSV files (offline evaluation), or the Producer must be extended to send the required columns.
- `config.json` contains `trained_on = FULL_dataset_all_8_days`: the model was trained on all days. **Evaluating it on the same data produces optimistic results** and does not represent performance on new attacks; mention this in the report.
- `config.json` contains `trained_on = FULL_dataset_all_8_days`: the model was trained on all days. **Evaluating it on the same data produces optimistic results** and does not represent performance on new attacks; mention this in the report.

## 10. ClickHouse anddbt

<p align="center"><img src="docs/gifs/clickhouse_dbt.gif" width="820" alt="clickhouse and dbt"></p>

`clickhouse/init.sql` runs automatically **once** on the first startup (when the volume is empty). It creates `silver_events` and `alerts` in the `netobs` database, Kafka engine tables (`kafka_silver_events` and `kafka_alerts`), and Materialized Views (`mv_silver_events` and `mv_alerts`) that automatically move the data.

**dbt models (the `gold` database):** `gold_top_talkers`, `gold_bandwidth_minute`, `gold_blocked_traffic`, `gold_vpn_activity`, and `gold_alert_summary`. Tests: `not_null` and `accepted_values` (`source_type`, `action`, and `severity`).

```
python3.12 -m venv .venv-dbt && source .venv-dbt/bin/activate
pip install -r dbt/requirements.txt
make dbt
```

## 11. Grafana andTelegram

<p align="center"><img src="docs/gifs/grafana_dashboard.gif" width="820" alt="grafana dashboard mock"></p>

> The image above is an **illustrative mockup** of the dashboard, not a real screenshot.

- Access: `http://localhost:3000`; username: `admin`; password: `GRAFANA_PASSWORD`. Dashboard: **Dashboards ← NetObs ← Network Observability & Security**.
- The ClickHouse data source and dashboard are provisioned automatically.
- Panels: Total events, Alerts, Denied connections, Failed VPN logins, Bandwidth, Blocked traffic, Top talkers, VPN failed logins, Alerts by rule, and Latest alerts.
- **Set the time range to Last 3 days**, because Replay data is timestamped 48 hours in the past; otherwise, the dashboard will show "No data".

**Telegram:** Create a bot using **@BotFather** (`/newbot`) to obtain a Token. Send a message to the bot, then open `https://api.telegram.org/bot<TOKEN>/getUpdates` and retrieve `chat.id`. Add both values to `.env` (`TELEGRAM_BOT_TOKEN` and `TELEGRAM_CHAT_ID`), then run `python detection/telegram_notifier.py`. It reads from the **latest offset**, so start it **before** generating alerts. It suppresses duplicate alerts for the same (rule, source) within five minutes.

## 12. Azure

<p align="center"><img src="docs/gifs/azure_setup.gif" width="820" alt="azure setup"></p>

| Item | Name |
|---|---|
| Resource Group | `rg-netobs-dev` |
| Storage Account (ADLS Gen2, Hierarchical namespace enabled) | `netobsdl742` (your name must contain lowercase letters and numbers only) |
| Containers | `bronze` and`silver` and`checkpoints` |
| App registration (Service Principal) | `sp-netobs-spark` |
| Storage role | `Storage Blob Data Contributor` |
| Key Vault | `kv-netobs-742` |
| Secret inside it | `spark-client-secret` |
| Budget | `netobs-budget` ($10, alert at 80%) |

**Setup steps (Portal):** Resource Group ← Storage Account (enable **Hierarchical namespace** in the Advanced tab; it cannot be enabled after creation) ← Containers ← App registration + Client secret (copy the **Value** column immediately) ← assign the `Storage Blob Data Contributor` role to the Service Principal on the Storage Account ← Key Vault (RBAC), grant yourself `Key Vault Secrets Officer`, then add the secret ← Budget.

**`.env` configuration for running on Azure:**
```
LAKE_MODE=azure
AZURE_STORAGE_ACCOUNT=netobsdl742
AZURE_TENANT_ID=...
AZURE_CLIENT_ID=...
AZURE_CLIENT_SECRET=          # Leave empty when using Key Vault
KEYVAULT_NAME=kv-netobs-742
KEYVAULT_SECRET_NAME=spark-client-secret
```
When using Key Vault, run `az login` before starting Spark. If your university prevents you from creating a Service Principal, use `AZURE_STORAGE_KEY` as a temporary alternative.

**Evidence that the layer is working:** Delta files (`_delta_log` andThe files parquet) In `bronze` and`silver`:
```
az storage fs file list -f silver --account-name netobsdl742 --auth-mode login -o table
```
Common errors: `403 AuthorizationPermissionMismatch` (the role has not been granted or activated; wait five minutes), and `invalid client secret` (you copied the Secret ID instead of the Value). After submission: `az group delete -n rg-netobs-dev --yes --no-wait`.

## 13. Project Structure

```
├── docker-compose.yml          # Kafka + ClickHouse + Grafana
├── docker-compose.airflow.yml  # Airflow (optional)
├── .env.example                # Environment variable template (copy to .env)
├── Makefile                    # Shortcuts
├── kafka/create_topics.sh      # Manually create Topics (alternative)
├── clickhouse/init.sql         # ClickHouse tables
├── producer/                   # replay_cic.py + fw_simulator.py + fw_format.py
├── shared/cic.py               # Shared CIC data cleaning
├── spark/                      # run.py + config.py + jobs.py + transforms.py + detect.py
├── detection/                  # rules_config.py + rules_batch.py + telegram_notifier.py
├── dbt/                        # Gold models + tests + profiles
├── grafana/                    # provisioning + dashboard
├── ml/                         # train_xgb.py + evaluate.py + inspect_models.py (+ artifacts not uploaded)
├── airflow/dags/               # Batch DAGs
├── azure/setup_azure.sh        # Set up Azure with one command (optional)
├── tests/                      # pytest
├── docs/                       # schema + architecture + team roles + gifs + make_gifs.py
├── data/                       # CSV files (not stored on GitHub)
└── .github/workflows/ci.yml    # CI
```

## 14. Running the Project

<p align="center"><img src="docs/gifs/terminal_run.gif" width="820" alt="terminal run"></p>

> The outputs shown in the image (`Healthy`, `49,999`, `netflow 49999`, and `fw_logs 1119`) are **real results** from the team’s run.

**Requirements:** macOS with Docker Desktop (Memory = 4 GB), Java 17, Python **3.12**, and CSV files in `data/`.

```
brew install openjdk@17 python@3.12
/opt/homebrew/bin/python3.12 -m venv .venv
source .venv/bin/activate
pip install -r producer/requirements.txt -r spark/requirements.txt -r detection/requirements.txt pytest ruff pandas numpy
cp .env.example .env
python -m pytest -q          # Expected: 10 passed
```
In `.env`: set `LAKE_MODE=local` initially, and set `LOCAL_LAKE_PATH` to a simple path with no non-English characters or spaces (for example, `/Users/<your-name>/netobs-lake`). Also set passwords for `CLICKHOUSE_PASSWORD` and `GRAFANA_PASSWORD`.

**1) Infrastructure:**
```
docker compose down -v
docker compose up -d
docker compose ps -a                # kafka-init should show Exited (0)
```
**2) Spark (Terminal 1; keep it running):**
```
source .venv/bin/activate
python spark/run.py
```
Expected: `[spark] lake mode = local  jobs = ['bronze', 'silver', 'detect']`. Warnings `WARN` are normal.

**3) Data (Terminal 2):**
```
python producer/replay_cic.py --only tuesday --limit 50000 --speed 0
python producer/fw_simulator.py --rate 20 --duration 60
```
**4) Alert testing:**
```
python producer/replay_cic.py --only portscan --speed 0
python producer/fw_simulator.py --rate 20 --duration 400 --attack portscan --inject-every 60
```
**5) Gold and ML:**
```
make dbt                                # In the dbt environment
python ml/train_xgb.py --nrows 300000   # Baseline XGBoost model
python ml/evaluate.py                   # Compare rules with the model
```
**6) To run on Azure:** Complete Section 12, then change `LAKE_MODE=azure` and reset the state (`docker compose down -v` Then run `up -d`) then restart Spark.

**Reset:** Run `docker compose down -v`, then `rm -rf ~/netobs-lake` (or delete the contents of the Azure containers). After every `down`, checkpoints must be deleted. Replaying without resetting will duplicate the data.

## 15. Verifying That Everything Works

| Stage | Command | Expected result |
|---|---|---|
| Docker | `docker compose ps -a` | `kafka` Healthy, and `kafka-init` Exited (0) |
| Topics | `docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:19092 --list` | `alerts` and`dlq` and`fw_logs` and`netflow` and`silver_events` |
| ClickHouse | `docker exec clickhouse clickhouse-client -u netobs --password PW -q "SHOW TABLES FROM netobs"` | 6 tables |
| Data arrival | `SELECT source_type, count() FROM netobs.silver_events GROUP BY source_type` | `netflow` equals the number of Replay messages |
| Lake | `ls ~/netobs-lake/bronze/events ~/netobs-lake/silver/events` | `_delta_log` and partitions |
| Alerts | `SELECT rule, count() FROM netobs.alerts GROUP BY rule` | Greater than zero after replaying attack files |
| Gold | `SHOW TABLES FROM gold` | 5 tables |
| Tests | `python -m pytest -q` | `10 passed` |

## 16. Team Workflow and CI

<p align="center"><img src="docs/gifs/team_workflow.gif" width="820" alt="team workflow"></p>

- Do not push directly to `main`: create a branch (`feature/...`) for each task, then submit a Pull Request for review by a member of an adjacent role.
- **GitHub Actions:** `ruff check .`, `pytest -q` (Spark tests are skipped because they require pyspark), and `docker compose config -q`.
- Never commit secrets (`.env` is ignored). Share them privately or through Key Vault.

| # | Role | Directories |
| 1 | Data Source & Ingestion | `producer/`, `kafka/` |
| 2 | Streaming (Spark) | `spark/`, `docs/schema.md` |
| 3 | Cloud & DevOps | `docker-compose*.yml`, `azure/`, `airflow/`, `.github/` |
| 4 | Detection Engineer | `detection/` |
| 5 | Analytics Engineer | `dbt/`, `grafana/`, `clickhouse/` |
| 6 | ML & Documentation | `ml/`, `docs/` |
| 6 | ML & Documentation | `ml/`, `docs/` |

## 17. Common Issues and Solutions

| Issue | Solution |
|---|---|
| `zsh: command not found: az` | `brew install azure-cli` |
| `no such service: #` or `grep: #: No such file` | Copy only the command, without comments after `#` |
| Spark tests fail with `PicklingError` and `RecursionError` | Use Python 3.12 (newer versions are not supported by PySpark 3.5.1) |
| `ModuleNotFoundError: pandas` from `pytest` | Run `python -m pytest` and make sure `.venv` is activated only once |
| Spark/Delta path issues | Set `LOCAL_LAKE_PATH` to a simple path with no non-English characters or spaces |
| `silver_events` is empty | Make sure Spark is running and Replay printed `done`, then check the logs |
| ClickHouse has no tables | `init.sql` runs only once: `docker compose down -v && docker compose up -d` |
| Grafana: No data | Set the time range to Last 3 days |
| No alerts | Send files containing attacks and wait for the watermark (5 minutes) |
| Duplicate data | Replay was run again without resetting |
| Spark behaves unexpectedly after Kafka restarts | Delete the checkpoints (`rm -rf ~/netobs-lake`) |
| Azure `403` | The `Storage Blob Data Contributor` role has not been granted or activated |
| `libomp.dylib` with XGBoost on Mac | `brew install libomp` |

## 18. Current Status and Project Limitations

- **Tested:** Data cleaning, syslog formatting, Spark transformations, and detection rules (10 tests).
- **Observed during the team’s run:** Docker (all three services, Topics, and six tables); Spark started without errors; **49,999** `netflow` messages and **1,119** `fw_logs` messages reached ClickHouse; Delta files were created in Bronze and Silver.
- **The team still needs to complete and document:** Grafana dashboards populated with data, Telegram alerts, dbt, the comparison between rules and the model (`comparison_*.csv`), integration of the AI-IPS model with the data (document the script used and its results), and Azure screenshots.
- **Known limitations:** The Blocked-traffic threshold is fixed (there is no baseline), the Exfiltration rule has not been implemented, evaluating the model on data it was trained on is optimistic, and the Gold layer exists only in ClickHouse.
- **Potential future enhancements:** Terraform, Event Hubs, Databricks, Prometheus, Data Factory, and an attack-type classification model with SHAP.

## 19. Command Reference

```
docker compose up -d           # Start
docker compose ps -a           # Check status
docker compose down -v         # Full reset
python spark/run.py            # Spark
python producer/replay_cic.py --only tuesday --speed 0
python producer/fw_simulator.py --rate 20 --inject-every 60
python detection/telegram_notifier.py
make dbt                       # Gold + tests
python -m pytest -q            # Tests
python docs/make_gifs.py       # Regenerate animated images (requires pillow and matplotlib)
```

</div>
