# Architecture (corrected flow)

```mermaid
flowchart TD
  A1[CIC-IDS2017 Replay] --> K[(Kafka: netflow / fw_logs)]
  A2[FortiGate Simulator] --> K
  K --> S[Spark Structured Streaming]
  S -->|raw| B[(ADLS Gen2 Delta: Bronze)]
  S -->|clean| SI[(ADLS Gen2 Delta: Silver)]
  S -->|clean| K2[(Kafka: silver_events)]
  S -->|bad rows| D[(Kafka: dlq)]
  K2 --> R[Spark rules: port scan / brute force / blocked spike]
  R --> KA[(Kafka: alerts)]
  K2 --> CH[(ClickHouse silver_events)]
  KA --> CH2[(ClickHouse alerts)]
  CH --> DBT[dbt Gold models + tests]
  DBT --> G[Grafana]
  CH2 --> G
  KA --> T[Telegram notifier]
  SI -.offline.-> ML[XGBoost training] -.-> CMP[Rules vs ML evaluation]
  KV[Key Vault + Service Principal] -.secrets.-> S
  AF[Airflow: dbt run/test] -.-> DBT
  CI[GitHub Actions] -.-> Repo
```

Notes
- ClickHouse reads Kafka directly via Kafka-engine tables + materialized views (no custom loader).
- Detection runs one query per (rule, source_type) so each has its own watermark.
- Blocked-traffic rule uses a fixed threshold; the 3x hourly baseline is a future improvement.
