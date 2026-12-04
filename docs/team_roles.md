# Team roles and folder ownership

| # | Role | Owns |
|---|------|------|
| 1 | Data Source & Ingestion | `producer/`, `kafka/` |
| 2 | Streaming Processing (Spark) | `spark/`, `docs/schema.md` |
| 3 | Cloud & DevOps | `docker-compose*.yml`, `azure/`, `airflow/`, `.github/` |
| 4 | Detection Engineer | `detection/`, `tests/test_detect_rules.py` |
| 5 | Analytics Engineer | `dbt/`, `grafana/`, `clickhouse/` |
| 6 | ML & Documentation | `ml/`, `docs/` |

Rules: no direct push to `main`; one PR per task; reviewer from an adjacent role.
