# Local deployment and security

The Compose stack is a development deployment for a trusted machine. Keep Kafka and ClickHouse on a private interface and keep Grafana behind authentication and HTTPS before allowing remote access.

## Current runtime

- Kafka 3.8.0 is healthy; ClickHouse 24.8 and Grafana 11.2.0 are running.
- Grafana uses the pinned ClickHouse plugin 4.14.0 and the read-only `grafana_reader` account. That account has only `SELECT ON netobs.*`.
- The ClickHouse Silver feature migration is already reflected in the live schemas. It replaces only the Kafka Engine source and materialized view while preserving the `clickhouse_silver` group. Do not rerun `clickhouse-migrate` casually.
- The optional HTTPS profile is active locally: Grafana is available through Caddy at `https://localhost:8443`; HTTP at `http://localhost:8081` redirects to HTTPS. Grafana's direct HTTP port `3000` remains loopback-only and redirects to the HTTPS root URL.
- Kafka `9092` and ClickHouse `8123`/`9000` are still bound to all host interfaces in the current containers. The Compose source specifies loopback bindings, but applying those changes requires recreation of the stateful containers. Until separately approved and applied, do not expose these ports to untrusted networks.

## Secrets

Copy `.env.example` to `.env` for a new local installation, then set unique random values for `CLICKHOUSE_PASSWORD`, `CLICKHOUSE_GRAFANA_PASSWORD`, and `GRAFANA_PASSWORD`. Keep `.env` out of source control and never paste secret values into logs or commands. Azure credentials should be rotated through the approved secret store before restarting the Spark job; an earlier diagnostic exposed an Azure credential, and rotation/restart has not been authorized.

## Optional Grafana HTTPS profile

`docker-compose.https.yml` adds Caddy `2.11.9-alpine`, with loopback-only defaults. The local profile uses Caddy's local certificate for `localhost`; browsers will warn until that CA is explicitly trusted. Caddy's certificate and configuration live in the named `grafana_https_data` and `grafana_https_config` volumes. Do not remove those volumes.

Validate and apply the Grafana-only profile:

```sh
docker compose -f docker-compose.yml -f docker-compose.https.yml --profile https config --quiet
docker compose -f docker-compose.yml -f docker-compose.https.yml --profile https up -d --no-deps grafana grafana-proxy
```

Verify `https://localhost:8443/api/health`, the ClickHouse datasource health check, and each provisioned dashboard query. For the current localhost certificate, a test client may need to trust Caddy's local CA or explicitly skip certificate verification for a local-only smoke test. Do not use certificate verification bypass for production clients.

Run the read-only verifier over the controlled test window with:

```sh
python scripts/verify_grafana.py --insecure-local-cert --from 2026-12-02T15:00:00Z --to 2026-12-02T18:00:00Z
```

For a publicly trusted certificate, set `GRAFANA_DOMAIN` and `GRAFANA_EXTERNAL_URL` to a real DNS hostname. Set `GRAFANA_REDIRECT_BASE_URL` to the HTTPS base without a trailing slash. Map Caddy to host ports `80` and `443` (`GRAFANA_HTTP_PORT`, `GRAFANA_HTTPS_PORT`, `CADDY_HTTP_PORT`, and `CADDY_HTTPS_PORT`) and bind only the intended public interface. DNS must point to the host, and ports 80/443 must be reachable so Caddy can issue and renew its certificate. Caddy's [HTTPS quick-start](https://caddyserver.com/docs/quick-starts/https) documents those prerequisites. The official image tag is pinned in Compose; see the [Caddy image tags](https://hub.docker.com/_/caddy).

Before public exposure, first make the live Kafka and ClickHouse ports private. That requires a planned, separately authorized service recreation. TLS at Grafana does not protect Kafka or ClickHouse.

## Safe service operations

To rebuild Grafana alone while preserving its named data volume:

```sh
docker compose build grafana
docker compose up --no-deps -d grafana
docker compose ps --all
```

Airflow is configured in `docker-compose.airflow.yml` but its persistent service is currently stopped to conserve RAM. Its `netobs_gold_batch` DAG was tested in a disposable Airflow 2.10.2 container; the dbt run and tests passed. Start the scheduler only when hourly execution is needed and available WSL memory has been checked.

Do not use `docker compose down -v`, delete `lake/checkpoints`, clear Kafka consumer groups, reset Kafka offsets, or truncate ClickHouse tables during routine deployment. Preserve the existing ClickHouse, Grafana, Kafka, and Caddy volumes.
