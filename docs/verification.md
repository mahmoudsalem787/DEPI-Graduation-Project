# NetObs final integration and validation

Checked 2026-12-02. The controlled data path was verified against live Azure Delta and ClickHouse. Overall acceptance remains partial because the live brute-force detector missed a valid window, its code fix has not been loaded into Spark, and Kafka/ClickHouse still publish host-wide ports.

No Docker volumes were removed, Kafka offsets reset, or topics changed. Kafka and ClickHouse container IDs and start times remained unchanged during this pass. A small authorized synthetic test was appended to the existing input topics.

## 1. Implemented

- Silver carries the 10 feature columns. ClickHouse's MergeTree table, Kafka Engine source, and materialized view now have the expanded schema. `clickhouse_silver` remains the consumer group.
- `grafana_reader` exists with only `SELECT ON netobs.*`. Grafana uses that username and its existing local password secret.
- Grafana is built from Grafana 11.2.0 with ClickHouse plugin 4.14.0. An opt-in Caddy HTTPS profile is added with loopback defaults and persistent certificate/config volumes.
- Brute-force code now counts only explicit login failures while allowing all firewall rows to advance its event-time watermark. The change is not active in the existing Spark runtime until that job is safely restarted.
- dbt Gold models, Airflow DAG, ML evaluation, and their dependencies are implemented and pinned.
- ML evaluation now writes a dependency-free SVG comparison chart alongside the CSV/Markdown metrics.

## 2. Runtime verified

- **Docker:** `kafka` is healthy; `clickhouse`, `grafana`, and `netobs-grafana-proxy` are running. Grafana and Caddy bind to loopback (`3000`, `8081`, `8443`). ClickHouse remains published on all host interfaces at `8123`/`9000`; Kafka remains published on all host interfaces at `9092`.
- **Kafka → ClickHouse:** `silver_events` has 295,217 rows. The `clickhouse_silver` group has zero lag on all three partitions. `alerts` has 23 rows; `clickhouse_alerts` has zero lag on the populated partition and no messages on the other two.
- **ClickHouse schema/access:** all 10 nullable feature columns are present on `silver_events`; the Kafka Engine table and materialized view expose the expanded 23-column stream schema. `SHOW GRANTS` confirms the Grafana account has only `SELECT ON netobs.*`. Existing ClickHouse rows and historical alerts remain present.
- **Grafana:** `/api/health` returns HTTP 200 over HTTPS. Direct loopback HTTP on port 3000 returns 301 to HTTPS. The datasource API reports username `grafana_reader`; datasource health returns HTTP 200, `OK`, “Data source is working.” The ClickHouse plugin is 4.14.0. `scripts/verify_grafana.py` reproduces the datasource and 10-panel checks without printing credentials.
- **HTTPS:** the opt-in Caddy profile was validated and started with only Grafana. Caddy obtained a `localhost` certificate and serves HTTPS at `https://localhost:8443`; the HTTP endpoint redirects to that port. Its local CA could not be installed inside the container, so host browsers will not trust it until the CA is explicitly trusted. The Caddy and Grafana data volumes are preserved. No public domain or public certificate was configured.
- **Azure Delta:** read-only Blob/Parquet inspection found the controlled test source in both Bronze raw data and Silver Delta. Bronze had 40 matching raw records; Silver had 40 `login_failed` records across two Parquet files. The latest Silver Delta version was 39, with data through 16:47:54 UTC.
- **Spark checkpoints:** Bronze and Silver last committed offset version 39 at about 16:48 UTC. All four detection checkpoints consumed Silver offset 295,217. The brute-force checkpoint watermark was 16:29:03 UTC, while firewall port-scan and blocked-traffic watermarks advanced to about 16:42:54 UTC. WSL process inspection currently returns `Wsl/E_ACCESSDENIED`, so live Spark process status could not be checked directly.

## 3. Unit tested

- PowerShell test command with a workspace-local temporary directory: **13 passed**. This includes Spark transform/rule tests and Spark configuration secret-injection tests.
- Ruff checks pass for the modified Spark, test, and ML files. Python compilation passes for those files.
- ML comparison evaluator generated `ml/artifacts/comparison.svg`; XML parsing confirmed valid SVG.

## 4. Integration tested

- **Kafka → Spark → Azure Bronze/Silver:** an authorized firewall test source was found as 40 raw Bronze records and 40 normalized Silver failed-login rows. Existing checkpoint offset/commit files advanced; they were not deleted or reset.
- **Kafka → ClickHouse:** the same source appears as 40 `fw_logs`/`login_failed` Silver rows. ClickHouse Kafka consumers are caught up.
- **Detection:** the blocked-spike and vertical port-scan test alerts were delivered. The 40 failed-login records form one 5-minute window above the configured threshold, but no `brute_force` alert arrived. Checkpoint evidence shows its watermark never crossed that window. Horizontal scans are covered by the Spark unit test but were not sent through the live stream. `spark/detect.py` was fixed and its batch rule test passes; runtime verification is pending a safe Spark restart.
- **Grafana dashboard:** all 10 dashboard queries ran through the live HTTPS Grafana API with HTTP/query status 200. For the checked 15:00–18:00 UTC window: events 770; alerts 3; denied 391; failed VPN logins 40; bandwidth 8 rows; blocked intervals 7; top talkers 15; VPN sources 8; alert groups 2; latest alerts 3.
- **dbt/Airflow:** a disposable Airflow 2.10.2 run executed `netobs_gold_batch` successfully. dbt built 5/5 Gold tables and all 12/12 tests passed. Persisted Gold row counts: alert summary 5, bandwidth minute 208, blocked traffic 22, top talkers 5,161, VPN activity 14. The persistent Airflow service remains stopped.
- **ML:** labeled offline evaluation used a chronological 70/30 split and 100,000 rows per input file. Flow metrics: precision 0.9993, recall 0.5808, F1 0.7346, ROC AUC 0.9930. On 10,583 source-IP/5-minute windows (38 attack windows): Rules P/R/F1 0.1081/0.1053/0.1067; XGBoost 1.0000/0.7105/0.8308; union 0.4590/0.7368/0.5657. This is an early bounded sample, not production accuracy evidence.

## Commands executed

```powershell
docker ps --format "table {{.Names}}`t{{.Status}}`t{{.Ports}}"
docker exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group clickhouse_silver
docker exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group clickhouse_alerts
docker exec clickhouse clickhouse-client --query "SHOW GRANTS FOR grafana_reader"
docker compose -f docker-compose.yml -f docker-compose.https.yml --profile https config --quiet
docker compose -f docker-compose.yml -f docker-compose.https.yml --profile https run --rm --no-deps --entrypoint caddy grafana-proxy validate --config /etc/caddy/Caddyfile --adapter caddyfile
docker compose -f docker-compose.yml -f docker-compose.https.yml --profile https up -d --no-deps grafana grafana-proxy
docker compose -f docker-compose.yml -f docker-compose.https.yml --profile https up -d --no-deps grafana-proxy
docker compose -f docker-compose.yml -f docker-compose.airflow.yml run --rm --no-deps --entrypoint bash airflow -lc 'airflow db migrate >/dev/null && python -m venv /opt/airflow/dbt_venv && /opt/airflow/dbt_venv/bin/pip install -q -r /opt/airflow/dbt/requirements.txt && airflow dags test netobs_gold_batch 2026-12-02'
$env:TEMP=(Resolve-Path 'logs/spark-test-tmp').Path; $env:TMP=$env:TEMP; $env:PYSPARK_PYTHON=(Resolve-Path '.venv/Scripts/python.exe').Path; $env:PYSPARK_DRIVER_PYTHON=$env:PYSPARK_PYTHON; .\.venv\Scripts\python.exe -m pytest -q *> 'logs/pytest-final.txt'
.\.venv\Scripts\python.exe scripts/verify_grafana.py --insecure-local-cert --from 2026-12-02T15:00:00Z --to 2026-12-02T18:00:00Z
.\.venv\Scripts\ruff.exe check .
.\venv-ml-validation\Scripts\python.exe ml/evaluate.py --artifacts ml/artifacts
```

The full pytest run used `TEMP` and `TMP` pointing to `logs/spark-test-tmp`, plus `PYSPARK_PYTHON` and `PYSPARK_DRIVER_PYTHON` pointing to `.venv/Scripts/python.exe`. Airflow was tested in a disposable container with `airflow db migrate`, a fresh `/opt/airflow/dbt_venv` installed from `dbt/requirements.txt`, and `airflow dags test netobs_gold_batch 2026-12-02`. Azure probes used inline read-only Python with the `.env` credential held in memory; no credential values were printed.

## 5. Remaining blockers

1. **Load the brute-force fix safely:** the detector code change is tested but not running in Spark. Its active checkpoint has state from the old aggregate plan. The previous diagnostic exposed an Azure storage credential; credential rotation and Spark restart were not authorized. WSL currently denies process inspection. Before restarting, rotate the affected credential through the approved secret store, confirm checkpoint compatibility, then resume from the existing checkpoints without resetting offsets.
2. **Keep Kafka and ClickHouse private at runtime:** their current container port mappings are still `0.0.0.0`. Compose source specifies loopback, but applying it requires recreating those stateful containers. That action was not authorized. Do not expose the current mappings to an untrusted network.
3. **Public HTTPS deployment:** local loopback HTTPS works with Caddy's local certificate. A publicly trusted endpoint still needs a real DNS name, public reachability for ports 80/443, and a trusted certificate. Kafka and ClickHouse must be made private first. No paid cloud resources were created.
4. **Persistent Airflow scheduler:** the DAG task path passed in an isolated one-off run, but the Airflow service is not running continuously. Start it only when scheduled execution is needed and after confirming available WSL memory.
5. **Detection accuracy:** one real runtime false negative remains. Evaluate the corrected live rule against additional labeled/controlled events before making accuracy claims.

## Live recheck — 2026-12-02

This recheck used the existing containers and the already open authenticated Grafana session. It made no changes to ClickHouse, Kafka, Azure data, checkpoints, offsets, or volumes.

### Runtime findings

- `kafka` remained healthy; `clickhouse`, `grafana`, and `netobs-grafana-proxy` remained running. No stateful container was recreated. Current Docker bindings still expose Kafka `9092` and ClickHouse `8123/9000` on all host interfaces; the earlier authorization to change those bindings was denied, so they remain untouched.
- Kafka end offsets were `netflow` partitions `97410/96667/100321`, `fw_logs` `305/377/137`, `silver_events` `97090/99853/98274`, and `alerts` `0/0/23`. `clickhouse_silver` and `clickhouse_alerts` had zero lag on populated partitions. These offsets still match the Azure Bronze/Silver checkpoint progress from 16:48 UTC; the raw input topics show no newer events.
- Read-only Azure listing found metadata and matching latest offset/commit versions for every existing query checkpoint. Bronze and Silver were at batch 39 (16:48:06 and 16:48:02 UTC). Detector checkpoints were at batches 52, 56, 42, and 52 (16:48:20 UTC). The detector state files remain present.
- The brute-force state metadata has the existing key `(window.start, window.end, src_ip)` and a single non-nullable Long count buffer. The current rule retains that key and count-buffer shape, so its state schema is compatible by inspection. This does not prove a live recovery; no Spark restart or checkpoint mutation was performed. WSL process access still fails with `Wsl/E_ACCESSDENIED`.
- The Grafana ClickHouse datasource health endpoint returned `status=OK` and “Data source is working.” The datasource remains configured with `grafana_reader`.
- At 18:41 UTC, the Grafana image and active plugin directory used the pinned ClickHouse plugin 4.14.0. A separate 4.24.0 copy exists under the persistent `/var/lib/grafana/plugins` volume, but the running container sets `GF_PATHS_PLUGINS=/opt/grafana/plugins`; `grafana cli --pluginsDir /opt/grafana/plugins plugins ls` and current query logs both confirm 4.14.0 is active. The unused volume copy was left untouched.

### Dashboard ranges

- Between 18:21 and 18:29 UTC, the live 5-minute dashboard showed `0` for the four stat panels and “No data” for the six charts/tables. A separate 15-minute dashboard view had the same result. This matches the absence of new Kafka input and is not evidence of a panel SQL failure.
- The historical 15:00–18:00 UTC view returned actual ClickHouse data in all ten panels: 770 events, 3 alerts, 391 denied connections, 40 failed VPN logins, populated bandwidth and deny charts, top talkers, VPN sources, two alert-rule groups, and three latest alerts. The latest-alert table showed the blocked-traffic and port-scan records from the historical window. The existing refresh interval remains 30 seconds.

### Safe Spark tuning staged locally

The Spark log’s 10-second trigger warnings recorded batch durations from 10.2 to 47.4 seconds while the source cap was 20,000 records. A configurable 2,000-record default is now staged in `spark/config.py`, `spark/jobs.py`, `.env.example`, and `spark/run.py`, and the startup log will report the cap. It only changes future batch sizing: it does not alter checkpoint paths, source offsets, state schemas, or committed batches. The setting has not been loaded into a running Spark process, and the brute-force code fix also remains unloaded. Applying either requires the blocked Spark resume operation.

### Commands and checks in this recheck

```powershell
docker ps --format "table {{.Names}}`t{{.Status}}`t{{.Ports}}"
docker stats --no-stream --format "{{.Name}} {{.CPUPerc}} {{.MemUsage}}"
docker exec kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 --time -1 --topic netflow
docker exec kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 --time -1 --topic fw_logs
docker exec kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 --time -1 --topic silver_events
docker exec kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 --time -1 --topic alerts
docker exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --all-groups --describe
docker exec grafana sh -lc 'wget -qO- --timeout=3 http://127.0.0.1:3000/api/health'
docker exec grafana grafana cli --pluginsDir /opt/grafana/plugins plugins ls
docker compose config --quiet
\.venv\Scripts\python.exe scripts\verify_spark_checkpoints.py
```

The checkpoint check is repeatable with `scripts/verify_spark_checkpoints.py`. It uses the installed Azure SDK and existing `.env` credential held only in process memory, prints offset/commit versions and state-schema summaries, and never prints secret values. Grafana panel results were checked in the live dashboard for the recent and historical ranges.

### Code checks after this local change

- Full suite: **15 passed**. Focused Spark Kafka-option and detector-rule rerun: **3 passed**.
- Ruff: `ruff check spark tests scripts/verify_spark_checkpoints.py` passed. `py_compile` passed for the changed Spark modules, new test, and checkpoint verifier.
- `docker compose config --quiet` passed. This validates Compose syntax only and did not start or recreate a container.
- The Spark tests emit a non-fatal environment message that `taskkill` is unavailable; pytest exits successfully and no Java/Python process remained in the Windows process list.

## Pipeline recovery attempt (2026-12-03)

- WSL: the default sandboxed `wsl.exe` invocation returned `Wsl/E_ACCESSDENIED`. An elevated invocation of the existing `Ubuntu` distro succeeded against the same mounted project path, `/mnt/c/Users/Hasan/Downloads/netobs-project/netobs-project`. No distro, Docker Desktop, or service restart was performed.
- Stateful containers remained up throughout: Kafka healthy, ClickHouse up, Grafana and its HTTPS proxy up. No topics, offsets, volumes, ClickHouse rows, or Azure data were reset or deleted.
- Producer: one continuous `fw_logs` simulator was started in the existing WSL project environment. Partition offsets increased from `305/377/137` (819 total) to `758/838/580` (2,176 total). A 38-second sample also increased from `487/563/301` to `498/578/317`. Kafka host connectivity succeeded. `netflow` offsets remained `97410/96667/100321`.
- Spark: one recovery attempt launched from the existing Azure checkpoints with `maxOffsetsPerTrigger=2000`. `detect_portscan_fw` failed with `StateSchemaNotCompatible`: the saved aggregate buffer is one 52-field approximate-distinct state, while the loaded query had two such states. Spark then exited; a final process check found the producer but no Spark process.
- Checkpoint safety: all six existing queries have a latest offset batch without a matching commit: Bronze `42/41`, Silver `42/41`, NetFlow port scan `53/52`, firewall port scan `57/56`, brute force `43/42`, and blocked traffic `53/52`. Silver uses a `foreachBatch` append to Delta and Kafka without a batch idempotency key. Reopening may therefore duplicate the incomplete batch's already-written events; no further streaming restart was made without approval.
- A read-only Spark batch count (no streaming query or checkpoint access) reported Bronze **295,244** rows and Silver **295,244** rows. ClickHouse reported `silver_events` **295,244** rows and `alerts` **23** rows. The latest Silver event was `2026-12-03 07:52:11 UTC`; both ClickHouse tables had **0** rows in the current five-minute interval.
- Grafana: the HTTPS health endpoint returned HTTP 200. The ClickHouse datasource returned `OK` as `grafana_reader`. All 10 dashboard panel queries returned HTTP/query status 200 for the last five minutes; four stat panels returned zero and six charts/tables returned no rows, consistent with Spark being stopped.
- Detector repair: vertical port scans now use one approximate-distinct aggregate to match the saved state shape. Horizontal scans are split into a new query with its own `latest`-starting checkpoint, so it will evaluate future traffic without replaying old `silver_events`. Focused tests passed: **8 passed**. Ruff and `py_compile` passed. These code changes are not loaded into a running Spark process.

### Remaining runtime blocker

The pipeline is not currently end-to-end: Kafka is receiving `fw_logs`, but Spark is stopped, so no current events or alerts reach Azure, Kafka Silver, ClickHouse, or Grafana. Restarting Spark at the existing checkpoints can replay a Silver microbatch that has already appended to Delta/Kafka. Resolve that replay risk before resuming the stream; do not reset or replace the checkpoints.

- User decision: keep Spark paused pending a replay/reconciliation decision. The continuous firewall producer remains running as authorized; raw `fw_logs` offsets will continue to advance.
