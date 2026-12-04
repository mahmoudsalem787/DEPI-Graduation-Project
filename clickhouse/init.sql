-- بيتنفذ تلقائياً أول مرة ClickHouse يشتغل (docker-entrypoint-initdb.d)
CREATE DATABASE IF NOT EXISTS netobs;

-- ===== Silver events (الـ Schema الموحد) =====
CREATE TABLE IF NOT EXISTS netobs.silver_events
(
    event_time    DateTime,
    source_type   LowCardinality(String),
    src_ip        String,
    dst_ip        Nullable(String),
    dst_port      Nullable(Int32),
    src_port      Nullable(Int32),
    protocol      LowCardinality(Nullable(String)),
    action        LowCardinality(Nullable(String)),
    bytes         Nullable(Int64),
    packets       Nullable(Int64),
    flow_duration Nullable(Int64),
    flow_bytes_per_sec Nullable(Float64),
    flow_packets_per_sec Nullable(Float64),
    syn_flag_count Nullable(Float64),
    ack_flag_count Nullable(Float64),
    rst_flag_count Nullable(Float64),
    packet_length_mean Nullable(Float64),
    packet_length_std Nullable(Float64),
    fwd_packet_length_mean Nullable(Float64),
    bwd_packet_length_mean Nullable(Float64),
    user          Nullable(String),
    vpn_event     LowCardinality(Nullable(String)),
    label         LowCardinality(Nullable(String))
)
ENGINE = MergeTree
PARTITION BY toYYYYMMDD(event_time)
ORDER BY (event_time, src_ip);

CREATE TABLE IF NOT EXISTS netobs.kafka_silver_events
(
    event_time    DateTime,
    source_type   String,
    src_ip        String,
    dst_ip        Nullable(String),
    dst_port      Nullable(Int32),
    src_port      Nullable(Int32),
    protocol      Nullable(String),
    action        Nullable(String),
    bytes         Nullable(Int64),
    packets       Nullable(Int64),
    flow_duration Nullable(Int64),
    flow_bytes_per_sec Nullable(Float64),
    flow_packets_per_sec Nullable(Float64),
    syn_flag_count Nullable(Float64),
    ack_flag_count Nullable(Float64),
    rst_flag_count Nullable(Float64),
    packet_length_mean Nullable(Float64),
    packet_length_std Nullable(Float64),
    fwd_packet_length_mean Nullable(Float64),
    bwd_packet_length_mean Nullable(Float64),
    user          Nullable(String),
    vpn_event     Nullable(String),
    label         Nullable(String)
)
ENGINE = Kafka
SETTINGS kafka_broker_list = 'kafka:19092',
         kafka_topic_list = 'silver_events',
         kafka_group_name = 'clickhouse_silver',
         kafka_format = 'JSONEachRow',
         kafka_num_consumers = 1,
         kafka_skip_broken_messages = 1000;

CREATE MATERIALIZED VIEW IF NOT EXISTS netobs.mv_silver_events TO netobs.silver_events AS
SELECT * FROM netobs.kafka_silver_events;

-- ===== Alerts =====
CREATE TABLE IF NOT EXISTS netobs.alerts
(
    alert_time   DateTime,
    rule         LowCardinality(String),
    severity     LowCardinality(String),
    src_ip       String,
    window_start DateTime,
    window_end   DateTime,
    metric_value Float64,
    details      String
)
ENGINE = MergeTree
PARTITION BY toYYYYMMDD(alert_time)
ORDER BY (alert_time, rule, src_ip);

CREATE TABLE IF NOT EXISTS netobs.kafka_alerts
(
    alert_time   DateTime,
    rule         String,
    severity     String,
    src_ip       String,
    window_start DateTime,
    window_end   DateTime,
    metric_value Float64,
    details      String
)
ENGINE = Kafka
SETTINGS kafka_broker_list = 'kafka:19092',
         kafka_topic_list = 'alerts',
         kafka_group_name = 'clickhouse_alerts',
         kafka_format = 'JSONEachRow',
         kafka_num_consumers = 1,
         kafka_skip_broken_messages = 1000;

CREATE MATERIALIZED VIEW IF NOT EXISTS netobs.mv_alerts TO netobs.alerts AS
SELECT * FROM netobs.kafka_alerts;
