-- Add nullable feature columns to the durable MergeTree target. Existing rows
-- remain in place and read NULL for fields that were not present at insert time.
ALTER TABLE netobs.silver_events ADD COLUMN IF NOT EXISTS src_port Nullable(Int32);
ALTER TABLE netobs.silver_events ADD COLUMN IF NOT EXISTS flow_bytes_per_sec Nullable(Float64);
ALTER TABLE netobs.silver_events ADD COLUMN IF NOT EXISTS flow_packets_per_sec Nullable(Float64);
ALTER TABLE netobs.silver_events ADD COLUMN IF NOT EXISTS syn_flag_count Nullable(Float64);
ALTER TABLE netobs.silver_events ADD COLUMN IF NOT EXISTS ack_flag_count Nullable(Float64);
ALTER TABLE netobs.silver_events ADD COLUMN IF NOT EXISTS rst_flag_count Nullable(Float64);
ALTER TABLE netobs.silver_events ADD COLUMN IF NOT EXISTS packet_length_mean Nullable(Float64);
ALTER TABLE netobs.silver_events ADD COLUMN IF NOT EXISTS packet_length_std Nullable(Float64);
ALTER TABLE netobs.silver_events ADD COLUMN IF NOT EXISTS fwd_packet_length_mean Nullable(Float64);
ALTER TABLE netobs.silver_events ADD COLUMN IF NOT EXISTS bwd_packet_length_mean Nullable(Float64);

-- ClickHouse 24.8 does not support ADD COLUMN on the Kafka Engine. Stop the
-- consumer, replace only its table metadata with the expanded schema, and keep
-- kafka_group_name unchanged so it resumes from Kafka's committed offsets.
-- The materialized view is recreated against the expanded source and target.
DROP TABLE IF EXISTS netobs.mv_silver_events;
DROP TABLE IF EXISTS netobs.kafka_silver_events;

CREATE TABLE netobs.kafka_silver_events
(
    event_time DateTime,
    source_type String,
    src_ip String,
    dst_ip Nullable(String),
    dst_port Nullable(Int32),
    src_port Nullable(Int32),
    protocol Nullable(String),
    action Nullable(String),
    bytes Nullable(Int64),
    packets Nullable(Int64),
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
    user Nullable(String),
    vpn_event Nullable(String),
    label Nullable(String)
)
ENGINE = Kafka
SETTINGS kafka_broker_list = 'kafka:19092',
         kafka_topic_list = 'silver_events',
         kafka_group_name = 'clickhouse_silver',
         kafka_format = 'JSONEachRow',
         kafka_num_consumers = 1,
         kafka_skip_broken_messages = 1000;

CREATE MATERIALIZED VIEW netobs.mv_silver_events TO netobs.silver_events AS
SELECT
    event_time,
    source_type,
    src_ip,
    dst_ip,
    dst_port,
    src_port,
    protocol,
    action,
    bytes,
    packets,
    flow_duration,
    flow_bytes_per_sec,
    flow_packets_per_sec,
    syn_flag_count,
    ack_flag_count,
    rst_flag_count,
    packet_length_mean,
    packet_length_std,
    fwd_packet_length_mean,
    bwd_packet_length_mean,
    user,
    vpn_event,
    label
FROM netobs.kafka_silver_events;
