# Silver Schema (unified event table)

| Column | Type | Nullable | Description | CIC-IDS2017 source |
|--------|------|----------|-------------|--------------------|
| event_time | timestamp (UTC) | No | Event time (re-based at replay) | Timestamp |
| source_type | string | No | `netflow` or `fw_logs` | constant `netflow` |
| src_ip | string | No | Source IP (for VPN events: remote IP) | Source IP |
| dst_ip | string | Yes | Destination IP (null for VPN events) | Destination IP |
| dst_port | int | Yes | Destination port | Destination Port |
| protocol | string | Yes | TCP / UDP / ICMP | Protocol (6/17/1) |
| action | string | Yes | allow / deny (null for VPN events) | default `allow` |
| bytes | long | Yes | Total bytes (fwd + bwd) | Total Length of Fwd + Bwd Packets |
| packets | long | Yes | Total packets (fwd + bwd) | Total Fwd + Backward Packets |
| flow_duration | long | Yes | Flow duration (microseconds) | Flow Duration |
| src_port | int | Yes | Source transport port | Source Port |
| flow_bytes_per_sec | double | Yes | Flow byte rate | Flow Bytes/s |
| flow_packets_per_sec | double | Yes | Flow packet rate | Flow Packets/s |
| syn_flag_count | double | Yes | SYN flag count | SYN Flag Count |
| ack_flag_count | double | Yes | ACK flag count | ACK Flag Count |
| rst_flag_count | double | Yes | RST flag count | RST Flag Count |
| packet_length_mean | double | Yes | Mean packet length | Packet Length Mean |
| packet_length_std | double | Yes | Packet length standard deviation | Packet Length Std |
| fwd_packet_length_mean | double | Yes | Mean forward packet length | Fwd Packet Length Mean |
| bwd_packet_length_mean | double | Yes | Mean backward packet length | Bwd Packet Length Mean |
| user | string | Yes | VPN username | simulator only |
| vpn_event | string | Yes | login_success / login_failed / logout | simulator only |
| label | string | Yes | BENIGN or attack name (evaluation/ML only) | Label |

Delta Silver (ADLS) additionally has `event_date` (partition column). It is not sent to ClickHouse.

The live ClickHouse migration adds the 10 feature columns as nullable fields to `silver_events`. Because ClickHouse 24.8 does not support `ADD COLUMN` on a Kafka Engine table, the corresponding `kafka_silver_events` source and `mv_silver_events` materialized view use the expanded schema and the existing `clickhouse_silver` group. Runtime verification confirmed the new schema and zero Kafka lag; the migration must not be rerun casually because it replaces those streaming metadata objects.

## Rules
- `label` is never used by detection rules, only for evaluation and ML training.
- Column names are lowercase snake_case.
- Invalid rows (no event_time or src_ip) go to the `dlq` topic.
- Kafka topics: `netflow`, `fw_logs` (raw) -> `silver_events` (clean) -> `alerts`; `dlq` for rejects.
