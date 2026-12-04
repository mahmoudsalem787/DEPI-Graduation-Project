"""قواعد الكشف (Spark Structured Streaming windows) -> topic alerts.

بنشغّل القواعد لكل source_type لوحده (netflow / fw_logs) عشان كل Query يبقى له Watermark خاص بيه،
لأن الـ replay زمنه في الماضي والمحاكي زمنه الحالي.
"""
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from detection import rules_config as R
from spark import config as C
from spark.jobs import JSON_OPTS, read_kafka

SILVER_JSON = StructType([
    StructField("event_time", TimestampType()),
    StructField("source_type", StringType()),
    StructField("src_ip", StringType()),
    StructField("src_port", IntegerType()),
    StructField("dst_ip", StringType()),
    StructField("dst_port", IntegerType()),
    StructField("protocol", StringType()),
    StructField("action", StringType()),
    StructField("bytes", LongType()),
    StructField("packets", LongType()),
    StructField("flow_duration", LongType()),
    StructField("flow_bytes_per_sec", DoubleType()),
    StructField("flow_packets_per_sec", DoubleType()),
    StructField("syn_flag_count", DoubleType()),
    StructField("ack_flag_count", DoubleType()),
    StructField("rst_flag_count", DoubleType()),
    StructField("packet_length_mean", DoubleType()),
    StructField("packet_length_std", DoubleType()),
    StructField("fwd_packet_length_mean", DoubleType()),
    StructField("bwd_packet_length_mean", DoubleType()),
    StructField("user", StringType()),
    StructField("vpn_event", StringType()),
    StructField("label", StringType()),
])
ALERT_COLS = ["alert_time", "rule", "severity", "src_ip", "window_start", "window_end",
              "metric_value", "details"]


def silver_stream(
    spark, source_type: str, starting_offsets: str | None = None
) -> DataFrame:
    raw = read_kafka(spark, "silver_events", starting_offsets=starting_offsets)
    df = raw.select(F.from_json(F.col("value").cast("string"), SILVER_JSON, JSON_OPTS).alias("e"))
    return (df.select("e.*").filter(F.col("source_type") == source_type)
            .withWatermark("event_time", R.WATERMARK))


def _alerts(agg: DataFrame, rule, severity, details) -> DataFrame:
    return agg.select(
        F.col("window.end").alias("alert_time"), F.lit(rule).alias("rule"),
        F.lit(severity).alias("severity"), "src_ip",
        F.col("window.start").alias("window_start"), F.col("window.end").alias("window_end"),
        F.col("metric").cast("double").alias("metric_value"), details.alias("details"))


def _distinct_target_scan(df: DataFrame, field: str, description: str) -> DataFrame:
    """One approx-count state per checkpoint, compatible with saved Spark state."""
    agg = (df.filter(F.col(field).isNotNull())
           .groupBy(F.window("event_time", R.PORT_SCAN_WINDOW), "src_ip")
           .agg(F.approx_count_distinct(field).alias("metric"))
           .filter(F.col("metric") > R.PORT_SCAN_DISTINCT_TARGETS))
    details = F.concat(F.lit(f"{description}: "), F.col("metric").cast("string"))
    return _alerts(agg, "port_scan", "high", details)


def port_scan(df: DataFrame) -> DataFrame:
    """Vertical scan rule; retains the existing single-HLL checkpoint shape."""
    return _distinct_target_scan(df, "dst_port", "distinct destination ports")


def horizontal_port_scan(df: DataFrame) -> DataFrame:
    """Horizontal scan rule, isolated in its own fresh checkpoint."""
    return _distinct_target_scan(df, "dst_ip", "distinct destination hosts")


def brute_force(df: DataFrame, source_type: str) -> DataFrame:
    if source_type != "fw_logs":
        raise ValueError("Brute-force detection requires explicit firewall authentication events")
    # Keep all firewall events in the window aggregation so successes and
    # ordinary traffic advance the watermark after a run of failed logins.
    # Count only explicit authentication failures toward the rule threshold.
    agg = (df.groupBy(F.window("event_time", R.BRUTE_FORCE_WINDOW), "src_ip")
           .agg(F.count(F.when(F.col("vpn_event") == "login_failed", F.lit(1)))
                .alias("metric"))
           .filter(F.col("metric") > R.BRUTE_FORCE_FAILURES))
    return _alerts(agg, "brute_force", "high",
                   F.concat(F.lit("explicit failed firewall logins in 5 min: "),
                            F.col("metric").cast("string")))


def blocked_spike(df: DataFrame) -> DataFrame:
    agg = (df.filter(F.col("action") == "deny")
           .groupBy(F.window("event_time", R.BLOCKED_WINDOW), "src_ip")
           .agg(F.count(F.lit(1)).alias("metric"))
           .filter(F.col("metric") > R.BLOCKED_PER_MINUTE))
    return _alerts(agg, "blocked_traffic_spike", "medium",
                   F.concat(F.lit("denied connections in 1 min: "), F.col("metric").cast("string")))


def _sink(alerts: DataFrame, name: str):
    out = alerts.select(F.to_json(F.struct(*ALERT_COLS), JSON_OPTS).alias("value"))
    return (out.writeStream.format("kafka").outputMode("append")
            .option("kafka.bootstrap.servers", C.BOOTSTRAP).option("topic", "alerts")
            .option("checkpointLocation", C.checkpoint(f"detect_{name}"))
            .trigger(processingTime="10 seconds").queryName(f"detect_{name}").start())


def start_detection(spark):
    queries = []
    nf = lambda: silver_stream(spark, "netflow")  # noqa: E731
    fw = lambda: silver_stream(spark, "fw_logs")  # noqa: E731
    queries.append(_sink(port_scan(nf()), "portscan_netflow"))
    # NetFlow connection counts do not prove failed authentication.
    # Brute-force detection is restricted to explicit firewall auth failures.
    queries.append(_sink(
        port_scan(silver_stream(spark, "fw_logs", starting_offsets="latest")),
        "portscan_fw_v2",
    ))
    # This rule was added after the existing checkpoints were created. Start it
    # at the current topic end so it processes new events without replaying all
    # historical silver_events into a new state store.
    queries.append(_sink(
        horizontal_port_scan(silver_stream(spark, "fw_logs", starting_offsets="latest")),
        "horizontal_portscan_fw",
    ))
    queries.append(_sink(brute_force(fw(), "fw_logs"), "bruteforce_fw"))
    queries.append(_sink(blocked_spike(fw()), "blocked_fw"))
    return queries
