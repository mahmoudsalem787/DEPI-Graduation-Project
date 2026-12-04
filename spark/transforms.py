"""تحويلات Silver: بتاخد رسائل Kafka الخام (value string + topic) وترجع الـ Schema الموحد."""
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import (DoubleType, IntegerType, LongType, StringType, StructField,
                               StructType)

SILVER_COLS = [
    "event_time", "source_type", "src_ip", "src_port", "dst_ip", "dst_port",
    "protocol", "action", "bytes", "packets", "flow_duration",
    "flow_bytes_per_sec", "flow_packets_per_sec",
    "syn_flag_count", "ack_flag_count", "rst_flag_count",
    "packet_length_mean", "packet_length_std",
    "fwd_packet_length_mean", "bwd_packet_length_mean",
    "user", "vpn_event", "label"
]

NETFLOW_SCHEMA = StructType([
    StructField("flow_id", StringType()), StructField("src_ip", StringType()),
    StructField("src_port", IntegerType()), StructField("dst_ip", StringType()),
    StructField("dst_port", IntegerType()), StructField("protocol", IntegerType()),
    StructField("event_time", StringType()), StructField("flow_duration", LongType()),
    StructField("total_fwd_packets", LongType()), StructField("total_bwd_packets", LongType()),
    StructField("total_len_fwd", DoubleType()), StructField("total_len_bwd", DoubleType()),
    StructField("flow_bytes_per_sec", DoubleType()),
    StructField("flow_packets_per_sec", DoubleType()),
    StructField("syn_flag_count", DoubleType()),
    StructField("ack_flag_count", DoubleType()),
    StructField("rst_flag_count", DoubleType()),
    StructField("packet_length_mean", DoubleType()),
    StructField("packet_length_std", DoubleType()),
    StructField("fwd_packet_length_mean", DoubleType()),
    StructField("bwd_packet_length_mean", DoubleType()),
    StructField("label", StringType()),
])

DENY_ACTIONS = ["deny", "drop", "dropped", "blocked"]


def _proto_name(c):
    return (F.when(c.isin("6", "tcp", "TCP"), "TCP").when(c.isin("17", "udp", "UDP"), "UDP")
            .when(c.isin("1", "icmp", "ICMP"), "ICMP").otherwise(c))


def parse_netflow(raw: DataFrame) -> DataFrame:
    nf = raw.filter(F.col("topic") == "netflow").select(
        F.from_json("value", NETFLOW_SCHEMA).alias("j"), "value", "topic")
    j = nf["j"]
    return nf.select(
        F.to_timestamp(j["event_time"], "yyyy-MM-dd HH:mm:ss").alias("event_time"),
        F.lit("netflow").alias("source_type"),
        j["src_ip"].alias("src_ip"),
        j["src_port"].alias("src_port"),
        j["dst_ip"].alias("dst_ip"),
        j["dst_port"].alias("dst_port"),
        _proto_name(j["protocol"].cast("string")).alias("protocol"),
        F.lit("allow").alias("action"),
        (F.coalesce(j["total_len_fwd"], F.lit(0.0))
         + F.coalesce(j["total_len_bwd"], F.lit(0.0))).cast("long").alias("bytes"),
        (F.coalesce(j["total_fwd_packets"], F.lit(0)) + F.coalesce(j["total_bwd_packets"], F.lit(0))
         ).cast("long").alias("packets"),
        F.when(j["flow_duration"] >= 0, j["flow_duration"]).alias("flow_duration"),
        j["flow_bytes_per_sec"].alias("flow_bytes_per_sec"),
        j["flow_packets_per_sec"].alias("flow_packets_per_sec"),
        j["syn_flag_count"].alias("syn_flag_count"),
        j["ack_flag_count"].alias("ack_flag_count"),
        j["rst_flag_count"].alias("rst_flag_count"),
        j["packet_length_mean"].alias("packet_length_mean"),
        j["packet_length_std"].alias("packet_length_std"),
        j["fwd_packet_length_mean"].alias("fwd_packet_length_mean"),
        j["bwd_packet_length_mean"].alias("bwd_packet_length_mean"),
        F.lit(None).cast("string").alias("user"),
        F.lit(None).cast("string").alias("vpn_event"),
        j["label"].alias("label"), F.col("value").alias("raw"), F.col("topic"),
    )


def kv(key: str):
    """نفس regex الموجود في producer/fw_format.parse_kv."""
    x = F.regexp_extract(F.col("value"), rf'(?:^| ){key}="?([^"\s]*)', 1)
    return F.when(x != "", x)


def parse_fw(raw: DataFrame) -> DataFrame:
    fw = raw.filter(F.col("topic") == "fw_logs")
    is_vpn = kv("subtype") == "vpn"
    vpn_act = kv("action")
    vpn_event = (F.when(vpn_act.contains("fail"), "login_failed")
                 .when(vpn_act.isin("tunnel-up", "login-success"), "login_success")
                 .when(vpn_act.isin("tunnel-down", "logout"), "logout"))
    fw_action = F.when(kv("action").isin(*DENY_ACTIONS), "deny").otherwise("allow")
    return fw.select(
        F.to_timestamp(F.concat_ws(" ", kv("date"), kv("time")), "yyyy-MM-dd HH:mm:ss")
        .alias("event_time"),
        F.lit("fw_logs").alias("source_type"),
        F.when(is_vpn, kv("remip")).otherwise(kv("srcip")).alias("src_ip"),
        F.when(~is_vpn, kv("srcport").cast("int")).alias("src_port"),
        F.when(~is_vpn, kv("dstip")).alias("dst_ip"),
        F.when(~is_vpn, kv("dstport").cast("int")).alias("dst_port"),
        F.when(~is_vpn, _proto_name(kv("proto"))).alias("protocol"),
        F.when(~is_vpn, fw_action).alias("action"),
        (F.coalesce(kv("sentbyte").cast("long"), F.lit(0))
         + F.coalesce(kv("rcvdbyte").cast("long"), F.lit(0))).alias("bytes"),
        (F.coalesce(kv("sentpkt").cast("long"), F.lit(0))
         + F.coalesce(kv("rcvdpkt").cast("long"), F.lit(0))).alias("packets"),
        (kv("duration").cast("long") * 1000000).alias("flow_duration"),
        F.lit(None).cast("double").alias("flow_bytes_per_sec"),
        F.lit(None).cast("double").alias("flow_packets_per_sec"),
        F.lit(None).cast("double").alias("syn_flag_count"),
        F.lit(None).cast("double").alias("ack_flag_count"),
        F.lit(None).cast("double").alias("rst_flag_count"),
        F.lit(None).cast("double").alias("packet_length_mean"),
        F.lit(None).cast("double").alias("packet_length_std"),
        F.lit(None).cast("double").alias("fwd_packet_length_mean"),
        F.lit(None).cast("double").alias("bwd_packet_length_mean"),
        F.when(is_vpn, kv("user")).alias("user"),
        F.when(is_vpn, vpn_event).alias("vpn_event"),
        kv("sim_label").alias("label"), F.col("value").alias("raw"), F.col("topic"),
    )


def parse_events(raw: DataFrame) -> DataFrame:
    """raw: topic, value(string). بيرجع Silver + is_valid + raw."""
    out = parse_netflow(raw).unionByName(parse_fw(raw))
    valid = (F.col("event_time").isNotNull() & F.col("src_ip").isNotNull()
             & (F.col("src_ip") != ""))
    return out.withColumn("is_valid", valid).withColumn("event_date", F.to_date("event_time"))
