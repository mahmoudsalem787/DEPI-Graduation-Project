"""Bronze / Silver streaming jobs."""
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from spark import config as C
from spark.transforms import SILVER_COLS, parse_events

JSON_OPTS = {"timestampFormat": C.TS_FORMAT}


def read_kafka(
    spark,
    topics: str,
    max_offsets: int | None = None,
    starting_offsets: str | None = None,
) -> DataFrame:
    if max_offsets is None:
        max_offsets = C.MAX_OFFSETS_PER_TRIGGER
    return (spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", C.BOOTSTRAP)
            .option("subscribe", topics)
            .option("startingOffsets", starting_offsets or C.STARTING_OFFSETS)
            .option("maxOffsetsPerTrigger", str(max_offsets))
            .option("failOnDataLoss", "false").load())


def kafka_write(df: DataFrame, topic: str):
    (df.write.format("kafka").option("kafka.bootstrap.servers", C.BOOTSTRAP)
     .option("topic", topic).save())


def start_bronze(spark):
    """Bronze: الرسائل الخام زي ما وصلت، من غير تحويل."""
    raw = read_kafka(spark, "netflow,fw_logs")
    out = raw.select(
        "topic", F.col("partition").alias("kafka_partition"), F.col("offset").alias("kafka_offset"),
        F.col("timestamp").alias("kafka_ts"), F.col("value").cast("string").alias("value"),
    ).withColumn("ingest_date", F.to_date("kafka_ts"))
    return (out.writeStream.format("delta").outputMode("append")
            .partitionBy("topic", "ingest_date")
            .option("checkpointLocation", C.checkpoint("bronze"))
            .trigger(processingTime="10 seconds").queryName("bronze")
            .start(C.lake_path("bronze", "events")))


def _silver_batch(batch_df: DataFrame, batch_id: int):
    batch_df.persist()
    good = batch_df.filter("is_valid")
    bad = batch_df.filter(~F.col("is_valid"))
    (good.select(*SILVER_COLS, "event_date").write.format("delta")
     .option("mergeSchema", "true")
     .mode("append")
     .partitionBy("event_date")
     .save(C.lake_path("silver", "events")))
    kafka_write(good.select(F.to_json(F.struct(*SILVER_COLS), JSON_OPTS).alias("value")),
                "silver_events")
    kafka_write(bad.select(F.to_json(F.struct(
        F.lit("invalid: missing event_time or src_ip").alias("reason"),
        "topic", F.col("raw").alias("raw"))).alias("value")), "dlq")
    batch_df.unpersist()


def start_silver(spark):
    """Silver: تنظيف + Schema موحد. الصالح -> Delta + topic silver_events، الغلط -> dlq."""
    raw = read_kafka(spark, "netflow,fw_logs").select(
        "topic", F.col("value").cast("string").alias("value"))
    return (parse_events(raw).writeStream.foreachBatch(_silver_batch)
            .option("checkpointLocation", C.checkpoint("silver"))
            .trigger(processingTime="10 seconds").queryName("silver").start())
