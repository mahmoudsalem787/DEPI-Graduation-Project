"""Read-only row counts for the existing Azure Bronze and Silver Delta tables."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pyspark.sql import functions as F

from spark import config as C


def main() -> None:
    if C.LAKE_MODE != "azure":
        raise SystemExit("Refusing to count a non-Azure lake configuration.")

    spark = C.build_spark("netobs-readonly-delta-count")
    try:
        for layer, table, timestamp in (
            ("bronze", "events", "kafka_ts"),
            ("silver", "events", "event_time"),
        ):
            frame = spark.read.format("delta").load(C.lake_path(layer, table))
            row = frame.agg(
                F.count(F.lit(1)).alias("rows"), F.max(timestamp).alias("latest")
            ).first()
            print(f"{layer}_rows={row['rows']} latest_{timestamp}={row['latest']}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
