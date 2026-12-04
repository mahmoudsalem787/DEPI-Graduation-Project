"""تشغيل: python spark/run.py [--jobs bronze silver detect]  (الافتراضي: الكل في Session واحدة)."""
import argparse
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from spark import config as C  # noqa: E402


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--jobs", nargs="+", default=["bronze", "silver", "detect"],
                    choices=["bronze", "silver", "detect"])
    args = ap.parse_args()

    from spark.detect import start_detection
    from spark.jobs import start_bronze, start_silver

    spark = C.build_spark("netobs-" + "-".join(args.jobs))
    print(
        f"[spark] lake mode = {C.LAKE_MODE}  jobs = {args.jobs}  "
        f"maxOffsetsPerTrigger = {C.MAX_OFFSETS_PER_TRIGGER}",
        flush=True,
    )
    if "bronze" in args.jobs:
        start_bronze(spark)
    if "silver" in args.jobs:
        start_silver(spark)
    if "detect" in args.jobs:
        start_detection(spark)
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
