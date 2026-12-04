"""Replay لـ CIC-IDS2017 إلى Kafka (topic: netflow) مع إعادة حساب الـ Timestamps.

كل الملفات بتترتب بترتيب الأيام وبتتحط على timeline واحد متصل (الفجوات بين الأيام بتتضغط
لدقيقة)، وبيبدأ من `--start` (الافتراضي: من 48 ساعة فاتت) فكل event_time يبقى في الماضي القريب.
--speed 0 = أسرع ما يمكن | --speed 100 = أسرع 100 مرة من الزمن الحقيقي.
"""
import argparse
import json
import os
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import pandas as pd  # noqa: E402
from confluent_kafka import Producer  # noqa: E402

from shared.cic import NEEDED, ordered_files, read_cic  # noqa: E402

RENAME = {
    "Flow ID": "flow_id",
    "Source IP": "src_ip",
    "Source Port": "src_port",
    "Destination IP": "dst_ip",
    "Destination Port": "dst_port",
    "Protocol": "protocol",
    "Flow Duration": "flow_duration",
    "Total Fwd Packets": "total_fwd_packets",
    "Total Backward Packets": "total_bwd_packets",
    "Total Length of Fwd Packets": "total_len_fwd",
    "Total Length of Bwd Packets": "total_len_bwd",
    "Flow Bytes/s": "flow_bytes_per_sec",
    "Flow Packets/s": "flow_packets_per_sec",
    "SYN Flag Count": "syn_flag_count",
    "ACK Flag Count": "ack_flag_count",
    "RST Flag Count": "rst_flag_count",
    "Packet Length Mean": "packet_length_mean",
    "Packet Length Std": "packet_length_std",
    "Fwd Packet Length Mean": "fwd_packet_length_mean",
    "Bwd Packet Length Mean": "bwd_packet_length_mean",
    "Label": "label",
}


def to_message(row: dict) -> dict:
    """NaN -> None عشان الـ JSON يبقى صالح."""
    return {k: (None if (isinstance(v, float) and v != v) else v) for k, v in row.items()}


def prepare(df: pd.DataFrame, cursor: datetime):
    """بيرجع (df مرتب فيه event_time المعاد حسابه، cursor الجديد)."""
    shift = cursor - df["Timestamp"].min().to_pydatetime()
    df = df.copy()
    df["event_time"] = (df["Timestamp"] + shift).dt.strftime("%Y-%m-%d %H:%M:%S")
    df["orig_time"] = df["Timestamp"].dt.strftime("%Y-%m-%d %H:%M:%S")
    new_cursor = (df["Timestamp"].max() + shift).to_pydatetime() + timedelta(minutes=1)
    return df, new_cursor


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--data-dir", default="data")
    ap.add_argument("--only", nargs="*", help="كلمات في اسم الملف مثلاً: tuesday portscan")
    ap.add_argument("--speed", type=float, default=0, help="0 = أسرع ما يمكن")
    ap.add_argument("--limit", type=int, default=None, help="أقصى عدد صفوف لكل ملف")
    ap.add_argument("--topic", default="netflow")
    ap.add_argument("--bootstrap", default=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"))
    ap.add_argument("--start", default=None, help="YYYY-MM-DD HH:MM (UTC). الافتراضي: الآن - 48h")
    args = ap.parse_args()

    files = ordered_files(args.data_dir)
    if args.only:
        files = [f for f in files if any(w.lower() in f.name.lower() for w in args.only)]
    if not files:
        sys.exit("مفيش ملفات CSV مطابقة في " + args.data_dir)

    if args.start:
        cursor = datetime.strptime(args.start, "%Y-%m-%d %H:%M")
    else:
        cursor = (datetime.now(timezone.utc) - timedelta(hours=48)).replace(
            second=0, microsecond=0, tzinfo=None)

    prod = Producer({"bootstrap.servers": args.bootstrap, "linger.ms": 50,
                     "compression.type": "lz4", "queue.buffering.max.messages": 300000})
    sent = 0
    for path in files:
        print(f"[replay] {path.name}", flush=True)
        df = read_cic(path, usecols=NEEDED, nrows=args.limit)
        df = df.drop_duplicates(subset=["Flow ID", "Timestamp", "Source Port", "Flow Duration"])
        t0 = df["Timestamp"].iloc[0]
        df, cursor = prepare(df, cursor)
        wall0 = time.monotonic()
        keep = ["event_time", "orig_time"] + list(RENAME)
        out = df[["Timestamp"] + keep].rename(columns=RENAME)
        for i, row in enumerate(out.to_dict("records")):
            ts = row.pop("Timestamp")
            msg = to_message(row)
            msg["source"] = "cic-ids2017"
            while True:
                try:
                    prod.produce(args.topic, json.dumps(msg).encode())
                    break
                except BufferError:
                    prod.poll(0.5)
            sent += 1
            if i % 500 == 0:
                prod.poll(0)
                if args.speed > 0:
                    target = (ts - t0).total_seconds() / args.speed
                    lag = target - (time.monotonic() - wall0)
                    if lag > 0:
                        time.sleep(lag)
            if sent % 100000 == 0:
                print(f"[replay] sent={sent:,}", flush=True)
    prod.flush()
    print(f"[replay] done. total={sent:,}")


if __name__ == "__main__":
    main()
