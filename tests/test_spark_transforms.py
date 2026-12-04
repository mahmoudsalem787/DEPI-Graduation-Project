import json
import sys
from pathlib import Path

import pytest

pytest.importorskip("pyspark")
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "producer"))


@pytest.fixture(scope="module")
def spark():
    from pyspark.sql import SparkSession
    s = (SparkSession.builder.master("local[1]").config("spark.sql.session.timeZone", "UTC")
         .config("spark.ui.enabled", "false").config("spark.sql.shuffle.partitions", "1")
         .getOrCreate())
    yield s
    s.stop()


def test_parse_events(spark, tmp_path):
    from datetime import datetime

    from fw_format import traffic_log, vpn_log

    from spark.transforms import parse_events

    nf = json.dumps({"flow_id": "f1", "src_ip": "172.16.0.1", "src_port": 1, "dst_ip": "192.168.10.50",
                     "dst_port": 22, "protocol": 6, "event_time": "2026-11-15 09:00:00",
                     "flow_duration": 100, "total_fwd_packets": 3, "total_bwd_packets": 2,
                     "total_len_fwd": 300.0, "total_len_bwd": 50.0, "label": "SSH-Patator"})
    rows = [
        ("netflow", nf),
        ("netflow", "not json"),
        ("fw_logs", traffic_log(datetime(2026, 11, 17, 10, 0, 1), "10.0.0.5", 5000, "8.8.8.8", 53, 17,
                                "deny", 10, 20, 1, 2, 3, "BENIGN")),
        ("fw_logs", vpn_log(datetime(2026, 11, 17, 10, 0, 2), "ahmed", "41.1.1.1", "login_failed")),
        ("fw_logs", "garbage line"),
    ]
    source = tmp_path / "raw-events.jsonl"
    source.write_text("\n".join(json.dumps({"topic": topic, "value": value})
                                  for topic, value in rows), encoding="utf-8")
    df = spark.read.schema("topic string, value string").json(str(source))
    res = {r["raw"]: r.asDict() for r in parse_events(df).collect()}

    n = res[nf]
    assert n["is_valid"] and n["bytes"] == 350 and n["packets"] == 5
    assert n["protocol"] == "TCP" and n["action"] == "allow" and n["label"] == "SSH-Patator"
    assert not res["not json"]["is_valid"]
    assert not res["garbage line"]["is_valid"]

    t = next(v for k, v in res.items() if 'type="traffic"' in k)
    assert t["is_valid"] and t["action"] == "deny" and t["protocol"] == "UDP"
    assert t["bytes"] == 30 and t["packets"] == 3 and t["dst_port"] == 53

    v = next(v for k, v in res.items() if 'subtype="vpn"' in k)
    assert v["is_valid"] and v["src_ip"] == "41.1.1.1" and v["vpn_event"] == "login_failed"
    assert v["user"] == "ahmed" and v["dst_ip"] is None
