import json
from datetime import datetime, timedelta

import pytest

pytest.importorskip("pyspark")


@pytest.fixture(scope="module")
def spark():
    from pyspark.sql import SparkSession
    s = (SparkSession.builder.master("local[1]").config("spark.sql.session.timeZone", "UTC")
         .config("spark.ui.enabled", "false").config("spark.sql.shuffle.partitions", "1")
         .getOrCreate())
    yield s
    s.stop()


def _df(spark, rows, tmp_path):
    columns = ("event_time", "src_ip", "dst_ip", "dst_port", "action", "vpn_event")
    payload = []
    for row in rows:
        event = dict(zip(columns, row))
        event["event_time"] = event["event_time"].strftime("%Y-%m-%d %H:%M:%S")
        payload.append(json.dumps(event))
    source = tmp_path / "events.jsonl"
    source.write_text("\n".join(payload), encoding="utf-8")
    schema = (
        "event_time timestamp, src_ip string, dst_ip string, "
        "dst_port int, action string, vpn_event string"
    )
    return spark.read.schema(schema).json(str(source))


def test_rules(spark, tmp_path):
    from spark.detect import blocked_spike, brute_force, horizontal_port_scan, port_scan
    t0 = datetime(2026, 11, 17, 10, 0, 0)
    vertical = [(t0, "6.6.6.6", "10.0.0.1", p, "allow", None) for p in range(1, 151)]
    horizontal = [(t0, "7.7.7.7", f"10.0.1.{p}", 443, "allow", None) for p in range(1, 151)]
    calm = [(t0, "1.1.1.1", f"10.0.2.{p}", p, "allow", None) for p in range(1, 11)]
    frame = _df(spark, vertical + horizontal + calm, tmp_path)
    assert {r.src_ip for r in port_scan(frame).collect()} == {"6.6.6.6"}
    assert {r.src_ip for r in horizontal_port_scan(frame).collect()} == {"7.7.7.7"}

    fails = [(t0 + timedelta(seconds=i), "8.8.8.8", None, None, None, "login_failed") for i in range(30)]
    ok = [(t0 + timedelta(minutes=10), "8.8.8.8", None, None, None, "login_success")] * 30
    other_source = [(t0, "9.9.9.9", None, None, None, "login_success")] * 30
    res = brute_force(_df(spark, fails + ok + other_source, tmp_path), "fw_logs").collect()
    assert [r.src_ip for r in res] == ["8.8.8.8"] and res[0].severity == "high"
    assert res[0].metric_value == 30

    flows = [(t0, "10.0.0.1", f"10.0.3.{i}", 22, "allow", None) for i in range(25)]
    with pytest.raises(ValueError, match="explicit firewall authentication"):
        brute_force(_df(spark, flows, tmp_path), "netflow")

    denies = [(t0, "5.5.5.5", "10.0.0.1", 443, "deny", None)] * 60
    assert [r.rule for r in blocked_spike(_df(spark, denies, tmp_path)).collect()] == [
        "blocked_traffic_spike"
    ]
