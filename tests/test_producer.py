import random
import sys
from datetime import datetime
from pathlib import Path

import pandas as pd
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "producer"))

from fw_format import parse_kv, traffic_log, vpn_log  # noqa: E402
from producer.fw_simulator import (
    attack_blocked_spike,
    attack_bruteforce,
    attack_horizontal_portscan,
    attack_portscan,
)


def test_traffic_line_roundtrip():
    ln = traffic_log(datetime(2026, 11, 17, 10, 0, 1), "10.0.0.5", 5123, "8.8.8.8", 53, 17,
                     "deny", 100, 200, 1, 1, 5, "BENIGN")
    assert parse_kv(ln, "srcip") == "10.0.0.5"
    assert parse_kv(ln, "dstport") == "53"
    assert parse_kv(ln, "action") == "deny"
    assert parse_kv(ln, "sim_label") == "BENIGN"
    assert parse_kv(ln, "date") == "2026-11-17"


def test_vpn_line():
    ln = vpn_log(datetime(2026, 11, 17, 10, 0, 1), "ahmed", "41.35.20.7", "login_failed")
    assert parse_kv(ln, "action") == "ssl-login-fail"
    assert parse_kv(ln, "remip") == "41.35.20.7"
    assert parse_kv(ln, "srcip") is None


def test_replay_prepare_rebases_time():
    pytest.importorskip("confluent_kafka")
    from producer.replay_cic import prepare
    df = pd.DataFrame({"Timestamp": pd.to_datetime(["2017-07-04 08:00", "2017-07-04 08:10"])})
    out, cursor = prepare(df, datetime(2026, 1, 1, 0, 0))
    assert list(out["event_time"]) == ["2026-01-01 00:00:00", "2026-01-01 00:10:00"]
    assert cursor == datetime(2026, 1, 1, 0, 11)


def test_controlled_attack_payload_shapes():
    vertical_rows = attack_portscan(random.Random(7))
    assert len(vertical_rows) == 250
    assert len({parse_kv(line, "dstport") for line in vertical_rows}) == 250
    assert len({parse_kv(line, "dstip") for line in vertical_rows}) == 1

    horizontal_rows = attack_horizontal_portscan(random.Random(8))
    assert len(horizontal_rows) == 250
    assert len({parse_kv(line, "dstip") for line in horizontal_rows}) == 250
    assert {parse_kv(line, "dstport") for line in horizontal_rows} == {"443"}

    brute_rows = attack_bruteforce(random.Random(9))
    assert len(brute_rows) == 40
    assert {parse_kv(line, "action") for line in brute_rows} == {"ssl-login-fail"}

    blocked_rows = attack_blocked_spike(random.Random(10))
    assert len(blocked_rows) == 120
    assert {parse_kv(line, "action") for line in blocked_rows} == {"deny"}
