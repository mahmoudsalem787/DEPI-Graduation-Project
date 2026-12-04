from datetime import datetime

import pandas as pd

from detection.rules_batch import rule_flags


def test_rule_flags_detects_vertical_and_horizontal_scans_only():
    t0 = datetime(2026, 11, 17, 10, 0, 0)
    rows = []
    rows.extend((t0, "6.6.6.6", "10.0.0.1", port) for port in range(1, 151))
    rows.extend((t0, "7.7.7.7", f"10.0.1.{host}", 443) for host in range(1, 151))
    rows.extend((t0, "8.8.8.8", "10.0.2.1", 22) for _ in range(25))
    df = pd.DataFrame(rows, columns=["ts", "src_ip", "dst_ip", "dst_port"])

    result = rule_flags(df).set_index("src_ip")["rules_pred"]

    assert result["6.6.6.6"]
    assert result["7.7.7.7"]
    assert not result["8.8.8.8"]
