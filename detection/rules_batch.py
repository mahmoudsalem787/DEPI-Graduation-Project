"""قواعد NetFlow قابلة للإثبات من CIC: port scan فقط، على (src_ip, نافذة 5 دقايق).
Brute force يتطلب سجلات مصادقة صريحة، وهي غير موجودة في تدفقات NetFlow."""
import pandas as pd

from detection import rules_config as R

WIN = "5min"


def rule_flags(df: pd.DataFrame) -> pd.DataFrame:
    """df: ts, src_ip, dst_port, dst_ip (الأخير اختياري للبيانات القديمة)."""
    cols = ["ts", "src_ip", "dst_port"]
    if "dst_ip" in df:
        cols.append("dst_ip")
    d = df[cols].copy()
    if "dst_ip" not in d:
        d["dst_ip"] = None
    d["window"] = d["ts"].dt.floor(WIN)
    d["minute"] = d["ts"].dt.floor("1min")

    targets = d.groupby(["src_ip", "minute"]).agg(
        distinct_ports=("dst_port", "nunique"), distinct_hosts=("dst_ip", "nunique")
    ).reset_index()
    scan = targets[(targets["distinct_ports"] > R.PORT_SCAN_DISTINCT_TARGETS)
                   | (targets["distinct_hosts"] > R.PORT_SCAN_DISTINCT_TARGETS)].copy()
    scan["window"] = scan["minute"].dt.floor(WIN)
    scan = scan[["src_ip", "window"]].drop_duplicates().assign(port_scan=True)

    out = d[["src_ip", "window"]].drop_duplicates()
    out = out.merge(scan, how="left", on=["src_ip", "window"])
    out["port_scan"] = out["port_scan"].fillna(False).astype(bool)
    out["rules_pred"] = out["port_scan"]
    return out
