"""بيولّد grafana/dashboards/netobs.json. شغّله بعد أي تعديل: python grafana/build_dashboard.py"""
import json
from pathlib import Path

DS = {"type": "grafana-clickhouse-datasource", "uid": "clickhouse"}


def target(sql, fmt):
    return {"datasource": DS, "refId": "A", "editorType": "sql", "rawSql": sql,
            "format": fmt, "queryType": "timeseries" if fmt == 0 else "table"}


def panel(i, title, ptype, x, y, w, h, sql, fmt, opts=None):
    p = {"id": i, "title": title, "type": ptype, "datasource": DS,
         "gridPos": {"x": x, "y": y, "w": w, "h": h}, "targets": [target(sql, fmt)]}
    if opts:
        p.update(opts)
    return p


TF = "$__timeFilter(event_time)"
panels = [
    panel(1, "Total events", "stat", 0, 0, 4, 4,
          f"SELECT count() AS events FROM netobs.silver_events WHERE {TF}", 1),
    panel(2, "Alerts", "stat", 4, 0, 4, 4,
          "SELECT count() AS alerts FROM netobs.alerts WHERE $__timeFilter(alert_time)", 1),
    panel(3, "Denied connections", "stat", 8, 0, 4, 4,
          f"SELECT countIf(action='deny') AS denied FROM netobs.silver_events WHERE {TF}", 1),
    panel(4, "Failed VPN logins", "stat", 12, 0, 4, 4,
          f"SELECT countIf(vpn_event='login_failed') AS failed FROM netobs.silver_events WHERE {TF}", 1),
    panel(5, "Bandwidth (bytes / interval)", "timeseries", 0, 4, 12, 8,
          f"SELECT $__timeInterval(event_time) AS time, source_type, sum(coalesce(bytes,0)) AS bytes "
          f"FROM netobs.silver_events WHERE {TF} GROUP BY time, source_type ORDER BY time", 0),
    panel(6, "Blocked traffic (denies / interval)", "timeseries", 12, 4, 12, 8,
          f"SELECT $__timeInterval(event_time) AS time, count() AS denied "
          f"FROM netobs.silver_events WHERE {TF} AND action='deny' GROUP BY time ORDER BY time", 0),
    panel(7, "Top talkers (bytes)", "table", 0, 12, 12, 9,
          f"SELECT src_ip, count() AS flows, sum(coalesce(bytes,0)) AS total_bytes "
          f"FROM netobs.silver_events WHERE {TF} AND dst_ip IS NOT NULL "
          f"GROUP BY src_ip ORDER BY total_bytes DESC LIMIT 15", 1),
    panel(8, "VPN: failed logins by source", "table", 12, 12, 12, 9,
          f"SELECT src_ip, user, count() AS failed FROM netobs.silver_events "
          f"WHERE {TF} AND vpn_event='login_failed' GROUP BY src_ip, user ORDER BY failed DESC LIMIT 15", 1),
    panel(9, "Alerts by rule", "barchart", 0, 21, 8, 8,
          "SELECT rule, count() AS alerts FROM netobs.alerts WHERE $__timeFilter(alert_time) "
          "GROUP BY rule ORDER BY alerts DESC", 1),
    panel(10, "Latest alerts", "table", 8, 21, 16, 8,
          "SELECT alert_time, rule, severity, src_ip, metric_value, details FROM netobs.alerts "
          "WHERE $__timeFilter(alert_time) ORDER BY alert_time DESC LIMIT 50", 1),
]
dash = {"uid": "netobs-main", "title": "Network Observability & Security", "schemaVersion": 39,
        "version": 1, "refresh": "30s", "time": {"from": "now-3d", "to": "now"},
        "tags": ["netobs"], "panels": panels}
out = Path(__file__).parent / "dashboards" / "netobs.json"
out.write_text(json.dumps(dash, indent=2))
print("wrote", out)
