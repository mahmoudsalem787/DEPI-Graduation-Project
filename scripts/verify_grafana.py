"""Read-only Grafana datasource and dashboard runtime check."""
import argparse
import base64
import json
import os
import ssl
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.parse import urlparse
from urllib.request import Request, urlopen


ROOT = Path(__file__).resolve().parents[1]


def read_env(path: Path) -> dict[str, str]:
    values = {}
    for raw_line in path.read_text(encoding="utf-8-sig").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        values[key.strip()] = value.strip().strip("\"'")
    return values


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--url", default=os.getenv("GRAFANA_VERIFY_URL", "https://localhost:8443")
    )
    parser.add_argument(
        "--insecure-local-cert",
        action="store_true",
        help="allow the local Caddy certificate for localhost only",
    )
    parser.add_argument("--from", dest="time_from", help="RFC3339 lower bound")
    parser.add_argument("--to", dest="time_to", help="RFC3339 upper bound")
    args = parser.parse_args()
    base_url = args.url.rstrip("/")
    parsed = urlparse(base_url)
    if parsed.scheme not in {"http", "https"} or not parsed.hostname:
        parser.error("--url must be an HTTP(S) URL")
    if args.insecure_local_cert and parsed.hostname not in {"localhost", "127.0.0.1", "::1"}:
        parser.error("--insecure-local-cert is allowed only for loopback hosts")

    cfg = read_env(ROOT / ".env")
    password = cfg.get("GRAFANA_PASSWORD")
    if not password:
        print("GRAFANA_PASSWORD is missing from .env", file=sys.stderr)
        return 2

    context = ssl.create_default_context()
    if args.insecure_local_cert:
        context = ssl._create_unverified_context()
    auth = base64.b64encode(f"admin:{password}".encode()).decode()

    def request(path: str, body: dict | None = None):
        payload = None if body is None else json.dumps(body).encode()
        req = Request(
            base_url + path,
            data=payload,
            method="GET" if body is None else "POST",
        )
        req.add_header("Authorization", f"Basic {auth}")
        if body is not None:
            req.add_header("Content-Type", "application/json")
        try:
            with urlopen(req, timeout=15, context=context) as response:
                raw = response.read()
                return response.status, json.loads(raw) if raw else {}
        except HTTPError as error:
            return error.code, {}
        except URLError:
            return None, {}

    failures = []
    status, health = request("/api/health")
    print(f"Grafana health: HTTP {status}")
    if status != 200:
        failures.append("Grafana health")

    status, datasource_health = request("/api/datasources/uid/clickhouse/health")
    print(
        "ClickHouse datasource: "
        f"HTTP {status}, status={datasource_health.get('status')}, "
        f"message={datasource_health.get('message')}"
    )
    if status != 200 or datasource_health.get("status") != "OK":
        failures.append("ClickHouse datasource health")

    status, datasource = request("/api/datasources/uid/clickhouse")
    username = datasource.get("jsonData", {}).get("username")
    print(f"Datasource username: {username or '<unset>'}")
    if status != 200 or username != "grafana_reader":
        failures.append("read-only datasource username")

    dashboard = json.loads((ROOT / "grafana/dashboards/netobs.json").read_text(encoding="utf-8"))
    panels = dashboard.get("panels", [])
    end = datetime.now(timezone.utc)
    if bool(args.time_from) != bool(args.time_to):
        parser.error("--from and --to must be provided together")
    if args.time_from:
        time_range = {"from": args.time_from, "to": args.time_to}
    else:
        start = end - timedelta(hours=72)
        time_range = {
            "from": start.isoformat().replace("+00:00", "Z"),
            "to": end.isoformat().replace("+00:00", "Z"),
        }
    print(f"Dashboard query range: {time_range['from']} to {time_range['to']}")
    for panel in panels:
        targets = panel.get("targets", [])
        if not targets:
            print(f"Panel {panel.get('id')} {panel.get('title')}: no target")
            failures.append(f"panel {panel.get('id')} target")
            continue
        target = targets[0]
        ref_id = target.get("refId", "A")
        query = {
            "refId": ref_id,
            "datasource": target.get(
                "datasource",
                {"type": "grafana-clickhouse-datasource", "uid": "clickhouse"},
            ),
            "rawSql": target.get("rawSql"),
            "queryType": target.get("queryType", "sql"),
            "format": target.get("format", "table"),
            "editorType": target.get("editorType", "sql"),
            "intervalMs": 60000,
            "maxDataPoints": 1000,
        }
        status, response = request(
            "/api/ds/query", {"queries": [query], **time_range}
        )
        result = (response.get("results") or {}).get(ref_id, {})
        frames = result.get("frames", [])
        row_count = sum(
            len((frame.get("data") or {}).get("values", [[]])[0])
            for frame in frames
            if (frame.get("data") or {}).get("values")
        )
        samples = []
        for frame in frames:
            fields = frame.get("schema", {}).get("fields", [])
            values = (frame.get("data") or {}).get("values", [])
            for index, field in enumerate(fields):
                if index < len(values) and values[index]:
                    value = values[index][0]
                    if isinstance(value, (int, float)):
                        samples.append(f"{field.get('name')}={value}")
            if samples:
                break
        query_status = result.get("status")
        sample_text = f", values={','.join(samples)}" if samples else ""
        print(
            f"Panel {panel.get('id')} {panel.get('title')}: "
            f"HTTP {status}, query={query_status}, rows={row_count}{sample_text}"
        )
        if status != 200 or query_status != 200 or result.get("error"):
            failures.append(f"panel {panel.get('id')} query")

    if len(panels) != 10:
        failures.append(f"dashboard panel count {len(panels)} != 10")
    print("Result:", "FAIL" if failures else "PASS")
    return 1 if failures else 0


if __name__ == "__main__":
    raise SystemExit(main())
