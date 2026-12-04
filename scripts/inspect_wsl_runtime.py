"""Read-only process and Spark UI inspection for the existing Ubuntu runtime."""

import json
import html
import os
import re
import socket
import subprocess
import sys
from importlib import metadata
from pathlib import Path
from urllib.request import urlopen


ROOT = Path(__file__).resolve().parents[1]
ROLE_ARGS = {
    "spark": ("spark/run.py",),
    "producer": ("producer/fw_simulator.py",),
    "replay": ("producer/replay_cic.py",),
}


def _processes() -> None:
    found = 0
    for entry in os.listdir("/proc"):
        if not entry.isdigit():
            continue
        try:
            args = [
                item.decode("utf-8", "replace")
                for item in Path(f"/proc/{entry}/cmdline").read_bytes().split(b"\0")
                if item
            ]
            roles = [
                role
                for role, candidates in ROLE_ARGS.items()
                if any(
                    arg == candidate or arg.endswith("/" + candidate)
                    for arg in args
                    for candidate in candidates
                )
            ]
            if not roles:
                continue
            proc = subprocess.check_output(
                ["ps", "-p", entry, "-o", "comm=,etime=,ppid="], text=True
            ).strip()
            executable = os.path.basename(os.readlink(f"/proc/{entry}/exe"))
            print(f"process role={','.join(roles)} pid={entry} exe={executable} {proc}")
            found += 1
        except (OSError, subprocess.CalledProcessError):
            continue
    if not found:
        print("process roles: no Spark, simulator, or replay process found")
    for entry in os.listdir("/proc"):
        if not entry.isdigit():
            continue
        try:
            comm = Path(f"/proc/{entry}/comm").read_text().strip()
            if comm == "java":
                proc = subprocess.check_output(
                    ["ps", "-p", entry, "-o", "comm=,etime=,ppid="], text=True
                ).strip()
                print(f"java_process pid={entry} {proc}")
        except (OSError, subprocess.CalledProcessError):
            continue


def _spark_uis() -> None:
    found = False
    for port in range(4040, 4050):
        try:
            with urlopen(f"http://127.0.0.1:{port}/api/v1/applications", timeout=2) as resp:
                apps = json.load(resp)
        except Exception:
            continue
        found = True
        print(f"Spark UI port={port} applications={len(apps)}")
        for app in apps:
            app_id = app.get("id", "unknown")
            name = app.get("name", "unknown")
            print(f"  app={name} id={app_id}")
            for endpoint in ("streaming/statistics", "streaming/batches", "streaming/queries"):
                url = f"http://127.0.0.1:{port}/api/v1/applications/{app_id}/{endpoint}"
                try:
                    with urlopen(url, timeout=3) as resp:
                        data = json.load(resp)
                except Exception as exc:
                    print(f"    endpoint={endpoint} result={type(exc).__name__}")
                    continue
                if endpoint.endswith("statistics") and isinstance(data, dict):
                    print(
                        f"    statistics batches_completed={data.get('numTotalCompletedBatches')} "
                        f"active_batches={data.get('numActiveBatches')} "
                        f"received_records={data.get('numReceivedRecords')} "
                        f"processed_records={data.get('numProcessedRecords')}"
                    )
                elif endpoint.endswith("batches") and isinstance(data, list):
                    latest = max(data, key=lambda item: item.get("batchId", -1), default={})
                    print(
                        f"    batches_returned={len(data)} latest_batch={latest.get('batchId')} "
                        f"status={latest.get('status')} input_records={latest.get('inputRecords')} "
                        f"processing_ms={latest.get('processingTime')}"
                    )
                elif endpoint.endswith("queries") and isinstance(data, list):
                    print(f"    active_queries={len(data)}")
                    for query in data:
                        progress = (query.get("recentProgress") or [{}])[-1]
                        print(
                            f"      query={query.get('name')} active={query.get('isActive')} "
                            f"batch={progress.get('batchId')} input_rows={progress.get('numInputRows')}"
                        )
        try:
            with urlopen(f"http://127.0.0.1:{port}/streaming/", timeout=3) as resp:
                final_url = resp.geturl()
                page = resp.read().decode("utf-8", "replace")
            title = re.search(r"<title>(.*?)</title>", page, flags=re.IGNORECASE | re.DOTALL)
            print(
                f"  streaming_page url={final_url} title="
                f"{html.unescape(title.group(1)).strip() if title else 'none'} bytes={len(page)}"
            )
            links = re.findall(r'href=["\']([^"\']+)["\']', page, flags=re.IGNORECASE)
            relevant = [link for link in links if "stream" in link.lower() or "query" in link.lower()]
            if relevant:
                print(f"  streaming_links={','.join(relevant[:12])}")
            page = re.sub(r"<script\b.*?</script>", " ", page, flags=re.IGNORECASE | re.DOTALL)
            page = re.sub(r"<style\b.*?</style>", " ", page, flags=re.IGNORECASE | re.DOTALL)
            text = re.sub(r"\s+", " ", html.unescape(re.sub(r"<[^>]+>", " ", page))).strip()
            for keyword in ("Active Streaming Queries", "Completed Queries", "Input Rate", "Processing Time"):
                index = text.find(keyword)
                if index >= 0:
                    print(f"  streaming_page: {text[max(0, index-100):index+900]}")
        except Exception as exc:
            print(f"  streaming_page={type(exc).__name__}")
        try:
            with urlopen(f"http://127.0.0.1:{port}/StreamingQuery/", timeout=3) as resp:
                streaming_page = resp.read().decode("utf-8", "replace")
                streaming_url = resp.geturl()
            print(f"  query_page url={streaming_url} bytes={len(streaming_page)}")
            clean = re.sub(
                r"<script\b.*?</script>|<style\b.*?</style>",
                " ",
                streaming_page,
                flags=re.IGNORECASE | re.DOTALL,
            )
            clean = re.sub(r"\s+", " ", html.unescape(re.sub(r"<[^>]+>", " ", clean))).strip()
            for keyword in ("Active", "Completed", "Query", "Input Rate", "Processing Time"):
                index = clean.find(keyword)
                if index >= 0:
                    print(f"  query_page_text: {clean[max(0,index-50):index+800]}")
                    break
        except Exception as exc:
            print(f"  query_page={type(exc).__name__}")
    if not found:
        print("Spark UI: no listener found on ports 4040-4049")


def _network() -> None:
    resolv = Path("/etc/resolv.conf")
    if resolv.exists():
        servers = [
            line.split()[1]
            for line in resolv.read_text().splitlines()
            if line.strip().startswith("nameserver ") and len(line.split()) > 1
        ]
        print(f"wsl_dns_servers={','.join(servers) if servers else 'none'}")
    for host, port, label in (
        ("netobsdl20261124.dfs.core.windows.net", 443, "azure_dfs"),
        ("localhost", 9092, "kafka_host_port"),
    ):
        try:
            resolved = socket.getaddrinfo(host, port, type=socket.SOCK_STREAM)
            addresses = sorted({item[4][0] for item in resolved})
            with socket.create_connection((host, port), timeout=3):
                pass
            print(f"network {label}=connected addresses={','.join(addresses)}")
        except Exception as exc:
            print(f"network {label}={type(exc).__name__}")


def main() -> int:
    print(f"project_root={ROOT}")
    print(f"python={sys.executable} version={sys.version.split()[0]}")
    for package in ("pyspark", "delta-spark", "confluent-kafka"):
        try:
            print(f"package {package}={metadata.version(package)}")
        except metadata.PackageNotFoundError:
            print(f"package {package}=missing")
    _processes()
    _spark_uis()
    _network()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
