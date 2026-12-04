"""Read-only summary of the existing ADLS Spark Structured Streaming checkpoints."""

import json
import re
import sys
from datetime import datetime, timezone
from pathlib import Path

from azure.storage.blob import BlobServiceClient
from dotenv import dotenv_values


ROOT = Path(__file__).resolve().parents[1]
CHECKPOINTS = (
    "bronze",
    "silver",
    "detect_portscan_netflow",
    "detect_portscan_fw",
    "detect_bruteforce_fw",
    "detect_blocked_fw",
)


def _batch_ids(names: list[str], group: str) -> list[int]:
    prefix = f"{group}/"
    return sorted(
        int(name[len(prefix) :])
        for name in names
        if name.startswith(prefix) and name[len(prefix) :].isdigit()
    )


def _latest_batch_time(container, checkpoint: str, batch_id: int) -> str:
    blob = container.get_blob_client(f"{checkpoint}/offsets/{batch_id}")
    data = blob.download_blob(timeout=5).readall().decode("utf-8", "replace")
    for line in data.splitlines():
        try:
            header = json.loads(line)
        except json.JSONDecodeError:
            continue
        stamp = header.get("batchTimestampMs") if isinstance(header, dict) else None
        if stamp:
            return datetime.fromtimestamp(stamp / 1000, tz=timezone.utc).isoformat()
    return "unknown"


def _read_schemas(data: bytes) -> list[dict]:
    decoded = data.decode("utf-8", "ignore")
    decoder = json.JSONDecoder()
    schemas = []
    for match in re.finditer(r'\{"type":"struct"', decoded):
        try:
            schema, _ = decoder.raw_decode(decoded, match.start())
        except json.JSONDecodeError:
            continue
        schemas.append(schema)
    return schemas


def _print_state_schema(container, checkpoint: str) -> bool:
    name = f"{checkpoint}/state/0/0/_metadata/schema"
    blob = container.get_blob_client(name)
    if not blob.exists():
        print(f"{checkpoint} state schema: missing")
        return False
    schemas = _read_schemas(blob.download_blob(timeout=5).readall())
    if len(schemas) < 2:
        print(f"{checkpoint} state schema: unreadable")
        return False

    key_fields = schemas[0].get("fields", [])
    value_fields = schemas[-1].get("fields", [])
    key_names = []
    watermark_ms = None
    for field in key_fields:
        if field.get("name") == "window":
            nested = field.get("type", {}).get("fields", [])
            key_names.extend(f"window.{item.get('name')}" for item in nested)
            watermark_ms = field.get("metadata", {}).get("spark.watermarkDelayMs")
        else:
            key_names.append(field.get("name", "unknown"))
    buffer = ",".join(
        f"{field.get('name')}:{field.get('type')}" for field in value_fields
    ) or "unknown"
    print(f"{checkpoint} state schema: key={','.join(key_names)} "
          f"key_fields={len(key_fields)} buffer_fields={len(value_fields)} "
          f"buffer={buffer} watermark_ms={watermark_ms}")
    return True


def main() -> int:
    cfg = dotenv_values(ROOT / ".env")
    account = cfg.get("AZURE_STORAGE_ACCOUNT")
    key = cfg.get("AZURE_STORAGE_ACCOUNT_KEY")
    if not account or not key:
        print("Azure storage account/key missing from .env; values suppressed.", file=sys.stderr)
        return 2

    try:
        service = BlobServiceClient(
            account_url=f"https://{account}.blob.core.windows.net",
            credential=key,
            retry_total=0,
            connection_timeout=5,
            read_timeout=5,
        )
        container = service.get_container_client("checkpoints")
        consistent = True
        for checkpoint in CHECKPOINTS:
            blobs = list(
                container.list_blobs(name_starts_with=f"{checkpoint}/", timeout=5)
            )
            names = [blob.name[len(checkpoint) + 1 :] for blob in blobs]
            offsets = _batch_ids(names, "offsets")
            commits = _batch_ids(names, "commits")
            latest = offsets[-1] if offsets else None
            committed = commits[-1] if commits else None
            timestamp = (
                _latest_batch_time(container, checkpoint, latest)
                if latest is not None
                else "unknown"
            )
            state_count = sum(name.startswith("state/") for name in names)
            has_metadata = "metadata" in names
            print(
                f"{checkpoint}: metadata={has_metadata} offset_batch={latest} "
                f"commit_batch={committed} latest_batch_utc={timestamp} "
                f"state_blobs={state_count}"
            )
            consistent &= has_metadata and latest is not None and latest == committed

        for checkpoint in CHECKPOINTS[2:]:
            _print_state_schema(container, checkpoint)
        return 0 if consistent else 1
    except Exception as exc:  # Avoid logging SDK request details or credentials.
        print(f"Azure checkpoint check failed: {type(exc).__name__}; details suppressed.", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
