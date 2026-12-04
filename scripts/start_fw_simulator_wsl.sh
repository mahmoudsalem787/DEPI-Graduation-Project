#!/usr/bin/env bash
set -euo pipefail

ROOT="/mnt/c/Users/Hasan/Downloads/netobs-project/netobs-project"
PYTHON="$ROOT/.venv-linux/bin/python"

cd "$ROOT"
[[ "$(pwd -P)" == "$ROOT" ]] || { echo "Unexpected project path; refusing to start."; exit 2; }
[[ -x "$PYTHON" ]] || { echo "Existing WSL Python environment is unavailable."; exit 2; }

for cmdline in /proc/[0-9]*/cmdline; do
  if tr '\0' '\n' < "$cmdline" 2>/dev/null | grep -Eq '(^|/)producer/fw_simulator\.py$'; then
    pid="${cmdline#/proc/}"
    pid="${pid%/cmdline}"
    echo "Firewall simulator already exists (pid=$pid); refusing a duplicate start."
    exit 3
  fi
done

if ! "$PYTHON" -c 'from confluent_kafka import Producer' >/dev/null 2>&1; then
  echo "Existing WSL confluent-kafka dependency is unavailable."
  exit 4
fi

nohup setsid "$PYTHON" "$ROOT/producer/fw_simulator.py" \
  --rate 1 --duration 0 --topic fw_logs --bootstrap localhost:9092 \
  >> "$ROOT/logs/fw-simulator.log" 2>&1 < /dev/null &
pid=$!
sleep 2
if kill -0 "$pid" 2>/dev/null; then
  echo "Firewall simulator launched (pid=$pid, rate=1 event/s, topic=fw_logs)."
else
  echo "Firewall simulator exited during startup (pid=$pid)."
  exit 1
fi
