#!/usr/bin/env bash
set -euo pipefail

ROOT="/mnt/c/Users/Hasan/Downloads/netobs-project/netobs-project"
PYTHON="$ROOT/.venv-linux/bin/python"

cd "$ROOT"
[[ "$(pwd -P)" == "$ROOT" ]] || { echo "Unexpected project path; refusing to start."; exit 2; }
[[ -x "$PYTHON" ]] || { echo "Existing WSL Python environment is unavailable."; exit 2; }

for cmdline in /proc/[0-9]*/cmdline; do
  if tr '\0' '\n' < "$cmdline" 2>/dev/null | grep -Eq '(^|/)spark/run\.py$'; then
    pid="${cmdline#/proc/}"
    pid="${pid%/cmdline}"
    echo "Spark process already exists (pid=$pid); refusing a duplicate start."
    exit 3
  fi
done

settings="$("$PYTHON" -c 'from spark import config as C; print(f"{C.LAKE_MODE} {C.MAX_OFFSETS_PER_TRIGGER}")')"
[[ "$settings" == "azure 2000" ]] || {
  echo "Spark configuration is not Azure/2000; refusing to start."
  exit 4
}

export PYSPARK_PYTHON="$PYTHON"
export PYSPARK_DRIVER_PYTHON="$PYTHON"
nohup setsid "$PYTHON" "$ROOT/spark/run.py" >> "$ROOT/logs/spark-streaming.log" 2>&1 < /dev/null &
pid=$!
sleep 5
if kill -0 "$pid" 2>/dev/null; then
  echo "Spark launched from the existing project and checkpoints (pid=$pid, lake=azure, maxOffsetsPerTrigger=2000)."
else
  echo "Spark exited during startup (pid=$pid); inspect the local streaming log with secrets redacted."
  exit 1
fi
