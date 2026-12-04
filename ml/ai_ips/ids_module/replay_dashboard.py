import argparse
import threading
import time
from pathlib import Path

import pandas as pd

from dashboard import app, engine, stats

PROJECT_ROOT = Path(__file__).resolve().parents[3]

DATA_FILES = [
    "Monday-WorkingHours.pcap_ISCX.csv",
    "Tuesday-WorkingHours.pcap_ISCX.csv",
    "Wednesday-workingHours.pcap_ISCX.csv",
    "Thursday-WorkingHours-Morning-WebAttacks.pcap_ISCX.csv",
    "Thursday-WorkingHours-Afternoon-Infilteration.pcap_ISCX.csv",
    "Friday-WorkingHours-Morning.pcap_ISCX.csv",
    "Friday-WorkingHours-Afternoon-PortScan.pcap_ISCX.csv",
    "Friday-WorkingHours-Afternoon-DDos.pcap_ISCX.csv",
]


def replay_feeder(chunk_size, delay, limit_per_file):
    stats.reset()
    with stats.lock:
        stats.replay_status = "RUNNING"

    print("\n[Replay] Starting CICIDS2017 sequential replay", flush=True)

    total_processed = 0

    for filename in DATA_FILES:
        path = PROJECT_ROOT / "data" / filename

        if not path.exists():
            print(f"[Replay] Missing file: {path}", flush=True)
            continue

        print(f"\n[Replay] Reading: {filename}", flush=True)
        file_processed = 0

        try:
            reader = pd.read_csv(path, chunksize=chunk_size, low_memory=False)

            for chunk in reader:
                chunk.columns = chunk.columns.str.strip()

                if "Label" not in chunk.columns:
                    print(f"[Replay] No Label column in {filename}", flush=True)
                    break

                truths = (
                    chunk["Label"]
                    .astype(str)
                    .str.strip()
                    .str.upper()
                    .ne("BENIGN")
                    .tolist()
                )

                features = chunk.drop(columns=["Label"])

                results = engine.score_batch(features)

                if results is not None:
                    stats.add(results, truths)
                    processed = len(results)
                    total_processed += processed
                    file_processed += processed

                    print(
                        f"[Replay] {filename}: {file_processed:,} rows | "
                        f"Total: {total_processed:,}",
                        flush=True,
                    )

                if limit_per_file and file_processed >= limit_per_file:
                    print(
                        f"[Replay] Test limit reached for {filename}",
                        flush=True,
                    )
                    break

                if delay:
                    time.sleep(delay)

        except Exception as exc:
            print(f"[Replay] Error in {filename}: {exc}", flush=True)

    with stats.lock:
        stats.replay_status = "COMPLETED"

    print(
        f"\n[Replay] Finished. Total processed: {total_processed:,}",
        flush=True,
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--chunk-size", type=int, default=1000)
    parser.add_argument("--delay", type=float, default=0.1)
    parser.add_argument("--limit-per-file", type=int, default=10000)
    parser.add_argument("--port", type=int, default=5050)
    args = parser.parse_args()

    if not engine.ready:
        raise RuntimeError("AI Engine is not ready. Check model artifacts.")

    worker = threading.Thread(
        target=replay_feeder,
        args=(args.chunk_size, args.delay, args.limit_per_file),
        daemon=True,
    )
    worker.start()

    print("\nDashboard: http://localhost:5050", flush=True)
    app.run(
        host="127.0.0.1",
        port=args.port,
        debug=False,
        use_reloader=False,
    )
