# ================================================================
# AI-IPS Live Dashboard
# Flask app + real-time feed into the hybrid IDS engine.
#
# Usage:
#   python dashboard.py --source simulate            # replay data as live traffic
#   python dashboard.py --source file --file X.csv   # follow a live CSV (CICFlowMeter)
# ================================================================
import os, sys, time, json, argparse, threading, random
from collections import deque
from datetime import datetime

import numpy as np
import pandas as pd

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from engine import IDSEngine, add_features, alert_level

from flask import Flask, jsonify, render_template

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
DATA_DIR = os.path.join(BASE_DIR, "data")

BENIGN_LABELS = {'BENIGN', 'Benign', 'benign', 'Normal', 'normal', 'NORMAL'}

app = Flask(__name__)
engine = IDSEngine()


# ==================================================================
# Live statistics tracker
# ==================================================================
class LiveStats:
    def __init__(self):
        self.lock = threading.Lock()
        self.reset()

    def reset(self):
        self.total = 0
        self.attacks = 0
        self.true_attacks = 0       # ground truth from dataset
        self.true_benign = 0
        self.tp = self.fp = self.fn = 0
        self.type_counts = {}
        self.alert_counts = {}
        self.alerts = deque(maxlen=120)
        self.timeline = deque(maxlen=180)   # per-second buckets
        self._sec = None
        self._sec_n = 0
        self._sec_atk = 0
        self._sec_score = 0.0
        self.started = time.time()
        self.last_attack_at = None
        self.current_attack_types = deque(maxlen=20)
        self.replay_status = "IDLE"
        self.last_updated = None

    # ------------------------------------------------------------------
    def add(self, results, truths=None):
        now = time.time()
        with self.lock:
            self.last_updated = now
            self.total += len(results)
            for i, r in enumerate(results):
                atk = r['is_attack']
                self.attacks += int(atk)
                self.alert_counts[r['alert']] = self.alert_counts.get(r['alert'], 0) + 1
                if atk:
                    t = r['attack_type'] or 'Unknown'
                    self.type_counts[t] = self.type_counts.get(t, 0) + 1
                    self.last_attack_at = now
                    self.current_attack_types.append(t)
                if truths is not None:
                    t = bool(truths[i])
                    self.true_attacks += int(t)
                    self.true_benign += int(not t)
                    if atk and t:     self.tp += 1
                    elif atk and not t: self.fp += 1
                    elif not atk and t: self.fn += 1
                self.alerts.appendleft({
                    'ts': datetime.fromtimestamp(now).strftime('%H:%M:%S'),
                    'score': r['score'], 'alert': r['alert'],
                    'attack': atk, 'type': r['attack_type'],
                    'conf': r['type_conf'],
                    'true': (truths[i] if truths is not None else None),
                })
            # per-second bucket
            if self._sec is None or now - self._sec >= 1:
                if self._sec is not None:
                    self.timeline.append({
                        'ts': self._sec, 'n': self._sec_n,
                        'atk': self._sec_atk,
                        'avg_score': round(self._sec_score / max(self._sec_n, 1), 4),
                    })
                self._sec, self._sec_n, self._sec_atk, self._sec_score = now, 0, 0, 0.0
            self._sec_n += len(results)
            self._sec_atk += sum(r['is_attack'] for r in results)
            self._sec_score += sum(r['score'] for r in results)

    # ------------------------------------------------------------------
    def snapshot(self):
        with self.lock:
            recent_attack = (self.last_attack_at is not None
                             and time.time() - self.last_attack_at < 8
                             and self.total > 0)
            if recent_attack:
                status = "UNDER_ATTACK"
            elif self.total == 0:
                status = "STANDBY"
            else:
                status = "SECURE"
            pps = self.total / max(time.time() - self.started, 1)
            tn = max(self.true_benign - self.fp, 0)
            precision = self.tp / max(self.tp + self.fp, 1)
            recall = self.tp / max(self.tp + self.fn, 1)
            f1 = (
                2 * precision * recall / (precision + recall)
                if precision + recall else 0.0
            )
            accuracy = (
                (self.tp + tn) / max(self.true_attacks + self.true_benign, 1)
            )

            return {
                'engine_ready': engine.ready,
                'engine_error': engine.error,
                'status': status,
                'replay_status': self.replay_status,
                'last_updated': (
                    datetime.fromtimestamp(self.last_updated).strftime('%H:%M:%S')
                    if self.last_updated else None
                ),
                'thr': engine.thr if engine.ready else None,
                'active_types': list(set(self.current_attack_types))[-3:],
                'total': self.total,
                'attacks': self.attacks,
                'attack_pct': round(self.attacks / max(self.total, 1) * 100, 2),
                'pps': round(pps, 1),
                'uptime': int(time.time() - self.started),
                'type_counts': dict(self.type_counts),
                'alert_counts': dict(self.alert_counts),
                'detection': {
                    'tp': self.tp,
                    'fp': self.fp,
                    'fn': self.fn,
                    'tn': tn,
                    'accuracy': round(accuracy * 100, 2),
                    'precision': round(precision * 100, 2),
                    'recall': round(recall * 100, 2),
                    'f1_score': round(f1 * 100, 2),
                } if self.true_attacks + self.true_benign else None,
                'alerts': list(self.alerts)[:50],
                'timeline': [
                    {'t': datetime.fromtimestamp(x['ts']).strftime('%H:%M:%S'),
                     'n': x['n'], 'atk': x['atk'], 'avg_score': x['avg_score']}
                    for x in self.timeline
                ],
            }


stats = LiveStats()


# ==================================================================
# Feeder: simulation mode
# ==================================================================
def _load_csv(name):
    p = os.path.join(DATA_DIR, name)
    if not os.path.exists(p):
        return None
    try:
        df = pd.read_csv(p, encoding='utf-8', low_memory=False)
    except Exception:
        df = pd.read_csv(p, encoding='latin-1', low_memory=False)
    df.columns = df.columns.str.strip()
    return df


def simulate_feeder(rate):
    """Benign traffic with realistic random attack bursts."""
    print("[Feeder] Loading simulation data ...")
    benign = _load_csv("Friday-WorkingHours-Morning.pcap_ISCX.csv")
    if benign is None:
        print("[Feeder] FATAL: benign file not found"); return

    lbl = 'Label' if 'Label' in benign.columns else benign.columns[-1]
    benign = benign[benign[lbl].str.strip().isin(BENIGN_LABELS)]

    attack_pool = {}
    for fname in ["Friday-WorkingHours-Afternoon-DDos.pcap_ISCX.csv",
                  "Friday-WorkingHours-Afternoon-PortScan.pcap_ISCX.csv",
                  "Tuesday-WorkingHours.pcap_ISCX.csv",
                  "Thursday-WorkingHours-Morning-WebAttacks.pcap_ISCX.csv"]:
        df = _load_csv(fname)
        if df is None: continue
        l = 'Label' if 'Label' in df.columns else df.columns[-1]
        atk = df[~df[l].str.strip().isin(BENIGN_LABELS)]
        for t, g in atk.groupby(l):
            attack_pool[str(t).strip()] = g
    print(f"[Feeder] Attack pool: { {k: len(v) for k, v in attack_pool.items()} }")

    b_i, a_i = 0, {k: 0 for k in attack_pool}
    burst, burst_type, burst_left = False, None, 0
    next_burst_at = time.time() + random.uniform(10, 25)

    CHUNK = max(rate // 2, 20)
    while True:
        try:
            if not engine.ready:
                engine.load()
                time.sleep(5); continue

            if not burst and time.time() >= next_burst_at and attack_pool:
                burst = True
                burst_type = random.choice(list(attack_pool.keys()))
                burst_left = random.randint(40, 120)
                print(f"[Feeder] >>> ATTACK BURST: {burst_type} ({burst_left} flows)")

            if burst:
                g = attack_pool[burst_type]
                rows = g.iloc[a_i[burst_type]: a_i[burst_type] + CHUNK]
                a_i[burst_type] = (a_i[burst_type] + CHUNK) % max(len(g) - CHUNK, 1)
                burst_left -= len(rows)
                if burst_left <= 0:
                    burst = False
                    next_burst_at = time.time() + random.uniform(15, 40)
                truths = [True] * len(rows)
            else:
                rows = benign.iloc[b_i: b_i + CHUNK]
                b_i = (b_i + CHUNK) % max(len(benign) - CHUNK, 1)
                truths = [False] * len(rows)

            if rows.empty:
                time.sleep(0.2); continue

            res = engine.score_batch(rows)
            if res: stats.add(res, truths)
            time.sleep(CHUNK / max(rate, 1))
        except Exception as e:
            print(f"[Feeder] {e}")
            time.sleep(2)


# ==================================================================
# Feeder: live CSV tail mode (CICFlowMeter compatible)
# ==================================================================
def file_feeder(path):
    print(f"[Feeder] Tailing {path}")
    with open(path, encoding='utf-8', errors='replace') as f:
        header = f.readline().strip().split(',')
        f.seek(0, 2)  # jump to end
        buf = []
        while True:
            line = f.readline()
            if not line:
                if buf:
                    rows = pd.DataFrame([dict(zip(header, x.split(',')))
                                         for x in buf])
                    res = engine.score_batch(rows)
                    if res: stats.add(res)
                    buf = []
                engine.load() if not engine.ready else None
                time.sleep(1); continue
            buf.append(line.strip())
            if len(buf) >= 100:
                rows = pd.DataFrame([dict(zip(header, x.split(',')))
                                     for x in buf])
                res = engine.score_batch(rows)
                if res: stats.add(res)
                buf = []


# ==================================================================
# Routes
# ==================================================================
@app.route("/")
def index():
    return render_template("index.html")


@app.route("/api/stats")
def api_stats():
    return jsonify(stats.snapshot())


# ==================================================================
if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument('--source', choices=['simulate', 'file'], default='simulate')
    ap.add_argument('--file', default=None, help='CSV to tail in file mode')
    ap.add_argument('--rate', type=int, default=200, help='flows per second')
    ap.add_argument('--port', type=int, default=5050)
    ap.add_argument('--host', default='0.0.0.0',
                    help='0.0.0.0 = reachable from the whole network (default)')
    args = ap.parse_args()

    target = args.file
    if args.source == 'file' and not target:
        sys.exit("[Error] --file is required with --source file")

    t = threading.Thread(target=simulate_feeder if args.source == 'simulate'
                         else file_feeder,
                         args=(args.rate,) if args.source == 'simulate'
                         else (target,), daemon=True)
    t.start()

    print(f"[Dashboard] http://{args.host}:{args.port}  "
          f"(open from any machine: http://<this-server-ip>:{args.port})")
    app.run(host=args.host, port=args.port, debug=False, use_reloader=False)
