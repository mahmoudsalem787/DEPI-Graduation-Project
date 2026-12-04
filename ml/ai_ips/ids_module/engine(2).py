# ================================================================
# AI-IPS Live Engine
# Loads the trained models and scores network flows in real time.
# ================================================================
import os, json, threading
from collections import deque

import numpy as np
import pandas as pd
import joblib

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
DEFAULT_MODEL_DIR = os.path.join(BASE_DIR, "model")

SUSPICIOUS_COLS = ['Flow ID', 'Source IP', 'Destination IP',
                   'Source Port', 'Timestamp', 'timestamp', 'flow_id']


def add_features(df):
    """Same engineered features used during training."""
    df = df.copy()
    needed = {'Total Fwd Packets', 'Total Backward Packets',
              'Total Length of Fwd Packets', 'Total Length of Bwd Packets',
              'Flow Bytes/s', 'Flow Packets/s'}
    if needed.issubset(set(df.columns)):
        df['bytes_ratio']    = df['Total Fwd Packets'] / (df['Total Backward Packets'] + 1)
        df['packet_ratio']   = df['Total Length of Fwd Packets'] / (df['Total Length of Bwd Packets'] + 1)
        df['flow_intensity'] = df['Flow Bytes/s'] / (df['Flow Packets/s'] + 1)
        df['fwd_bwd_diff']   = df['Total Fwd Packets'] - df['Total Backward Packets']
        df['total_pkts']     = df['Total Fwd Packets'] + df['Total Backward Packets']
        df['pkt_len_ratio']  = df['Total Length of Fwd Packets'] / (
            df['Total Length of Bwd Packets'] + df['Total Fwd Packets'] + 1)
    return df


def alert_level(score, thr):
    if score < thr:         return "NORMAL"
    elif score < thr + .15: return "LOW"
    elif score < thr + .30: return "MEDIUM"
    elif score < thr + .40: return "HIGH"
    else:                   return "CRITICAL"


class IDSEngine:
    """Hybrid XGBoost + IsolationForest engine with attack-type classifier."""

    def __init__(self, model_dir=DEFAULT_MODEL_DIR):
        self.model_dir = model_dir
        self.ready = False
        self.error = None
        self.config = {}
        self._lock = threading.Lock()
        self._iforest_hist = deque(maxlen=8000)
        self.load()

    # ------------------------------------------------------------------
    def load(self):
        try:
            with open(os.path.join(self.model_dir, "config.json"),
                      encoding="utf-8") as f:
                self.config = json.load(f)
            self.xgb_bin  = joblib.load(os.path.join(self.model_dir, "xgb_binary.pkl"))
            self.type_clf = joblib.load(os.path.join(self.model_dir, "xgb_type.pkl"))
            self.iforest  = joblib.load(os.path.join(self.model_dir, "iforest.pkl"))
            self.scaler   = joblib.load(os.path.join(self.model_dir, "scaler.pkl"))
            self.selector = joblib.load(os.path.join(self.model_dir, "selector.pkl"))
            self.common_cols = list(self.config['common_cols'])
            self.attack_types = list(self.config['attack_types'])
            self.w_sup = float(self.config['W_SUP'])
            self.w_hst = float(self.config['W_HST'])
            self.thr   = float(self.config['THR_MAIN'])
            self.ready = True
            self.error = None
            print(f"[Engine] Models loaded ✓  (thr={self.thr:.3f}, "
                  f"w_sup={self.w_sup:.2f}, w_hst={self.w_hst:.2f}, "
                  f"{len(self.attack_types)} attack types)")
        except Exception as e:
            self.ready = False
            self.error = str(e)

    # ------------------------------------------------------------------
    def _norm_iforest(self, raw):
        with self._lock:
            hist = list(self._iforest_hist)
        if len(hist) >= 200:
            lo, hi = np.percentile(hist, 1), np.percentile(hist, 99)
        else:
            lo, hi = -0.5, 0.0
        rng = max(hi - lo, 1e-9)
        return np.clip((np.asarray(raw) - lo) / rng, 0, 1)

    # ------------------------------------------------------------------
    def score_batch(self, rows: pd.DataFrame):
        """rows: raw CICIDS-style flow rows (one per network flow).
        Returns list of dicts with score / is_attack / alert / attack_type."""
        if not self.ready or rows.empty:
            return None
        df = add_features(rows)
        X = df.select_dtypes(include=[np.number]) \
              .reindex(columns=self.common_cols, fill_value=0)
        X = X.replace([np.inf, -np.inf], np.nan).fillna(0)
        Xs = self.scaler.transform(self.selector.transform(X))

        ss  = self.xgb_bin.predict_proba(Xs)[:, 1]
        raw = -self.iforest.decision_function(Xs)
        with self._lock:
            self._iforest_hist.extend(raw.tolist())
        sh = self._norm_iforest(raw)

        # hybrid fusion (same formula as training)
        cs, ch = np.abs(ss - .5), np.abs(sh - .5)
        tot = cs + ch + 1e-9
        ws = self.w_sup + (cs / tot) * (1 - self.w_sup - self.w_hst)
        wh = self.w_hst + (ch / tot) * (1 - self.w_sup - self.w_hst)
        nm = ws + wh + 1e-9
        hyb = (ws / nm) * ss + (wh / nm) * sh

        preds = (hyb > self.thr)
        types, confs = [None] * len(rows), [None] * len(rows)
        atk_idx = np.where(preds)[0]
        if len(atk_idx):
            tp = self.type_clf.predict_proba(Xs[atk_idx])
            best = tp.argmax(axis=1)
            for k, i in enumerate(atk_idx):
                types[i] = self.attack_types[int(best[k])]
                confs[i] = round(float(tp[k, best[k]]), 4)

        out = []
        for i in range(len(rows)):
            sc = float(hyb[i])
            out.append({
                'score': round(sc, 4),
                'is_attack': bool(preds[i]),
                'alert': alert_level(sc, self.thr),
                'attack_type': types[i],
                'type_conf': confs[i],
            })
        return out
