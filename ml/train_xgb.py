"""تدريب XGBoost (BENIGN vs Attack) على CIC-IDS2017 بتقسيم زمني (مش عشوائي).

لكل يوم/ملف: أول 70% من الزمن = train، آخر 30% = test. الـ test مش بيتلمس في التدريب.
المخرجات في ml/artifacts: xgb_binary.json, config.json, test_predictions.parquet
"""
import argparse
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import pandas as pd  # noqa: E402
from sklearn.metrics import precision_recall_fscore_support, roc_auc_score  # noqa: E402
from xgboost import XGBClassifier  # noqa: E402

from shared.cic import ordered_files, read_cic  # noqa: E402

ID_COLS = ["Flow ID", "Source IP", "Destination IP", "Timestamp", "Source Port", "Label"]


def load(data_dir, split, nrows=None):
    train, test = [], []
    for path in ordered_files(data_dir):
        print("[load]", path.name, flush=True)
        df = read_cic(path, nrows=nrows)
        df = df.loc[:, ~df.columns.duplicated()]
        num = df.select_dtypes("number").columns
        df[num] = df[num].astype("float32")
        cut = df["Timestamp"].quantile(split)
        train.append(df[df["Timestamp"] <= cut])
        test.append(df[df["Timestamp"] > cut])
    return pd.concat(train, ignore_index=True), pd.concat(test, ignore_index=True)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--data-dir", default="data")
    ap.add_argument("--out", default="ml/artifacts")
    ap.add_argument("--split", type=float, default=0.7)
    ap.add_argument("--benign-frac", type=float, default=0.2, help="نسبة BENIGN في التدريب فقط")
    ap.add_argument("--nrows", type=int, default=None, help="للتجربة السريعة")
    ap.add_argument("--threshold", type=float, default=0.5)
    args = ap.parse_args()

    train, test = load(args.data_dir, args.split, args.nrows)
    feats = [c for c in train.select_dtypes("number").columns if c not in ID_COLS]
    benign = train["Label"] == "BENIGN"
    train = pd.concat([train[~benign], train[benign].sample(frac=args.benign_frac, random_state=7)])
    y_tr = (train["Label"] != "BENIGN").astype(int)
    y_te = (test["Label"] != "BENIGN").astype(int)
    print(f"[data] train={len(train):,} (attacks={y_tr.sum():,})  test={len(test):,} "
          f"(attacks={y_te.sum():,})", flush=True)
    if y_te.sum() == 0 or y_tr.sum() == 0:
        sys.exit("مفيش هجمات كفاية في train أو test. استخدم كل الملفات.")

    model = XGBClassifier(n_estimators=200, max_depth=8, learning_rate=0.1, subsample=0.8,
                          colsample_bytree=0.8, tree_method="hist", n_jobs=4,
                          eval_metric="aucpr", scale_pos_weight=1.0)
    model.fit(train[feats], y_tr)
    prob = model.predict_proba(test[feats])[:, 1]
    pred = (prob >= args.threshold).astype(int)
    p, r, f1, _ = precision_recall_fscore_support(y_te, pred, average="binary", zero_division=0)
    auc = roc_auc_score(y_te, prob)
    print(f"[flow-level test] precision={p:.4f} recall={r:.4f} f1={f1:.4f} auc={auc:.4f}")
    print("[recall per label]")
    for lbl, g in test.assign(pred=pred).groupby("Label"):
        if lbl != "BENIGN":
            print(f"  {lbl:32s} n={len(g):7d} recall={g['pred'].mean():.3f}")

    out = Path(args.out)
    out.mkdir(parents=True, exist_ok=True)
    model.save_model(out / "xgb_binary.json")
    (out / "config.json").write_text(json.dumps(
        {"features": feats, "threshold": args.threshold, "split": args.split,
         "metrics": {"precision": p, "recall": r, "f1": f1, "auc": auc}}, indent=2))
    pd.DataFrame({
        "ts": test["Timestamp"].values, "src_ip": test["Source IP"].values,
        "dst_ip": test["Destination IP"].values,
        "dst_port": test["Destination Port"].values, "label": test["Label"].values,
        "y_true": y_te.values, "y_prob": prob.astype("float32"),
    }).to_parquet(out / "test_predictions.parquet", index=False)
    print("[saved]", out)


if __name__ == "__main__":
    main()
