"""مقارنة القواعد vs XGBoost على نفس الـ test set وعلى نفس المستوى: (src_ip, نافذة 5 دقايق)."""
import argparse
from html import escape
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import pandas as pd  # noqa: E402
from sklearn.metrics import precision_recall_fscore_support  # noqa: E402

from detection.rules_batch import WIN, rule_flags  # noqa: E402


def write_comparison_svg(results: pd.DataFrame, path: Path) -> None:
    """Write a dependency-free grouped metric chart for the offline holdout."""
    methods = results["method"].tolist()
    metrics = ["precision", "recall", "f1"]
    colors = {"precision": "#2563eb", "recall": "#0f9d78", "f1": "#d97706"}
    width, height = 780, 440
    left, right, top, plot_height = 76, 26, 68, 260
    baseline = top + plot_height
    group_width = (width - left - right) / max(len(methods), 1)
    bar_width, bar_gap = 38, 8
    parts = [
        f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {width} {height}" '
        'role="img" aria-labelledby="title description">',
        '<title id="title">Offline rules and XGBoost comparison</title>',
        '<desc id="description">Precision, recall, and F1 by source IP five minute window.</desc>',
        f'<rect width="{width}" height="{height}" fill="#ffffff"/>',
        '<text x="76" y="32" font-family="Segoe UI,Arial,sans-serif" '
        'font-size="21" font-weight="600" fill="#172033">Rules vs XGBoost — offline evaluation</text>',
    ]
    for fraction in (0, .25, .5, .75, 1):
        y = baseline - plot_height * fraction
        parts.append(f'<line x1="{left}" y1="{y:.1f}" x2="{width-right}" y2="{y:.1f}" stroke="#d9e0ea"/>')
        parts.append(
            f'<text x="{left-12}" y="{y+4:.1f}" text-anchor="end" '
            f'font-family="Segoe UI,Arial,sans-serif" font-size="11" '
            f'fill="#596579">{fraction:.0%}</text>'
        )
    for i, method in enumerate(methods):
        cluster_width = len(metrics) * bar_width + (len(metrics) - 1) * bar_gap
        cluster_left = left + i * group_width + (group_width - cluster_width) / 2
        for j, metric in enumerate(metrics):
            value = max(0.0, min(1.0, float(results.iloc[i][metric])))
            bar_height = plot_height * value
            x = cluster_left + j * (bar_width + bar_gap)
            y = baseline - bar_height
            parts.append(f'<rect x="{x:.1f}" y="{y:.1f}" width="{bar_width}" height="{bar_height:.1f}" '
                         f'rx="3" fill="{colors[metric]}"/>')
            parts.append(
                f'<text x="{x+bar_width/2:.1f}" y="{max(top-4,y-6):.1f}" '
                'text-anchor="middle" font-family="Segoe UI,Arial,sans-serif" '
                f'font-size="10" fill="#334155">{value:.1%}</text>'
            )
        label = escape(method)
        parts.append(
            f'<text x="{left+i*group_width+group_width/2:.1f}" '
            f'y="{baseline+24}" text-anchor="middle" '
            f'font-family="Segoe UI,Arial,sans-serif" font-size="12" '
            f'fill="#334155">{label}</text>'
        )
    legend_x = left
    for i, metric in enumerate(metrics):
        x = legend_x + i * 142
        parts.append(f'<rect x="{x}" y="{height-34}" width="12" height="12" rx="2" fill="{colors[metric]}"/>')
        parts.append(f'<text x="{x+18}" y="{height-24}" font-family="Segoe UI,Arial,sans-serif" '
                     f'font-size="12" fill="#334155">{metric.title()}</text>')
    parts.append(
        f'<text x="{width-right}" y="{height-24}" text-anchor="end" '
        'font-family="Segoe UI,Arial,sans-serif" font-size="11" fill="#64748b">'
        'Labeled holdout • source IP / 5-minute windows</text>'
    )
    parts.append('</svg>')
    path.write_text("\n".join(parts) + "\n", encoding="utf-8")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--artifacts", default="ml/artifacts")
    ap.add_argument("--ml-min-flows", type=int, default=5,
                    help="أقل عدد Flows متصنفة هجوم عشان النافذة تتعتبر هجوم")
    args = ap.parse_args()
    art = Path(args.artifacts)
    thr = json.loads((art / "config.json").read_text())["threshold"]
    df = pd.read_parquet(art / "test_predictions.parquet")
    df["window"] = df["ts"].dt.floor(WIN)

    truth = df.groupby(["src_ip", "window"])["y_true"].max().rename("truth")
    ml = (df.assign(pos=(df["y_prob"] >= thr).astype(int))
          .groupby(["src_ip", "window"])["pos"].sum().ge(args.ml_min_flows).rename("ml_pred"))
    rules = rule_flags(df).set_index(["src_ip", "window"])["rules_pred"]
    win = pd.concat([truth, ml, rules], axis=1).fillna(False)

    rows = []
    for name in ["rules_pred", "ml_pred"]:
        p, r, f1, _ = precision_recall_fscore_support(win["truth"].astype(int),
                                                      win[name].astype(int), average="binary",
                                                      zero_division=0)
        rows.append({"method": "Rules" if name == "rules_pred" else "XGBoost",
                     "precision": round(p, 4), "recall": round(r, 4), "f1": round(f1, 4)})
    both = win["rules_pred"].astype(int) | win["ml_pred"].astype(int)
    p, r, f1, _ = precision_recall_fscore_support(win["truth"].astype(int), both, average="binary",
                                                  zero_division=0)
    rows.append({"method": "Rules OR XGBoost", "precision": round(p, 4), "recall": round(r, 4),
                 "f1": round(f1, 4)})
    res = pd.DataFrame(rows)
    print(f"windows={len(win):,}  attack windows={int(win['truth'].sum()):,}")
    print(res.to_string(index=False))
    res.to_csv(art / "comparison.csv", index=False)
    (art / "comparison.md").write_text(res.to_markdown(index=False)
                                       if hasattr(res, "to_markdown") else res.to_string(index=False))
    write_comparison_svg(res, art / "comparison.svg")
    print(f"wrote {art / 'comparison.svg'}")


if __name__ == "__main__":
    main()
