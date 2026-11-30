"""Pilot analysis + figures from the Parquet written by spark_pipeline.py.
  python src/analysis.py data/parquet/1gb_k2 results/bench.jsonl results/
Outputs: openings_top.csv, time_pressure.csv, fig_scaling.png, fig_time_pressure.png
"""
import json
import os
import statistics
import sys
from collections import defaultdict

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
import pandas as pd  # noqa: E402

pq, bench, out = sys.argv[1], sys.argv[2], sys.argv[3]
os.makedirs(out, exist_ok=True)
MIN_N = 200  # flag small groups

games = pd.read_parquet(os.path.join(pq, "games"),
                        columns=["eco", "opening", "white_score", "rating_band", "tc_class"])
moves = pd.read_parquet(os.path.join(pq, "moves"),
                        columns=["time_bucket", "tc_class", "rating_band", "stage", "is_error", "cp_loss"])

# ---- openings: white win/draw/loss by ECO and speed class
g = games.dropna(subset=["white_score"])
op = (g.assign(win=g.white_score == 1.0, draw=g.white_score == 0.5, loss=g.white_score == 0.0)
      .groupby(["tc_class", "eco"]).agg(n=("win", "size"), white_win=("win", "mean"),
                                         draw=("draw", "mean"), white_loss=("loss", "mean"),
                                         white_score=("white_score", "mean"))
      .reset_index())
op["small_group"] = op["n"] < MIN_N
op = op.sort_values(["tc_class", "n"], ascending=[True, False])
op.groupby("tc_class").head(10).round(4).to_csv(os.path.join(out, "openings_top.csv"), index=False)

# ---- time pressure: error rate by remaining-time bucket and speed class
order = ["<5%", "5-10%", "10-25%", "25-50%", ">=50%"]
tp = (moves.groupby(["tc_class", "time_bucket"])
      .agg(n=("is_error", "size"), error_rate=("is_error", "mean"), mean_cp_loss=("cp_loss", "mean"))
      .reset_index())
tp["small_group"] = tp["n"] < MIN_N
tp.round(4).to_csv(os.path.join(out, "time_pressure.csv"), index=False)

fig, ax = plt.subplots(figsize=(3.4, 2.4), dpi=200)
for cls in ["bullet", "blitz", "rapid", "classical"]:
    s = tp[(tp.tc_class == cls) & (tp.n >= MIN_N)].set_index("time_bucket").reindex(order)
    if s["error_rate"].notna().sum() >= 2:
        ax.plot(order, 100 * s["error_rate"], marker="o", ms=3, lw=1.2, label=cls)
ax.set_xlabel("Remaining time before move (% of initial)", fontsize=7)
ax.set_ylabel("Moves with loss $\\geq$200 cp (%)", fontsize=7)
ax.tick_params(labelsize=6)
ax.legend(fontsize=6, frameon=False)
ax.grid(alpha=0.3, lw=0.5)
fig.tight_layout()
fig.savefig(os.path.join(out, "fig_time_pressure.png"))

# ---- scaling: median wall time per engine and k
runs = defaultdict(list)
for line in open(bench):
    r = json.loads(line)
    runs[(r["sample"], r["engine"], r["k"])].append(r)
fig, ax = plt.subplots(figsize=(3.4, 2.4), dpi=200)
samples = sorted({k[0] for k in runs if "_p" not in k[0]})
for smp in samples:
    seq = [statistics.median(x["wall_s"] for x in v) for k, v in runs.items() if k[:2] == (smp, "seq")]
    for eng, lab in [("mp", "multiprocessing"), ("spark", "Spark (ingest step)")]:
        ks = sorted(k[2] for k in runs if k[:2] == (smp, eng))
        ys = []
        for kk in ks:
            rs = runs[(smp, eng, kk)]
            if eng == "spark":  # compare like with like: parse+write step, not whole experiment
                ys.append(statistics.median(next(s["wall_s"] for s in r["steps"] if s["step"] == "ingest_to_parquet") for r in rs))
            else:
                ys.append(statistics.median(r["wall_s"] for r in rs))
        if ks:
            ax.plot(ks, ys, marker="o", ms=3, lw=1.2, label=f"{lab} [{smp}]")
            ax.set_xticks(ks)
    if seq:
        ax.axhline(seq[0], ls="--", lw=1, color="gray", label=f"sequential [{smp}]")
ax.set_xlabel("cores (k)", fontsize=7)
ax.set_ylabel("wall time (s)", fontsize=7)
ax.tick_params(labelsize=6)
ax.legend(fontsize=5.5, frameon=False)
ax.grid(alpha=0.3, lw=0.5)
fig.tight_layout()
fig.savefig(os.path.join(out, "fig_scaling.png"))

print(op.groupby("tc_class").head(5).round(3).to_string(index=False))
print()
print(tp.round(4).to_string(index=False))
