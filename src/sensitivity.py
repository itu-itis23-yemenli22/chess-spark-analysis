"""Pilot checks promised in the proposal (Progress Plan, step 3) + storage sizes.

  python src/sensitivity.py PARQUET_DIR SHARD_DIR RAW_ZST OUT_DIR

1. Error-threshold sensitivity: error rate by speed class x remaining-time
   bucket for 150 / 200 / 300 cp.
2. Clock-bucket sensitivity: finer relative buckets and absolute seconds.
3. Increment handling: for consecutive own moves, time spent =
   clock_before + increment - next clock_before must be >= 0. We report the
   share of negative values with and without adding the increment
   (Lichess [%clk] already includes the increment after each move).
4. Storage: raw .zst, decompressed shards and Parquet sizes, sharding time.
"""
import json
import os
import sys

import numpy as np
import pandas as pd

pq, shards, raw, out = sys.argv[1:5]
os.makedirs(out, exist_ok=True)
moves = pd.read_parquet(os.path.join(pq, "moves"),
                        columns=["site", "ply", "mover", "tc_class", "rating_band", "stage",
                                 "clock_before_s", "time_frac", "cp_loss"])
games = pd.read_parquet(os.path.join(pq, "games"), columns=["site", "time_control"])
MIN_N = 200

# ---- 1. threshold sensitivity
rows = []
for thr in (150, 200, 300):
    g = (moves.assign(err=moves.cp_loss >= thr)
         .groupby(["tc_class", pd.cut(moves.time_frac, [-np.inf, .05, .10, .25, .50, np.inf],
                                       right=False, labels=["<5%", "5-10%", "10-25%", "25-50%", ">=50%"])],
                  observed=True)["err"].agg(["size", "mean"]).reset_index())
    g.columns = ["tc_class", "time_bucket", "n", "error_rate"]
    g["threshold_cp"] = thr
    rows.append(g)
thr_df = pd.concat(rows)
thr_df["small_group"] = thr_df.n < MIN_N
thr_df.round(4).to_csv(os.path.join(out, "sensitivity_threshold.csv"), index=False)
piv = thr_df[~thr_df.small_group].pivot_table(index=["tc_class", "time_bucket"], columns="threshold_cp",
                                               values="error_rate", observed=True)
# ratio of error rate in the lowest vs highest time bucket, per threshold
ratio = {}
for cls in piv.index.get_level_values(0).unique():
    try:
        lo, hi = piv.loc[(cls, "<5%")], piv.loc[(cls, ">=50%")]
        ratio[cls] = {int(t): round(float(lo[t] / hi[t]), 2) for t in piv.columns}
    except KeyError:
        pass

# ---- 2. bucket sensitivity
fine = (moves.assign(err=moves.cp_loss >= 200)
        .groupby(["tc_class", pd.cut(moves.time_frac, [-np.inf, .02, .05, .10, .20, .35, .50, .75, np.inf],
                                      right=False, labels=["<2%", "2-5%", "5-10%", "10-20%", "20-35%",
                                                           "35-50%", "50-75%", ">=75%"])], observed=True)
        ["err"].agg(["size", "mean"]).reset_index())
fine.columns = ["tc_class", "time_bucket", "n", "error_rate"]
fine["small_group"] = fine.n < MIN_N
fine.round(4).to_csv(os.path.join(out, "sensitivity_buckets_relative.csv"), index=False)
absb = (moves.assign(err=moves.cp_loss >= 200)
        .groupby(["tc_class", pd.cut(moves.clock_before_s, [-np.inf, 5, 10, 30, 60, 120, np.inf], right=False,
                                      labels=["<5s", "5-10s", "10-30s", "30-60s", "60-120s", ">=120s"])],
                 observed=True)["err"].agg(["size", "mean"]).reset_index())
absb.columns = ["tc_class", "clock_bucket", "n", "error_rate"]
absb["small_group"] = absb.n < MIN_N
absb.round(4).to_csv(os.path.join(out, "sensitivity_buckets_seconds.csv"), index=False)

# ---- 3. increment handling
tc = games.time_control.str.split("+", expand=True)
games["inc"] = pd.to_numeric(tc[1], errors="coerce")
m = moves.merge(games[["site", "inc"]], on="site", how="left").sort_values(["site", "mover", "ply"])
nxt = m.groupby(["site", "mover"])
m["next_clock_before"] = nxt.clock_before_s.shift(-1)
m["next_ply"] = nxt.ply.shift(-1)
pair = m[(m.next_ply == m.ply + 2) & m.inc.notna()]  # consecutive own moves, both eligible
spent_inc = pair.clock_before_s + pair.inc - pair.next_clock_before
spent_noinc = pair.clock_before_s - pair.next_clock_before
inc_check = {}
for name, mask in (("increment>0", pair.inc > 0), ("increment=0", pair.inc == 0)):
    n = int(mask.sum())
    inc_check[name] = {
        "move_pairs": n,
        "pct_negative_time_spent_with_increment": round(100 * float((spent_inc[mask] < -0.5).mean()), 3) if n else None,
        "pct_negative_time_spent_without_increment": round(100 * float((spent_noinc[mask] < -0.5).mean()), 3) if n else None,
        "median_time_spent_s": round(float(spent_inc[mask].median()), 2) if n else None,
    }
pct_frac_gt1 = round(100 * float((moves.time_frac > 1.0).mean()), 2)

# ---- 4. storage
def du(path):
    tot = 0
    for root, _, files in os.walk(path):
        tot += sum(os.path.getsize(os.path.join(root, f)) for f in files)
    return tot

man = json.load(open(os.path.join(shards, "manifest.json")))
storage = {
    "raw_zst_bytes_full_month": os.path.getsize(raw) if os.path.exists(raw) else None,
    "shard_pgn_bytes": man["decompressed_bytes"],
    "sharding_seconds": man["seconds"],
    "games": man["games"],
    "parquet_games_bytes": du(os.path.join(pq, "games")),
    "parquet_moves_bytes": du(os.path.join(pq, "moves")),
}
storage["parquet_total_bytes"] = storage["parquet_games_bytes"] + storage["parquet_moves_bytes"]
storage["parquet_vs_pgn_pct"] = round(100 * storage["parquet_total_bytes"] / storage["shard_pgn_bytes"], 2)

summary = {"error_ratio_low_vs_high_time_by_threshold": ratio,
           "increment_check": inc_check,
           "pct_moves_with_time_frac_above_1": pct_frac_gt1,
           "storage": storage}
json.dump(summary, open(os.path.join(out, "pilot_checks.json"), "w"), indent=1)
print(json.dumps(summary, indent=1))
print("\nThreshold sensitivity (error rate, groups >= 200 moves):")
print((100 * piv).round(1).to_string())
