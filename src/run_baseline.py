"""CLI for the baselines: python src/run_baseline.py seq|mp --input DIR [--k 4] --results out.json"""
import argparse
import json
import os
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from baselines import run_multiprocessing, run_sequential  # noqa: E402

ap = argparse.ArgumentParser()
ap.add_argument("engine", choices=["seq", "mp"])
ap.add_argument("--input", required=True)
ap.add_argument("--k", type=int, default=os.cpu_count())
ap.add_argument("--results", required=True)
ap.add_argument("--label", default="")
a = ap.parse_args()

t0 = time.time()
if a.engine == "seq":
    acc, g, m = run_sequential(a.input)
else:
    acc, g, m = run_multiprocessing(a.input, a.k)
wall = time.time() - t0
with open(a.results, "w") as f:
    json.dump({"engine": a.engine, "k": 1 if a.engine == "seq" else a.k, "label": a.label,
               "games": g, "moves": m, "total_s": round(wall, 2),
               "agg_openings": [list(k) + list(v) for k, v in acc["open"].items()],
               "agg_time": [list(k) + list(v) for k, v in acc["time"].items()]}, f)
print(f"[{a.engine}] {wall:.2f}s games={g} moves={m}")
