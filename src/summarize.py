"""Summarize results/bench.jsonl -> median over repeats, speed-up vs k=1 and vs sequential.
  python src/summarize.py results/bench.jsonl
"""
import json
import statistics
import sys
from collections import defaultdict

path = sys.argv[1] if len(sys.argv) > 1 else "results/bench.jsonl"
runs = defaultdict(list)
for line in open(path):
    r = json.loads(line)
    runs[(r["sample"], r["engine"], r["k"])].append(r)

rows = {}
for key, rs in runs.items():
    step = defaultdict(list)
    for r in rs:
        for s in r.get("steps") or []:
            step[s["step"]].append(s)
    rows[key] = {
        "wall": statistics.median(r["wall_s"] for r in rs),
        "mem": statistics.median(r["peak_rss_mb"] for r in rs),
        "games": rs[0]["games"], "moves": rs[0]["moves"], "n": len(rs),
        "ingest": statistics.median(s["wall_s"] for s in step["ingest_to_parquet"]) if step else None,
        "q_parquet": statistics.median(s["wall_s"] for s in step["q_openings_parquet_nocache_2"]) if step else None,
        "q_cache": statistics.median(s["wall_s"] for s in step["q_openings_parquet_cache_2"]) if step else None,
        "q_cache_mat": statistics.median(s["wall_s"] for s in step["cache_materialize"]) if step else None,
        "q_raw": statistics.median(s["wall_s"] for s in step["q_openings_raw_pgn"]) if step.get("q_openings_raw_pgn") else None,
        "shuffle_mb": statistics.median(sum(s["shuffle_write_bytes"] for s in ss) for ss in
                                        zip(*step.values())) / 1e6 if step else None,
    }

print("Comparable time = wall time of one parse+aggregate pass for the baselines,")
print("and the ingest->Parquet step for Spark (full Spark run also runs queries).\n")
print("| sample | engine | k | runs | comparable time (s) | speed-up vs seq | speed-up vs k=1 | full run wall (s) | peak RSS (MB) | games/s |")
print("|---|---|---|---|---|---|---|---|---|---|")


def comp(v):
    return v["ingest"] if v["ingest"] is not None else v["wall"]


def ratio(a, b):
    return f"{a / b:.2f}" if a and b else "-"


for (smp, eng, k), v in sorted(rows.items()):
    seq = rows.get((smp, "seq", 1))
    k1 = rows.get((smp, eng, 1))
    c = comp(v)
    print(f"| {smp} | {eng} | {k} | {v['n']} | {c:.2f} | {ratio(comp(seq) if seq else None, c)} | "
          f"{ratio(comp(k1) if k1 else None, c)} | {v['wall']:.2f} | {v['mem']:.0f} | {v['games'] / c:.0f} |")

print("\nSpark step breakdown (median, s):")
print("| sample | k | ingest→Parquet | query on Parquet | query on cached DF | query on raw PGN | total shuffle write (MB) |")
print("|---|---|---|---|---|---|---|")
for (smp, eng, k), v in sorted(rows.items()):
    if eng == "spark":
        raw = f"{v['q_raw']:.2f}" if v["q_raw"] is not None else "-"
        print(f"| {smp} | {k} | {v['ingest']:.2f} | {v['q_parquet']:.2f} | {v['q_cache']:.2f} | {raw} | {v['shuffle_mb']:.2f} |")
