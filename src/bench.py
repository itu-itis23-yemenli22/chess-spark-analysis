"""Local benchmark driver (single machine).

Runs each engine as a separate process, samples the peak aggregate RSS of
the whole process tree (Python + JVM + Python workers) every 0.2 s, repeats
each configuration R times and appends one JSON line per run to
results/bench.jsonl. Finally checks that all engines produce identical
aggregates (correctness check).

  python src/bench.py --input data/shards/s1 --sizes-label s1 --repeats 3 --ks 1 2 4
"""
import argparse
import json
import os
import subprocess
import sys
import threading
import time

import psutil

HERE = os.path.dirname(os.path.abspath(__file__))


def run_measured(cmd):
    proc = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    peak = [0]
    stop = threading.Event()

    def sample():
        p = psutil.Process(proc.pid)
        while not stop.is_set():
            try:
                rss = p.memory_info().rss + sum(c.memory_info().rss for c in p.children(recursive=True))
                peak[0] = max(peak[0], rss)
            except psutil.Error:
                pass
            time.sleep(0.2)

    th = threading.Thread(target=sample, daemon=True)
    th.start()
    t0 = time.time()
    out, _ = proc.communicate()
    wall = time.time() - t0
    stop.set()
    th.join()
    if proc.returncode != 0:
        print(out)
        raise SystemExit(f"failed: {' '.join(cmd)}")
    return wall, peak[0], out


def norm(rows, n_key):
    """Canonical form of aggregate rows for comparison."""
    d = {}
    for r in rows:
        k = tuple(r[:n_key])
        d[k] = tuple(round(float(x), 6) for x in r[n_key:])
    return d


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--input", required=True)
    ap.add_argument("--sizes-label", default="sample")
    ap.add_argument("--repeats", type=int, default=3)
    ap.add_argument("--ks", type=int, nargs="+", default=[1, 2])
    ap.add_argument("--out", default="results/bench.jsonl")
    ap.add_argument("--work", default="data/parquet")
    ap.add_argument("--engines", nargs="+", default=["seq", "mp", "spark"])
    ap.add_argument("--partitions", type=int, default=None,
                    help="Spark shuffle/input partitions (default: 2 x cores)")
    ap.add_argument("--skip-raw", action="store_true", help="Spark: skip raw-PGN query")
    a = ap.parse_args()
    os.makedirs(os.path.dirname(a.out), exist_ok=True)
    tmp = os.path.join("results", "tmp")
    os.makedirs(tmp, exist_ok=True)

    configs = []
    if "seq" in a.engines:
        configs.append(("seq", 1))
    for k in a.ks:
        if "mp" in a.engines:
            configs.append(("mp", k))
        if "spark" in a.engines:
            configs.append(("spark", k))

    manifest = {}
    mpath = os.path.join(a.input, "manifest.json")
    if os.path.exists(mpath):
        manifest = {k: v for k, v in json.load(open(mpath)).items() if k != "shards"}

    last = {}
    for eng, k in configs:
        for rep in range(1, a.repeats + 1):
            rj = os.path.join(tmp, f"{eng}_{k}_{rep}.json")
            if eng == "spark":
                cmd = [sys.executable, os.path.join(HERE, "spark_pipeline.py"),
                       "--master", f"local[{k}]", "--input", a.input,
                       "--out", os.path.join(a.work, f"{a.sizes_label}_k{k}"),
                       "--results", rj, "--label", f"{a.sizes_label}_k{k}_r{rep}"]
                if a.partitions:
                    cmd += ["--partitions", str(a.partitions)]
                if a.skip_raw:
                    cmd += ["--skip-raw"]
            else:
                cmd = [sys.executable, os.path.join(HERE, "run_baseline.py"), eng,
                       "--input", a.input, "--k", str(k), "--results", rj]
            wall, peak, _ = run_measured(cmd)
            res = json.load(open(rj))
            last[(eng, k)] = res
            line = {"sample": a.sizes_label, "engine": eng, "k": k, "repeat": rep,
                    "wall_s": round(wall, 2), "inner_s": res["total_s"],
                    "peak_rss_mb": round(peak / 2**20, 1),
                    "games": res["games"], "moves": res["moves"],
                    "input_bytes": manifest.get("decompressed_bytes"),
                    "steps": res.get("steps")}
            with open(a.out, "a") as f:
                f.write(json.dumps(line) + "\n")
            print(f"{eng:5s} k={k} rep={rep}: {wall:7.2f}s  peakRSS={peak/2**20:7.1f}MB", flush=True)

    # correctness: every engine must give identical aggregates
    if len(last) < 2:
        return
    ref_name, ref = next(iter(last.items()))
    ro, rt = norm(ref["agg_openings"], 4), norm(ref["agg_time"], 4)
    ok = True
    for name, r in last.items():
        same = norm(r["agg_openings"], 4) == ro and norm(r["agg_time"], 4) == rt
        ok &= same
        print(f"correctness {name} vs {ref_name}: {'OK' if same else 'MISMATCH'}")
    print("ALL ENGINES AGREE" if ok else "AGGREGATES DIFFER")


if __name__ == "__main__":
    main()
