"""Build colab_1gb_pilot.ipynb with all source files embedded via %%writefile."""
import os
import nbformat as nbf

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SRC = ["pgn_parse.py", "shard.py", "baselines.py", "run_baseline.py", "spark_pipeline.py",
       "bench.py", "summarize.py", "audit.py", "analysis.py", "sensitivity.py"]

nb = nbf.v4.new_notebook()
C = nb.cells
md = lambda s: C.append(nbf.v4.new_markdown_cell(s))  # noqa: E731
code = lambda s: C.append(nbf.v4.new_code_cell(s))  # noqa: E731

md("""# YZV411E – SaboPasha: 1 GB pilot (Colab)

Runs the full single-machine pilot on the **first 1 GB (decompressed) of the
Lichess April 2017 archive**:

1. record machine resources  2. install Spark  3. download + verify data
4. build shards  5. data audit  6. benchmark sequential / multiprocessing / Spark `local[k]`
7. partition experiment  8. pilot analysis + figures  9. save everything to Drive

**Before you start:** `Runtime → Change runtime type` → CPU, and if you have Colab Pro
pick *High-RAM* (more cores = better scaling curve). Then `Runtime → Run all`.
With 3 repeats the whole notebook takes roughly 30–60 min; most of it is cell 6.
Do not close the tab while it runs. All results are copied to
`MyDrive/big_data/results_1gb/` at the end.""")

code("""# ---- settings ----
MONTH      = "2017-04"
SAMPLE_GB  = 1          # decompressed GB to use for the pilot
SHARD_MB   = 64         # 64 MB shards -> 16 shards for 1 GB (>= 2 tasks per core)
REPEATS    = 3          # runs per configuration (median is reported)
DRIVE_DIR  = "/content/drive/MyDrive/big_data"
SAVE_ZST_TO_DRIVE = True  # keep a copy of the 3.5 GB archive in Drive for later sessions

FILE = f"lichess_db_standard_rated_{MONTH}.pgn.zst"
LABEL = f"{SAMPLE_GB}gb"
SHARDS = f"data/shards/{MONTH}_{LABEL}"
%cd /content
!mkdir -p /content/work && echo ok
%cd /content/work""")

code("""# ---- 1. machine resources (goes into the report) ----
import json, os, platform, subprocess, psutil
NCORES = os.cpu_count()
res = {"cores": NCORES, "ram_gb": round(psutil.virtual_memory().total / 2**30, 1),
       "disk_free_gb": round(psutil.disk_usage('/content').free / 2**30, 1),
       "cpu": subprocess.run("lscpu | grep 'Model name' | cut -d: -f2", shell=True,
                             capture_output=True, text=True).stdout.strip(),
       "python": platform.python_version()}
os.makedirs("results", exist_ok=True)
json.dump(res, open("results/machine.json", "w"), indent=1)
KS = [k for k in (1, 2, 4, 8, 16) if k <= NCORES]
print(res, "\\nk values to test:", KS)""")

code("""# ---- 2. install Java (if missing) and Python packages ----
!java -version 2>&1 | head -1 || true
!which java >/dev/null || (apt-get -qq update && apt-get -qq install -y openjdk-17-jdk-headless > /dev/null)
!pip -q install pyspark==3.5.3 zstandard chess psutil pyarrow
!java -version 2>&1 | head -1""")

code("""# ---- mount Google Drive ----
from google.colab import drive
drive.mount('/content/drive')
os.makedirs(DRIVE_DIR, exist_ok=True)""")

md("### Code (same files as in `big_data/code/src`)")
for f in SRC:
    body = open(os.path.join(ROOT, "src", f)).read()
    C.append(nbf.v4.new_code_cell(f"%%writefile src/{f}\n{body}"))
# %%writefile needs the directory first
C.insert(len(C) - len(SRC), nbf.v4.new_code_cell("!mkdir -p src data/raw results"))

code("""# ---- 3. download + verify (reuses the copy in Drive if present) ----
drive_zst = f"{DRIVE_DIR}/raw/{FILE}"
if os.path.exists(drive_zst):
    print("copying archive from Drive")
    !cp "{drive_zst}" data/raw/
else:
    !wget -q --show-progress -c https://database.lichess.org/standard/{FILE} -P data/raw
!wget -q -O data/raw/sha256sums.txt https://database.lichess.org/standard/sha256sums.txt
!cd data/raw && grep -F "{FILE}" sha256sums.txt | sha256sum -c -
!ls -l data/raw/{FILE}
if SAVE_ZST_TO_DRIVE and not os.path.exists(drive_zst):
    !mkdir -p "{DRIVE_DIR}/raw" && cp data/raw/{FILE} "{DRIVE_DIR}/raw/" """)

code("""# ---- 4. shards: first SAMPLE_GB of decompressed text, cut at complete games ----
!python src/shard.py data/raw/{FILE} {SHARDS} --shard-mb {SHARD_MB} --max-gb {SAMPLE_GB}
!cp {SHARDS}/manifest.json results/manifest_{LABEL}.json""")

code("""# ---- 5. data audit: malformed records, clock / eval coverage ----
!python src/audit.py {SHARDS} results/audit_{LABEL}.json""")

code("""# ---- 6. benchmark: sequential, multiprocessing Pool(k), Spark local[k]; checks identical aggregates ----
ks = " ".join(map(str, KS))
!python src/bench.py --input {SHARDS} --sizes-label {LABEL} --repeats {REPEATS} --ks {ks} --out results/bench.jsonl 2>&1 | grep -vE "WARN|Picked up"
""")

code("""# ---- 7. partition experiment: Spark with all cores, different partition counts ----
K = KS[-1]
for P in (K, 4 * K, 16 * K):
    !python src/bench.py --input {SHARDS} --sizes-label {LABEL}_p{P} --repeats {REPEATS} --ks {K} --engines spark --partitions {P} --skip-raw --out results/bench.jsonl 2>&1 | grep -E "k="
""")

code("""# ---- summary tables ----
!python src/summarize.py results/bench.jsonl | tee results/summary_{LABEL}.md""")

code("""# ---- 8. pilot analysis + figures ----
!python src/analysis.py data/parquet/{LABEL}_k{KS[-1]} results/bench.jsonl results/
from IPython.display import Image, display
display(Image("results/fig_scaling.png")); display(Image("results/fig_time_pressure.png"))""")

md("""### Pilot checks (proposal, Progress Plan step 3) + storage sizes
If you ran cells 6–8 in this session, the Parquet already exists and the first
cell below skips the Spark run. In a new session you can skip cells 5–8 and
run from here: Spark only writes the Parquet once (~2–3 min).""")

code("""# ---- 10. make sure the Parquet exists (one Spark run, no benchmark) ----
PQ = f"data/parquet/{LABEL}_k{KS[-1]}"
if not os.path.exists(f"{PQ}/moves"):
    !python src/spark_pipeline.py --master local[{KS[-1]}] --input {SHARDS} --out {PQ} --skip-raw --label pilot_checks 2>&1 | grep -F "[spark]"
else:
    print("Parquet found:", PQ)""")

code("""# ---- 11. threshold / clock-bucket sensitivity, increment check, storage sizes ----
!python src/sensitivity.py {PQ} {SHARDS} data/raw/{FILE} results/""")

code("""# ---- 12. save results to Drive and download a zip ----
!du -sh data/parquet/{LABEL}_k{KS[-1]}
!mkdir -p "{DRIVE_DIR}/results_{LABEL}" && cp -r results/* "{DRIVE_DIR}/results_{LABEL}/"
!rm -rf results/tmp && cd /content/work && zip -qr results_{LABEL}.zip results
from google.colab import files
files.download(f"results_{LABEL}.zip")""")

nb.metadata["kernelspec"] = {"name": "python3", "display_name": "Python 3"}
nb.metadata["colab"] = {"provenance": []}
out = os.path.join(ROOT, "notebooks", "colab_1gb_pilot.ipynb")
nbf.write(nb, out)
print("wrote", out, len(C), "cells")
