# Scalable Analysis of Chess Openings and Time-Pressure Errors (YZV411E, Team SaboPasha)

PGN shards → game- and move-level Parquet → opening-outcome and time-pressure
analyses, executed with three engines that share **the same parsing code**
(`src/pgn_parse.py`):

| engine | file | execution model |
|---|---|---|
| sequential Python | `src/baselines.py` | one process, shard by shard |
| Python multiprocessing | `src/baselines.py` | `Pool(k)`, one shard per task, merge in parent |
| Apache Spark | `src/spark_pipeline.py` | `local[k]` on one machine, or a multi-node cluster (Dataproc) |

## 1. Data (direct links)

* Dataset page and format documentation: https://database.lichess.org/
* File used: https://database.lichess.org/standard/lichess_db_standard_rated_2017-04.pgn.zst
  (CC0, ~3.48 GB compressed, 11,348,506 games, ~25 GB decompressed)
* SHA-256 checksums: https://database.lichess.org/standard/sha256sums.txt
* PGN parsing reference: https://python-chess.readthedocs.io/en/latest/pgn.html

```bash
pip install -r requirements.txt        # needs Java 17 for Spark
bash scripts/download_data.sh 2017-04  # download, verify checksum, build 1/5/10 GB + full shards
```

On Windows run the same commands in WSL or Git Bash, or call the Python steps directly:
```bash
python src/shard.py data/raw/lichess_db_standard_rated_2017-04.pgn.zst data/shards/2017-04_1gb --shard-mb 128 --max-gb 1
```

## 2. Single-machine experiments

**Easiest: Google Colab.** Open `notebooks/colab_1gb_pilot.ipynb` in Colab and
run all cells. It installs Spark, downloads and verifies the data (and caches
it in Google Drive), builds shards, runs the audit, all benchmarks and the
pilot analysis. Change `SAMPLE_GB` for the 5/10/25 GB runs.

**Command line:**

```bash
python src/bench.py --input data/shards/2017-04_1gb --sizes-label 1gb --repeats 3 --ks 1 2 4 8
python src/summarize.py results/bench.jsonl
```
`bench.py` runs every engine as a separate process, samples the peak RSS of the
whole process tree (Python + JVM + Python workers), repeats each configuration
and checks that **all engines give identical aggregates**.

## 3. Multi-node experiments (Google Cloud Dataproc)

```bash
export PROJECT=<gcp-project> REGION=europe-west1 BUCKET=<bucket>
bash scripts/dataproc_experiments.sh upload
for W in 2 4 8; do bash scripts/dataproc_experiments.sh run $W n2-standard-4 5gb; done
bash scripts/dataproc_experiments.sh run 4 n2-highmem-4 5gb    # machine-type comparison
bash scripts/dataproc_experiments.sh fetch
```
Each run creates the cluster, runs the pipeline 3×, and deletes the cluster.
Per step the pipeline records wall time, shuffle read/write bytes, spill,
number of tasks/partitions, executor peak memory, and compares queries on
raw PGN vs Parquet and with vs without `cache()`.

## 4. Results so far

`results/results_1gb/`: 1 GB pilot (505,671 games) on Colab Pro, 8 vCPU AMD EPYC 7B12, 51 GB RAM:
machine info, shard manifest, data audit, raw benchmark log (`bench.jsonl`),
summary tables (`summary_1gb.md`), pilot analysis CSVs and figures, and the pilot checks
(`pilot_checks.json`, `sensitivity_*.csv`: 150/200/300 cp thresholds, finer clock buckets,
increment validation, Parquet storage size).
`results/synthetic_test/`: pipeline test on synthetic data (not real results).

## 5. Testing without the real data

`tests/make_synthetic_pgn.py` generates random legal games in Lichess format
(with `[%clk]` and `[%eval]` annotations) to test the pipeline. Its analysis
outputs are meaningless; use it only to check correctness and overheads.

## Definitions (from the proposal)
* Speed class from `TimeControl` (estimated duration = base + 40 × increment).
* Clock before a move = mover's previous `[%clk]` (initial time for the first move).
* Error = loss ≥ 200 cp between adjacent evaluations from the mover's
  perspective; mate scores and moves without annotations are excluded; |eval| clamped to 10 pawns.
