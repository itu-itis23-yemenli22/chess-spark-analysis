"""PySpark pipeline: PGN shards -> Parquet -> analyses, with per-step metrics.

Runs unchanged in local mode (local[k]) and on a cluster (Dataproc/YARN or
standalone); only the master URL and input/output paths change, e.g.

  local  : python src/spark_pipeline.py --master local[4] \
             --input data/shards/s1 --out data/parquet/s1
  cluster: gcloud dataproc jobs submit pyspark src/spark_pipeline.py \
             --py-files src/pgn_parse.py -- \
             --input gs://BUCKET/shards/s5 --out gs://BUCKET/parquet/s5

Per step (ingest, queries, raw-vs-parquet, cache on/off) it records wall
time and, from the Spark REST API, shuffle read/write bytes, spill, number
of tasks/partitions and executor peak memory.
"""
import argparse
import json
import os
import sys
import time
import urllib.request

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from pyspark import StorageLevel  # noqa: E402
from pyspark.sql import SparkSession, functions as F  # noqa: E402
from pyspark.sql.types import (BooleanType, DoubleType, IntegerType,  # noqa: E402
                               StringType, StructField, StructType)

import pgn_parse  # noqa: E402

GAME_SCHEMA = StructType([
    StructField("site", StringType()), StructField("event", StringType()),
    StructField("month", StringType()), StructField("result", StringType()),
    StructField("white_score", DoubleType()), StructField("white_elo", IntegerType()),
    StructField("black_elo", IntegerType()), StructField("rating_band", StringType()),
    StructField("elo_diff_band", StringType()), StructField("eco", StringType()),
    StructField("opening", StringType()), StructField("time_control", StringType()),
    StructField("tc_class", StringType()), StructField("termination", StringType()),
    StructField("n_plies", IntegerType()), StructField("has_clock", BooleanType()),
    StructField("has_eval", BooleanType()),
])
MOVE_SCHEMA = StructType([
    StructField("site", StringType()), StructField("month", StringType()),
    StructField("ply", IntegerType()), StructField("mover", StringType()),
    StructField("rating_band", StringType()), StructField("tc_class", StringType()),
    StructField("stage", StringType()), StructField("clock_before_s", DoubleType()),
    StructField("time_frac", DoubleType()), StructField("time_bucket", StringType()),
    StructField("cp_loss", IntegerType()), StructField("is_error", BooleanType()),
])
G_COLS = [f.name for f in GAME_SCHEMA.fields]
M_COLS = [f.name for f in MOVE_SCHEMA.fields]


# ------------------------------------------------------------------ metrics
class Metrics:
    """Collects Spark REST metrics for the jobs run under a job group."""

    def __init__(self, spark):
        self.sc = spark.sparkContext
        self.base = f"{self.sc.uiWebUrl}/api/v1/applications/{self.sc.applicationId}"
        self.steps = []

    def _get(self, path):
        try:
            # bypass any HTTP proxy for the local Spark UI
            opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
            with opener.open(self.base + path, timeout=10) as r:
                return json.loads(r.read())
        except Exception as e:  # UI may be disabled on some clusters
            return {"error": str(e)}

    def run(self, name, fn):
        self.sc.setJobGroup(name, name)
        t0 = time.time()
        out = fn()
        wall = time.time() - t0
        time.sleep(1.5)  # let the listener bus publish stage metrics
        jobs = self._get("/jobs")
        stage_ids = set()
        if isinstance(jobs, list):
            for j in jobs:
                if j.get("jobGroup") == name:
                    stage_ids.update(j.get("stageIds", []))
        agg = dict(shuffle_read_bytes=0, shuffle_write_bytes=0, input_bytes=0,
                   output_bytes=0, mem_spill_bytes=0, disk_spill_bytes=0,
                   tasks=0, executor_run_ms=0, max_partitions_in_stage=0)
        stages = self._get("/stages?status=complete")
        if isinstance(stages, list):
            for s in stages:
                if s["stageId"] in stage_ids:
                    agg["shuffle_read_bytes"] += s.get("shuffleReadBytes", 0)
                    agg["shuffle_write_bytes"] += s.get("shuffleWriteBytes", 0)
                    agg["input_bytes"] += s.get("inputBytes", 0)
                    agg["output_bytes"] += s.get("outputBytes", 0)
                    agg["mem_spill_bytes"] += s.get("memoryBytesSpilled", 0)
                    agg["disk_spill_bytes"] += s.get("diskBytesSpilled", 0)
                    agg["tasks"] += s.get("numTasks", 0)
                    agg["executor_run_ms"] += s.get("executorRunTime", 0)
                    agg["max_partitions_in_stage"] = max(agg["max_partitions_in_stage"],
                                                         s.get("numTasks", 0))
        self.steps.append({"step": name, "wall_s": round(wall, 3), **agg})
        print(f"[spark] {name}: {wall:.2f}s  shuffleW={agg['shuffle_write_bytes']/1e6:.1f}MB "
              f"tasks={agg['tasks']}", flush=True)
        return out

    def executor_peaks(self):
        ex = self._get("/allexecutors")
        res = []
        if isinstance(ex, list):
            for e in ex:
                pm = e.get("peakMemoryMetrics") or {}
                res.append({"id": e["id"], "cores": e.get("totalCores"),
                            "max_memory": e.get("maxMemory"),
                            "peak_jvm_heap": pm.get("JVMHeapMemory"),
                            "peak_python_rss": pm.get("ProcessTreePythonRSSMemory"),
                            "peak_jvm_rss": pm.get("ProcessTreeJVMRSSMemory")})
        return res


# ------------------------------------------------------------------ steps
def parse_rdd(sc, input_path, min_partitions):
    files = sc.wholeTextFiles(os.path.join(input_path, "part-*.pgn"), minPartitions=min_partitions)
    return files.map(lambda kv: pgn_parse.parse_text(kv[1]))


def to_dfs(spark, parsed):
    games = parsed.flatMap(lambda t: [tuple(g[c] for c in G_COLS) for g in t[0]])
    moves = parsed.flatMap(lambda t: [tuple(m[c] for c in M_COLS) for m in t[1]])
    return (spark.createDataFrame(games, GAME_SCHEMA),
            spark.createDataFrame(moves, MOVE_SCHEMA))


def q_openings(games):
    return (games.where(F.col("white_score").isNotNull())
            .groupBy("eco", "rating_band", "tc_class", "elo_diff_band")
            .agg(F.count("*").alias("n"),
                 F.sum((F.col("white_score") == 1.0).cast("int")).alias("white_wins"),
                 F.sum((F.col("white_score") == 0.5).cast("int")).alias("draws")))


def q_time_pressure(moves):
    return (moves.groupBy("time_bucket", "rating_band", "tc_class", "stage")
            .agg(F.count("*").alias("n"),
                 F.sum(F.col("is_error").cast("int")).alias("errors"),
                 F.sum("cp_loss").alias("cp_loss_sum")))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--master", default=None, help="e.g. local[4]; omit on a cluster")
    ap.add_argument("--input", required=True, help="directory with part-*.pgn shards")
    ap.add_argument("--out", required=True, help="output directory for Parquet")
    ap.add_argument("--results", default=None, help="write metrics JSON here")
    ap.add_argument("--partitions", type=int, default=None,
                    help="spark.sql.shuffle.partitions and min input partitions")
    ap.add_argument("--label", default="")
    ap.add_argument("--driver-memory", default="3g")
    ap.add_argument("--skip-raw", action="store_true", help="skip raw-PGN repeated query")
    a = ap.parse_args()

    b = SparkSession.builder.appName(f"chess-{a.label}")
    if a.master:
        b = b.master(a.master).config("spark.driver.memory", a.driver_memory)
    b = (b.config("spark.ui.showConsoleProgress", "false")
         .config("spark.executor.processTreeMetrics.enabled", "true"))
    if a.partitions:
        b = b.config("spark.sql.shuffle.partitions", a.partitions)
    spark = b.getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    sc = spark.sparkContext
    sc.addPyFile(pgn_parse.__file__)
    M = Metrics(spark)
    # input partitions: wholeTextFiles packs shards into splits; ask for at
    # least 2 tasks per core so every core stays busy
    min_parts = a.partitions or 2 * sc.defaultParallelism
    t_all = time.time()

    # 1) ingest: parse shards once, write game- and move-level Parquet
    def ingest():
        parsed = parse_rdd(sc, a.input, min_parts).persist(StorageLevel.MEMORY_AND_DISK)
        games, moves = to_dfs(spark, parsed)
        games.write.mode("overwrite").partitionBy("month").parquet(os.path.join(a.out, "games"))
        moves.write.mode("overwrite").partitionBy("month").parquet(os.path.join(a.out, "moves"))
        parsed.unpersist()
    M.run("ingest_to_parquet", ingest)

    games = spark.read.parquet(os.path.join(a.out, "games"))
    moves = spark.read.parquet(os.path.join(a.out, "moves"))
    counts = M.run("count", lambda: (games.count(), moves.count()))

    # 2) analyses on Parquet, no cache (run twice: cold/warm OS cache)
    for i in (1, 2):
        M.run(f"q_openings_parquet_nocache_{i}", lambda: q_openings(games).collect())
        M.run(f"q_time_parquet_nocache_{i}", lambda: q_time_pressure(moves).collect())

    # 3) same analyses with DataFrame cache
    games_c, moves_c = games.cache(), moves.cache()
    M.run("cache_materialize", lambda: (games_c.count(), moves_c.count()))
    for i in (1, 2):
        M.run(f"q_openings_parquet_cache_{i}", lambda: q_openings(games_c).collect())
        M.run(f"q_time_parquet_cache_{i}", lambda: q_time_pressure(moves_c).collect())
    op_rows = q_openings(games_c).collect()
    tp_rows = q_time_pressure(moves_c).collect()
    games_c.unpersist()
    moves_c.unpersist()

    # 4) repeated query directly on raw PGN (re-parse every time)
    if not a.skip_raw:
        def raw_query():
            g, _ = to_dfs(spark, parse_rdd(sc, a.input, min_parts))
            return q_openings(g).collect()
        M.run("q_openings_raw_pgn", raw_query)

    total = time.time() - t_all
    result = {
        "engine": "spark", "label": a.label, "master": sc.master,
        "default_parallelism": sc.defaultParallelism,
        "shuffle_partitions": spark.conf.get("spark.sql.shuffle.partitions"),
        "games": counts[0], "moves": counts[1], "total_s": round(total, 2),
        "steps": M.steps, "executors": M.executor_peaks(),
        "agg_openings": [list(r) for r in op_rows],
        "agg_time": [list(r) for r in tp_rows],
    }
    if a.results:
        if a.results.startswith("gs://"):
            spark.sparkContext.parallelize([json.dumps(result)], 1).saveAsTextFile(a.results)
        else:
            with open(a.results, "w") as f:
                json.dump(result, f)
    print(f"[spark] total {total:.1f}s games={counts[0]} moves={counts[1]}")
    spark.stop()


if __name__ == "__main__":
    main()
