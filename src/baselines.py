"""Sequential and multiprocessing baselines.

Both read the same shards and use the same parsing/aggregation code as Spark
(src/pgn_parse.py). Only the execution model differs:
  * sequential : one Python process, shards processed one by one
  * multiproc  : multiprocessing.Pool(k), one shard per task, partial
                 aggregates merged in the parent (map-reduce by hand)
"""
import glob
import os
from multiprocessing import Pool

from pgn_parse import aggregate, merge, parse_text


def list_shards(shard_dir):
    files = sorted(glob.glob(os.path.join(shard_dir, "part-*.pgn")))
    if not files:
        raise SystemExit(f"no shards in {shard_dir}")
    return files


def _process_shard(path):
    with open(path, "r", encoding="utf-8", errors="replace") as f:
        games, moves = parse_text(f.read())
    acc = aggregate(games, moves)
    return acc, len(games), len(moves)


def run_sequential(shard_dir):
    acc, n_g, n_m = {"open": {}, "time": {}}, 0, 0
    for p in list_shards(shard_dir):
        a, g, m = _process_shard(p)
        merge(acc, a)
        n_g += g
        n_m += m
    return acc, n_g, n_m


def run_multiprocessing(shard_dir, k):
    acc, n_g, n_m = {"open": {}, "time": {}}, 0, 0
    with Pool(processes=k) as pool:
        for a, g, m in pool.imap_unordered(_process_shard, list_shards(shard_dir)):
            merge(acc, a)
            n_g += g
            n_m += m
    return acc, n_g, n_m
