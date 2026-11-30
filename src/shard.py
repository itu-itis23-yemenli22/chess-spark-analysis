"""Stream-decompress a Lichess .pgn.zst (or read a plain .pgn) and write
~SHARD_MB PGN shards that always end at a complete-game boundary.

Usage:
  python src/shard.py data/raw/lichess_db_standard_rated_2017-04.pgn.zst \
      data/shards/2017-04 --shard-mb 128 [--max-gb 5]

--max-gb produces reproducible prefix samples (1, 5, 10, 25 GB of
decompressed text) for the data-scaling experiment. A manifest.json with
byte and game counts is written; if it already exists the step is skipped
(resumable).
"""
import argparse
import io
import json
import os
import sys
import time


def open_text(path):
    if path.endswith(".zst"):
        import zstandard
        fh = open(path, "rb")
        reader = zstandard.ZstdDecompressor(max_window_size=2**31).stream_reader(fh)
        return io.TextIOWrapper(reader, encoding="utf-8", errors="replace")
    return open(path, "r", encoding="utf-8", errors="replace")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("src")
    ap.add_argument("out_dir")
    ap.add_argument("--shard-mb", type=float, default=128)
    ap.add_argument("--max-gb", type=float, default=None)
    a = ap.parse_args()

    os.makedirs(a.out_dir, exist_ok=True)
    manifest_path = os.path.join(a.out_dir, "manifest.json")
    if os.path.exists(manifest_path):
        print("manifest exists, skipping:", manifest_path)
        return

    limit = int(a.max_gb * 1024**3) if a.max_gb else None
    shard_bytes = int(a.shard_mb * 1024**2)
    t0 = time.time()
    idx, cur, cur_bytes, total_bytes, games_in_shard = 0, [], 0, 0, 0
    shards = []

    def flush():
        nonlocal idx, cur, cur_bytes, games_in_shard
        if not cur:
            return
        name = f"part-{idx:05d}.pgn"
        tmp = os.path.join(a.out_dir, name + ".tmp")
        with open(tmp, "w", encoding="utf-8") as f:
            f.writelines(cur)
        os.replace(tmp, os.path.join(a.out_dir, name))  # atomic -> resumable
        shards.append({"file": name, "bytes": cur_bytes, "games": games_in_shard})
        idx += 1
        cur, cur_bytes, games_in_shard = [], 0, 0

    stop = False
    with open_text(a.src) as f:
        for line in f:
            if line.startswith("[Event "):
                # game boundary: decide whether to cut the shard / stop here
                if limit is not None and total_bytes >= limit:
                    stop = True
                    break
                if cur_bytes >= shard_bytes:
                    flush()
                games_in_shard += 1
            b = len(line.encode("utf-8"))
            cur.append(line)
            cur_bytes += b
            total_bytes += b
    flush()

    manifest = {
        "source": os.path.basename(a.src),
        "decompressed_bytes": total_bytes,
        "games": sum(s["games"] for s in shards),
        "n_shards": len(shards),
        "shard_mb": a.shard_mb,
        "truncated_at_limit": stop,
        "seconds": round(time.time() - t0, 2),
        "shards": shards,
    }
    with open(manifest_path, "w") as f:
        json.dump(manifest, f, indent=1)
    print(json.dumps({k: v for k, v in manifest.items() if k != "shards"}, indent=1))


if __name__ == "__main__":
    sys.exit(main())
