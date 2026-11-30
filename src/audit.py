"""Data audit on shards: record counts, malformed records, clock/eval coverage.
  python src/audit.py data/shards/2017-04_1gb results/audit_1gb.json
"""
import glob
import json
import os
import sys
from collections import Counter

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from pgn_parse import parse_game, split_games  # noqa: E402

shard_dir, out = sys.argv[1], sys.argv[2]
c = Counter()
tc, bands = Counter(), Counter()
for p in sorted(glob.glob(os.path.join(shard_dir, "part-*.pgn"))):
    with open(p, encoding="utf-8", errors="replace") as f:
        for g in split_games(f.read()):
            c["raw_games"] += 1
            rec, moves = parse_game(g)
            if rec is None:
                c["malformed_no_result"] += 1
                continue
            c["parsed_games"] += 1
            c["missing_elo"] += rec["white_elo"] is None or rec["black_elo"] is None
            c["unknown_result"] += rec["white_score"] is None
            c["missing_eco"] += rec["eco"] in (None, "?")
            c["zero_moves"] += rec["n_plies"] == 0
            c["has_clock"] += rec["has_clock"]
            c["has_eval"] += rec["has_eval"]
            c["has_clock_and_eval"] += rec["has_clock"] and rec["has_eval"]
            c["plies_total"] += rec["n_plies"]
            c["eligible_moves"] += len(moves)
            c["error_moves"] += sum(m["is_error"] for m in moves)
            tc[rec["tc_class"]] += 1
            bands[rec["rating_band"]] += 1

n = max(c["parsed_games"], 1)
res = dict(c)
res["pct_has_clock"] = round(100 * c["has_clock"] / n, 2)
res["pct_has_eval"] = round(100 * c["has_eval"] / n, 2)
res["pct_clock_and_eval"] = round(100 * c["has_clock_and_eval"] / n, 2)
res["pct_error_among_eligible_moves"] = round(100 * c["error_moves"] / max(c["eligible_moves"], 1), 2)
res["tc_class_counts"] = dict(tc.most_common())
res["rating_band_counts"] = dict(sorted(bands.items(), key=lambda kv: str(kv[0])))
os.makedirs(os.path.dirname(out) or ".", exist_ok=True)
json.dump(res, open(out, "w"), indent=1)
print(json.dumps(res, indent=1))
