"""Generate a SYNTHETIC Lichess-format PGN for testing the pipeline only.

Games are random legal games played with python-chess, with Lichess-style
headers, [%clk] on every move and [%eval] on ~10% of games. Values are
random; never report analysis results from this file.
  python tests/make_synthetic_pgn.py out.pgn --games 20000
"""
import argparse
import random

import chess

OPENINGS = [("B01", "Scandinavian Defense"), ("C20", "King's Pawn Game"),
            ("A00", "Van't Kruijs Opening"), ("C50", "Italian Game"),
            ("B20", "Sicilian Defense"), ("D00", "Queen's Pawn Game"),
            ("C00", "French Defense"), ("A40", "Queen's Pawn")]
TCS = ["60+0", "180+0", "300+0", "300+3", "600+0", "900+15"]


def fmt_clk(s):
    s = max(0, int(s))
    return f"{s // 3600}:{(s % 3600) // 60:02d}:{s % 60:02d}"


def game(rng, i):
    tc = rng.choice(TCS)
    base, inc = map(int, tc.split("+"))
    w, b = rng.randint(900, 2500), rng.randint(900, 2500)
    eco, name = rng.choice(OPENINGS)
    with_eval = rng.random() < 0.10
    board = chess.Board()
    clocks = [float(base), float(base)]
    ev = 0.2
    toks = []
    n = rng.randint(10, 120)
    for ply in range(n):
        moves = list(board.legal_moves)
        if not moves:
            break
        mv = rng.choice(moves)
        san = board.san(mv)
        board.push(mv)
        side = ply % 2
        spent = rng.expovariate(1 / max(1.0, base / 40))
        clocks[side] = max(0.0, clocks[side] - spent) + inc
        low = clocks[side] / base < 0.1
        ev += rng.gauss(0, 0.3) + (rng.choice([-1, 1]) * 3 if rng.random() < (0.15 if low else 0.03) else 0)
        num = f"{ply // 2 + 1}." if side == 0 else f"{ply // 2 + 1}..."
        c = f"[%clk {fmt_clk(clocks[side])}]"
        if with_eval:
            c = f"[%eval {ev:.2f}] " + c
        toks.append(f"{num} {san} {{ {c} }}")
    res = rng.choice(["1-0", "0-1", "1/2-1/2"])
    hdr = {"Event": "Rated Blitz game", "Site": f"https://lichess.org/syn{i:08d}",
           "White": f"w{i}", "Black": f"b{i}", "Result": res,
           "UTCDate": "2017.04.%02d" % rng.randint(1, 30), "UTCTime": "12:00:00",
           "WhiteElo": str(w), "BlackElo": str(b), "ECO": eco, "Opening": name,
           "TimeControl": tc, "Termination": "Normal"}
    h = "\n".join(f'[{k} "{v}"]' for k, v in hdr.items())
    return f"{h}\n\n{' '.join(toks)} {res}\n\n"


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("out")
    ap.add_argument("--games", type=int, default=20000)
    ap.add_argument("--seed", type=int, default=42)
    a = ap.parse_args()
    rng = random.Random(a.seed)
    with open(a.out, "w") as f:
        for i in range(a.games):
            f.write(game(rng, i))
