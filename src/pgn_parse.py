"""Shared, dependency-light PGN parsing logic.

The SAME functions are used by the sequential baseline, the multiprocessing
baseline and the Spark pipeline, so runtime differences come from the
execution engine and not from different parsing code.

We parse Lichess PGN with regular expressions instead of fully replaying
moves with python-chess: we only need headers, clock and eval annotations,
and regex parsing is ~20x faster. python-chess is used in tests to validate
the parser on a sample.
"""
import re

HEADER_RE = re.compile(r'^\[(\w+) "(.*)"\]\s*$')
# one comment block after a move, e.g. { [%eval 0.17] [%clk 0:03:00] }
CLK_RE = re.compile(r"\[%clk (\d+):(\d+):(\d+(?:\.\d+)?)\]")
EVAL_RE = re.compile(r"\[%eval ([^\]\s]+)\]")
COMMENT_RE = re.compile(r"\{([^}]*)\}")

EVAL_CLAMP_CP = 1000          # clamp |eval| to 10 pawns
ERROR_THRESHOLD_CP = 200      # provisional "large error" definition


def split_games(text):
    """Split raw PGN text into per-game strings at '[Event ' boundaries."""
    games, cur = [], []
    for line in text.splitlines():
        if line.startswith("[Event ") and cur:
            games.append("\n".join(cur))
            cur = []
        cur.append(line)
    if cur and any(l.strip() for l in cur):
        games.append("\n".join(cur))
    return games


def _int(x, default=None):
    try:
        return int(x)
    except (TypeError, ValueError):
        return default


def tc_class(time_control):
    """Lichess speed class from 'base+inc' (estimated duration = base + 40*inc)."""
    if not time_control or time_control == "-":
        return "correspondence", None, None
    try:
        base, inc = time_control.split("+")
        base, inc = int(base), int(inc)
    except ValueError:
        return "unknown", None, None
    est = base + 40 * inc
    if est < 30:
        c = "ultrabullet"
    elif est < 180:
        c = "bullet"
    elif est < 480:
        c = "blitz"
    elif est < 1500:
        c = "rapid"
    else:
        c = "classical"
    return c, base, inc


def rating_band(elo, width=200):
    if elo is None:
        return None
    lo = (elo // width) * width
    return f"{lo}-{lo + width - 1}"


def diff_band(d):
    """Opponent-rating difference (white minus black) bucket."""
    if d is None:
        return None
    if d <= -200:
        return "<=-200"
    if d < -50:
        return "-199..-51"
    if d <= 50:
        return "-50..50"
    if d < 200:
        return "51..199"
    return ">=200"


def _eval_cp(tok):
    """'0.17' -> 17 ; '#-3' -> None (mate scores excluded)."""
    if tok.startswith("#"):
        return None
    try:
        v = int(round(float(tok) * 100))
    except ValueError:
        return None
    return max(-EVAL_CLAMP_CP, min(EVAL_CLAMP_CP, v))


def stage_of(ply):
    if ply <= 20:
        return "opening"
    if ply <= 60:
        return "middlegame"
    return "endgame"


def time_bucket(frac):
    """Remaining-time fraction of the initial clock, before the move."""
    if frac is None:
        return None
    if frac < 0.05:
        return "<5%"
    if frac < 0.10:
        return "5-10%"
    if frac < 0.25:
        return "10-25%"
    if frac < 0.50:
        return "25-50%"
    return ">=50%"


def parse_game(game_text):
    """Return (game_record_dict, [move_record_dict, ...]) or (None, [])."""
    headers, moves_lines = {}, []
    for line in game_text.splitlines():
        m = HEADER_RE.match(line)
        if m:
            headers[m.group(1)] = m.group(2)
        elif line.strip():
            moves_lines.append(line)
    if "Result" not in headers:
        return None, []
    movetext = " ".join(moves_lines)

    welo, belo = _int(headers.get("WhiteElo")), _int(headers.get("BlackElo"))
    cls, base, inc = tc_class(headers.get("TimeControl"))
    res = headers.get("Result")
    score = {"1-0": 1.0, "0-1": 0.0, "1/2-1/2": 0.5}.get(res)
    date = headers.get("UTCDate", "????.??.??")
    avg = (welo + belo) // 2 if welo is not None and belo is not None else None
    d = welo - belo if welo is not None and belo is not None else None

    comments = COMMENT_RE.findall(movetext)
    clocks, evals = [], []
    for c in comments:
        cm = CLK_RE.search(c)
        clocks.append(int(cm.group(1)) * 3600 + int(cm.group(2)) * 60 + float(cm.group(3)) if cm else None)
        em = EVAL_RE.search(c)
        evals.append(_eval_cp(em.group(1)) if em else None)

    has_clk = any(x is not None for x in clocks)
    has_eval = any(x is not None for x in evals)

    game = {
        "site": headers.get("Site"),
        "event": headers.get("Event"),
        "month": date[:7].replace(".", "-"),
        "result": res,
        "white_score": score,
        "white_elo": welo,
        "black_elo": belo,
        "rating_band": rating_band(avg),
        "elo_diff_band": diff_band(d),
        "eco": headers.get("ECO"),
        "opening": headers.get("Opening"),
        "time_control": headers.get("TimeControl"),
        "tc_class": cls,
        "termination": headers.get("Termination"),
        "n_plies": len(comments),
        "has_clock": has_clk,
        "has_eval": has_eval,
    }

    moves = []
    # Move-level records only where both clock and eval exist (eligible moves).
    if has_clk and has_eval and base:
        last_clock = {0: float(base), 1: float(base)}  # clock before first move = base
        for i, (clk, ev) in enumerate(zip(clocks, evals)):
            ply = i + 1
            side = i % 2  # 0 = white, 1 = black
            before_clock = last_clock[side]
            if clk is not None:
                last_clock[side] = clk
            prev_ev = evals[i - 1] if i > 0 else None
            if clk is None or ev is None or prev_ev is None:
                continue
            loss = (prev_ev - ev) if side == 0 else (ev - prev_ev)
            frac = before_clock / base if base else None
            mover_elo = welo if side == 0 else belo
            moves.append({
                "site": game["site"],
                "month": game["month"],
                "ply": ply,
                "mover": "white" if side == 0 else "black",
                "rating_band": rating_band(mover_elo),
                "tc_class": cls,
                "stage": stage_of(ply),
                "clock_before_s": before_clock,
                "time_frac": frac,
                "time_bucket": time_bucket(frac),
                "cp_loss": loss,
                "is_error": loss >= ERROR_THRESHOLD_CP,
            })
    return game, moves


def parse_text(text):
    """Parse a chunk (shard) of PGN text -> (games, moves)."""
    games, moves = [], []
    for g in split_games(text):
        rec, mv = parse_game(g)
        if rec is not None:
            games.append(rec)
            moves.extend(mv)
    return games, moves


# ---------- pure-Python aggregation used by both baselines ----------

def opening_key(g):
    return (g["eco"], g["rating_band"], g["tc_class"], g["elo_diff_band"])


def time_key(m):
    return (m["time_bucket"], m["rating_band"], m["tc_class"], m["stage"])


def aggregate(games, moves, acc=None):
    """Accumulate opening outcome and time-pressure counts into dicts."""
    if acc is None:
        acc = {"open": {}, "time": {}}
    op = acc["open"]
    for g in games:
        if g["white_score"] is None:
            continue
        k = opening_key(g)
        n, w, dr = op.get(k, (0, 0, 0))
        op[k] = (n + 1, w + (g["white_score"] == 1.0), dr + (g["white_score"] == 0.5))
    tp = acc["time"]
    for m in moves:
        k = time_key(m)
        n, e, s = tp.get(k, (0, 0, 0.0))
        tp[k] = (n + 1, e + m["is_error"], s + m["cp_loss"])
    return acc


def merge(a, b):
    for name in ("open", "time"):
        for k, v in b[name].items():
            if k in a[name]:
                a[name][k] = tuple(x + y for x, y in zip(a[name][k], v))
            else:
                a[name][k] = v
    return a
