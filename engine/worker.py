# engine/worker.py

import asyncio
import re
import secrets

import httpx

HTTP_TIMEOUT_S = 20
WORKER_POLL_S = 10
MAX_MATCH_TIME = 85
MIN_ARB_ROI = 5.0

_SEPARATOR = "-" * 70

BETKING_DETAIL_URL = (
    "https://m.betking.com/en-ng/sports/live/{event_id}"
    "?_data=routes%2F%28%24locale%29.sports.live.%24matchId"
)
BET9JA_DETAIL_URL = (
    "https://sports.bet9ja.com/mobile/feapi/PalimpsestLiveAjax/GetLiveEventV2"
    "?EVENTID={event_id}&ISMKT=1&v_cache_version=1.333.0.253"
)

_BASE_HEADERS = {
    "User-Agent": "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 "
                  "(KHTML, like Gecko) Chrome/158.0.0.0 Safari/537.36",
    "Sec-Ch-Ua-Platform": '"Linux"',
    "Sec-Ch-Ua": '"Chromium";v="158", "Not.A/Brand";v="24", "Brave";v="158"',
    "Sec-Ch-Ua-Mobile": "?0",
    "Sec-Gpc": "1",
    "Sec-Fetch-Site": "same-origin",
    "Sec-Fetch-Mode": "cors",
    "Sec-Fetch-Dest": "empty",
    "Priority": "u=1, i",
}

BETKING_HEADERS = {
    **_BASE_HEADERS,
    "Accept": "*/*",
    "Accept-Language": "en-US,en;q=0.6",
}

BET9JA_HEADERS = {
    **_BASE_HEADERS,
    "Accept": "application/json, text/plain, */*",
    "Accept-Language": "en-US,en;q=0.9",
}

# --------------------------------------------------------------------------
# Market registry
#
# Market keys used internally:
#   1x2, dc, next_goal, attw, btts, dnb, x2gg, cs_home, cs_away
#   ou@<line>, tt_home@<line>, tt_away@<line>      (multi-line markets)
#
# "cover" = how many of the outcomes win for every final result.
#   1 for normal markets (outcomes are a partition),
#   2 for Double Chance (each result wins exactly 2 of the 3 bets).
#   Arb exists when  sum(1/odd) < cover,  ROI = cover/sum(1/odd) - 1.
# --------------------------------------------------------------------------
_LBL_1X2 = {"1": "H", "X": "X", "2": "A"}
_LBL_OU = {"O": "OVER", "U": "UNDER"}
_LBL_YN = {"Y": "YES", "N": "NO"}

MARKETS = {
    "1x2": {
        "title": "1X2",
        "keys": ("1", "X", "2"),
        "labels": _LBL_1X2,
    },
    "dc": {
        "title": "DOUBLE CHANCE",
        "keys": ("1X", "12", "X2"),
        "labels": {"1X": "1X", "12": "12", "X2": "X2"},
        "cover": 2,
    },
    "next_goal": {
        "title": "NEXT GOAL",
        "keys": ("1", "X", "2"),
        "labels": {"1": "H", "X": "NG", "2": "A"},  # X = no more goals
    },
    "attw": {
        "title": "ANY TEAM TO WIN",
        "keys": ("Y", "N"),
        "labels": _LBL_YN,
    },
    "btts": {
        "title": "GG/NG (BTTS)",
        "keys": ("Y", "N"),
        "labels": {"Y": "GG", "N": "NG"},
    },
    "dnb": {
        "title": "DRAW NO BET (draw = stakes back)",
        "keys": ("1", "2"),
        "labels": {"1": "H", "2": "A"},
    },
    "ou": {
        "title": "OVER/UNDER {line}",
        "keys": ("O", "U"),
        "labels": _LBL_OU,
    },
    "tt_home": {
        "title": "HOME TEAM TOTAL {line}",
        "keys": ("O", "U"),
        "labels": _LBL_OU,
    },
    "tt_away": {
        "title": "AWAY TEAM TOTAL {line}",
        "keys": ("O", "U"),
        "labels": _LBL_OU,
    },
    "cs_home": {
        "title": "HOME CLEAN SHEET",
        "keys": ("Y", "N"),
        "labels": _LBL_YN,
    },
    "cs_away": {
        "title": "AWAY CLEAN SHEET",
        "keys": ("Y", "N"),
        "labels": _LBL_YN,
    },
    "x2gg": {
        "title": "1X2 + GG/NG",
        "keys": ("1Y", "1N", "XY", "XN", "2Y", "2N"),
        "labels": {"1Y": "H&GG", "1N": "H&NG", "XY": "X&GG",
                   "XN": "X&NG", "2Y": "A&GG", "2N": "A&NG"},
    },
}

# Order in which same-market checks are reported.
MARKET_ORDER = ("1x2", "dc", "next_goal", "attw", "btts", "dnb", "ou",
                "tt_home", "tt_away", "cs_home", "cs_away", "x2gg")

# Double chance leg + the single 1X2 outcome that covers the rest.
#   1X  <->  2 (away)      12  <->  X (draw)      X2  <->  1 (home)
DC_VS_1X2_PAIRS = (("1X", "2"), ("12", "X"), ("X2", "1"))


def _split_key(key):
    base, _, line = key.partition("@")
    return base, (line or None)


def _spec(key):
    base, _ = _split_key(key)
    return MARKETS[base]


def _title(key):
    _, line = _split_key(key)
    return _spec(key)["title"].format(line=line or "").strip()


def _traceparent():
    return f"00-{secrets.token_hex(16)}-{secrets.token_hex(8)}-00"


async def _get_json(url, headers):
    async with httpx.AsyncClient(
        timeout=HTTP_TIMEOUT_S, follow_redirects=True
    ) as c:
        r = await c.get(url, headers=headers)
        r.raise_for_status()
        return r.json()


async def fetch_betking_event(event_id, cookie=""):
    url = BETKING_DETAIL_URL.format(event_id=event_id)
    headers = dict(BETKING_HEADERS)
    headers["Traceparent"] = _traceparent()
    headers["Referer"] = "https://m.betking.com/en-ng/sports/live/football/1"
    if cookie:
        headers["Cookie"] = cookie
    return await _get_json(url, headers)


async def fetch_bet9ja_event(event_id, cookie=""):
    url = BET9JA_DETAIL_URL.format(event_id=event_id)
    headers = dict(BET9JA_HEADERS)
    headers["Referer"] = "https://sports.bet9ja.com/mobile/liveBetting"
    if cookie:
        headers["Cookie"] = cookie
    return await _get_json(url, headers)


def _float_or_none(v):
    try:
        f = float(v)
    except (TypeError, ValueError):
        return None
    return f if f > 1.0 else None


def _half_line(v):
    """Return the line as a string if it is an x.5 line (no push), else None.
    Whole and quarter lines can refund/half-win, which breaks simple arb maths."""
    try:
        f = float(v)
    except (TypeError, ValueError):
        return None
    if f < 0 or (f * 2) % 2 != 1:
        return None
    return f"{f:g}"


# --------------------------------------------------------------------------
# BetKing
# --------------------------------------------------------------------------
def _bk_price(s):
    return _float_or_none((s.get("odd") or {}).get("value") or s.get("price"))


def _bk_extract_named(selections, name_map):
    """name_map: {betking selection name: internal outcome key}.
    Returns a complete {key: odd} dict or None."""
    odds = {}
    for s in selections:
        if not isinstance(s, dict) or s.get("status") != "VALID":
            continue
        key = name_map.get(s.get("name"))
        val = _bk_price(s)
        if key and val:
            odds[key] = val
    return odds if len(odds) == len(set(name_map.values())) else None


_BK_3WAY = {"1": "1", "X": "X", "2": "2"}
_BK_2WAY_DNB = {"1": "1", "2": "2"}
_BK_DC = {"1X": "1X", "12": "12", "X2": "X2"}
_BK_YN = {"Yes": "Y", "No": "N"}
_BK_OU = {"Over": "O", "Under": "U"}
_BK_X2GG = {"1 & GG": "1Y", "1 & NG": "1N", "X & GG": "XY",
            "X & NG": "XN", "2 & GG": "2Y", "2 & NG": "2N"}


def extract_betking_score(data):
    """Return (home_goals, away_goals) or None."""
    if not isinstance(data, dict):
        return None
    d = data.get("liveEventDetail") or {}
    h, a = d.get("homeScore"), d.get("awayScore")
    if isinstance(h, int) and isinstance(a, int):
        return h, a
    s = d.get("score")  # e.g. "0:0"
    if isinstance(s, str) and ":" in s:
        try:
            h, a = s.split(":")[:2]
            return int(h), int(a)
        except ValueError:
            return None
    return None


def extract_betking_markets(data):
    """Return {market_key: {outcome: odd}}."""
    if not isinstance(data, dict):
        return {}

    score = extract_betking_score(data)
    next_goal_nr = str(sum(score) + 1) if score else None

    out = {}

    def put(key, odds):
        if odds and key not in out:
            out[key] = odds

    for m in data.get("markets") or []:
        if not isinstance(m, dict):
            continue
        mtype = m.get("marketTypeId")
        special = m.get("specialValue")
        mname = (m.get("name") or "").lower()
        sel = m.get("selections") or []
        line = _half_line(m.get("lineValue") if m.get("lineValue") is not None
                          else special)

        if mtype == 110 or mname == "1x2":
            put("1x2", _bk_extract_named(sel, _BK_3WAY))
        elif mtype == 146:                       # Double chance
            put("dc", _bk_extract_named(sel, _BK_DC))
        elif mtype == 195:                       # "{goalnr} goal"
            if next_goal_nr is not None and str(special) == next_goal_nr:
                put("next_goal", _bk_extract_named(sel, _BK_3WAY))
        elif mtype == 10383:                     # Any team to win
            put("attw", _bk_extract_named(sel, _BK_YN))
        elif mtype == 302:                       # Both teams to score
            put("btts", _bk_extract_named(sel, _BK_YN))
        elif mtype == 147:                       # Draw no bet
            put("dnb", _bk_extract_named(sel, _BK_2WAY_DNB))
        elif mtype == 160 and line:              # Total goals over/under
            put(f"ou@{line}", _bk_extract_named(sel, _BK_OU))
        elif mtype == 10283 and line:            # Home team total
            put(f"tt_home@{line}", _bk_extract_named(sel, _BK_OU))
        elif mtype == 10284 and line:            # Away team total
            put(f"tt_away@{line}", _bk_extract_named(sel, _BK_OU))
        elif mtype == 10287:                     # Home clean sheet
            put("cs_home", _bk_extract_named(sel, _BK_YN))
        elif mtype == 10288:                     # Away clean sheet
            put("cs_away", _bk_extract_named(sel, _BK_YN))
        elif mtype == 9885:                      # 1X2 & both teams to score
            put("x2gg", _bk_extract_named(sel, _BK_X2GG))

    return out


def extract_betking_match_time(data):
    if not isinstance(data, dict):
        return None
    mt = (data.get("liveEventDetail") or {}).get("matchTime")
    return mt if isinstance(mt, (int, float)) else None


# --------------------------------------------------------------------------
# Bet9ja
# --------------------------------------------------------------------------
def extract_bet9ja_score(data):
    """Return (home_goals, away_goals) or None. Source string looks like '0-0'."""
    if not isinstance(data, dict):
        return None
    r = ((data.get("D") or {}).get("A") or {}).get("R") or {}
    s = r.get("S")
    if not isinstance(s, str) or "-" not in s:
        return None
    try:
        h, a = s.split("-")[:2]
        return int(h), int(a)
    except ValueError:
        return None


def _b9_find(o, key):
    entry = o.get(key)
    if isinstance(entry, dict):
        return _float_or_none(entry.get("v"))
    return None


def _b9_collect(o, prefix, mapping):
    """mapping: {bet9ja suffix: internal outcome key}."""
    odds = {}
    for suf, k in mapping.items():
        v = _b9_find(o, f"{prefix}_{suf}")
        if v:
            odds[k] = v
    return odds if len(odds) == len(mapping) else None


_B9_3WAY = {"1": "1", "X": "X", "2": "2"}
_B9_DC = {"1X": "1X", "12": "12", "X2": "X2"}
_B9_YN = {"Y": "Y", "N": "N"}
_B9_DNB = {"1": "1", "2": "2"}
_B9_CLEAN = {"Yes": "Y", "No": "N"}
_B9_X2GG = {"homeandyes": "1Y", "homeandno": "1N", "drawandyes": "XY",
            "drawandno": "XN", "awayandyes": "2Y", "awayandno": "2N"}

# Multi-line over/under style markets: prefix -> internal base key.
# The suffix style differs by market (O/U vs Over/Under), both are accepted.
_B9_LINE_MARKETS = {
    "LIVES_OU": "ou",
    "LIVES_GGH": "tt_home",      # "Over/Under - Home"
    "LIVES_OUAWAY": "tt_away",   # "Over/Under - Away"
}
_B9_LINE_RE = re.compile(
    r"^(LIVES_OU|LIVES_GGH|LIVES_OUAWAY)@(\d+(?:\.\d+)?)_(Over|Under|O|U)$"
)


def extract_bet9ja_markets(data):
    """Return {market_key: {outcome: odd}} in Bet9ja's own home/away order."""
    if not isinstance(data, dict):
        return {}

    o = (data.get("D") or {}).get("O") or {}
    out = {}

    def put(key, odds):
        if odds:
            out[key] = odds

    put("1x2", _b9_collect(o, "LIVES_1X2", _B9_3WAY))
    put("dc", _b9_collect(o, "LIVES_DC", _B9_DC))

    # Next goal: key carries the CURRENT score, e.g. LIVES_NEXTGOAL@0:0_1
    score = extract_bet9ja_score(data)
    if score:
        put("next_goal",
            _b9_collect(o, f"LIVES_NEXTGOAL@{score[0]}:{score[1]}", _B9_3WAY))

    # Any Team to Win. NOTE: LIVES_ATWEH / LIVES_ATWBH are different markets
    # (win either half / both halves) and must NOT be used here.
    put("attw", _b9_collect(o, "LIVES_ATTW", _B9_YN))
    put("btts", _b9_collect(o, "LIVES_GGNG", _B9_YN))
    put("dnb", _b9_collect(o, "LIVES_DNB", _B9_DNB))
    put("cs_home", _b9_collect(o, "LIVES_CLEANHOME", _B9_CLEAN))
    put("cs_away", _b9_collect(o, "LIVES_CLEANAWAY", _B9_CLEAN))
    put("x2gg", _b9_collect(o, "LIVES_1X2GG", _B9_X2GG))

    # Over/Under, home total, away total (every line on offer)
    lines = {}
    for k, entry in o.items():
        m = _B9_LINE_RE.match(k)
        if not m:
            continue
        prefix, line, side = m.groups()
        line = _half_line(line)
        v = _float_or_none(entry.get("v")) if isinstance(entry, dict) else None
        if not line or not v:
            continue
        lines.setdefault((_B9_LINE_MARKETS[prefix], line), {})[side[0]] = v
    for (base, line), odds in lines.items():
        if set(odds) == {"O", "U"}:
            out[f"{base}@{line}"] = odds

    return out


def extract_bet9ja_match_time(data):
    if not isinstance(data, dict):
        return None
    a = (data.get("D") or {}).get("A") or {}
    if a.get("A") is False:
        return MAX_MATCH_TIME
    t = a.get("T")
    return t if isinstance(t, (int, float)) else None


# --------------------------------------------------------------------------
# Orientation (Bet9ja home/away reversed vs BetKing)
# --------------------------------------------------------------------------
def _swap_market(base, o):
    if base in ("1x2", "next_goal"):
        return {"1": o["2"], "X": o["X"], "2": o["1"]}
    if base == "dc":
        return {"1X": o["X2"], "12": o["12"], "X2": o["1X"]}
    if base == "dnb":
        return {"1": o["2"], "2": o["1"]}
    if base == "x2gg":
        return {"1Y": o["2Y"], "1N": o["2N"], "XY": o["XY"],
                "XN": o["XN"], "2Y": o["1Y"], "2N": o["1N"]}
    return o


_SWAP_BASE_NAME = {
    "tt_home": "tt_away", "tt_away": "tt_home",
    "cs_home": "cs_away", "cs_away": "cs_home",
}


def _apply_orientation(markets, orientation):
    if orientation != "swapped":
        return markets
    out = {}
    for key, odds in markets.items():
        base, line = _split_key(key)
        new_base = _SWAP_BASE_NAME.get(base, base)
        new_key = f"{new_base}@{line}" if line else new_base
        out[new_key] = _swap_market(base, odds)
    return out
    # attw / btts / ou are symmetric, nothing else to swap


# --------------------------------------------------------------------------
# Arb maths
# --------------------------------------------------------------------------
def compute_same_market_arb(odds_bk, odds_b9, cover=1):
    """Best price per outcome across both bookies.
    Arb when sum(1/odd) < cover; ROI = cover/sum(1/odd) - 1."""
    if not odds_bk or not odds_b9:
        return None
    if set(odds_bk) != set(odds_b9):
        return None
    best, src = {}, {}
    for k in odds_bk:
        if odds_bk[k] >= odds_b9[k]:
            best[k], src[k] = odds_bk[k], "BKING"
        else:
            best[k], src[k] = odds_b9[k], "B9JA"
    if any(v <= 1.0 for v in best.values()):
        return None
    inv_sum = sum(1.0 / v for v in best.values())
    if inv_sum < cover:
        return {
            "roi_pct": (cover / inv_sum - 1.0) * 100,
            "inv_sum": inv_sum,
            "best": best,
            "sources": src,
        }
    return None


def _best_of(key, bk_odds, b9_odds):
    """Highest price for `key` across both bookies -> (odd, source) or None."""
    cands = []
    if bk_odds and bk_odds.get(key):
        cands.append((bk_odds[key], "BKING"))
    if b9_odds and b9_odds.get(key):
        cands.append((b9_odds[key], "B9JA"))
    return max(cands, key=lambda c: c[0]) if cands else None


def compute_dc_vs_1x2_arbs(bk_mk, b9_mk):
    """Double chance leg vs the single 1X2 outcome it does not cover,
    using the best price available across both bookies for each leg."""
    results = []
    for dc_key, single_key in DC_VS_1X2_PAIRS:
        dc = _best_of(dc_key, bk_mk.get("dc"), b9_mk.get("dc"))
        sg = _best_of(single_key, bk_mk.get("1x2"), b9_mk.get("1x2"))
        if not dc or not sg:
            continue
        inv = 1.0 / dc[0] + 1.0 / sg[0]
        if inv < 1.0:
            results.append({
                "roi_pct": (1.0 - inv) * 100,
                "dc_key": dc_key, "dc_odd": dc[0], "dc_source": dc[1],
                "single_key": single_key, "single_odd": sg[0], "single_source": sg[1],
            })
    return results


# --------------------------------------------------------------------------
# Formatting
# --------------------------------------------------------------------------
def _fmt(market_key, odds):
    spec = _spec(market_key)
    return " ".join(
        f"{spec['labels'][k]}={odds[k]}" for k in spec["keys"] if k in odds
    )


def _fmt_src(market_key, best, sources):
    spec = _spec(market_key)
    return " ".join(
        f"{spec['labels'][k]}={best[k]}({sources[k]})"
        for k in spec["keys"] if k in best
    )


def _line(tag, label, value):
    return f"{tag}   {label:<5} : {value}"


def _print_header(tag, roi, time_str):
    print(f"{tag} *** ARB FOUND | {roi:.2f}%  *** {time_str}")


def _ordered_common_keys(bk_mk, b9_mk):
    common = set(bk_mk) & set(b9_mk)

    def sort_key(k):
        base, line = _split_key(k)
        return (MARKET_ORDER.index(base), float(line) if line else 0.0)

    return sorted((k for k in common if _split_key(k)[0] in MARKETS),
                  key=sort_key)


# --------------------------------------------------------------------------
# Worker loop
# --------------------------------------------------------------------------
async def monitor_fixture(worker_id, match, bk_cookie="", b9_cookie=""):
    tag = f"[worker-{worker_id}]"
    bk_id = match["betking"]["id"]
    b9_id = match["bet9ja"]["id"]
    orientation = match.get("orientation", "direct")
    team = f"{match['betking']['home']} vs {match['betking']['away']}"

    initial_shown = False

    while True:
        try:
            bk_data, b9_data = await asyncio.gather(
                fetch_betking_event(bk_id, bk_cookie),
                fetch_bet9ja_event(b9_id, b9_cookie),
                return_exceptions=True,
            )
            if isinstance(bk_data, Exception):
                bk_data = None
            if isinstance(b9_data, Exception):
                b9_data = None

            bk_time = extract_betking_match_time(bk_data) if bk_data else None
            b9_time = extract_bet9ja_match_time(b9_data) if b9_data else None
            times = [t for t in (bk_time, b9_time) if isinstance(t, (int, float))]
            max_time = max(times) if times else None
            time_str = f"{int(max_time)}'" if max_time is not None else "?'"

            if max_time is not None and max_time >= MAX_MATCH_TIME:
                print(f"{tag} stop: {team} reached {time_str}")
                print(_SEPARATOR)
                return

            bk_mk = extract_betking_markets(bk_data) if bk_data else {}
            b9_mk = extract_bet9ja_markets(b9_data) if b9_data else {}
            b9_mk = _apply_orientation(b9_mk, orientation)

            # Next goal is only comparable if both sites agree on the score
            # (otherwise one feed is stale and they price different goals).
            bk_score = extract_betking_score(bk_data) if bk_data else None
            b9_score = extract_bet9ja_score(b9_data) if b9_data else None
            if bk_score is None or b9_score is None \
                    or sum(bk_score) != sum(b9_score):
                bk_mk.pop("next_goal", None)
                b9_mk.pop("next_goal", None)

            bk_1x2 = bk_mk.get("1x2")
            b9_1x2 = b9_mk.get("1x2")

            if bk_1x2 and b9_1x2 and not initial_shown:
                print(f"{tag} initial odds {time_str}")
                print(_line(tag, "TEAM", team))
                print(_line(tag, "BKING", _fmt("1x2", bk_1x2)))
                print(_line(tag, "B9JA", _fmt("1x2", b9_1x2)))
                print(_SEPARATOR)
                initial_shown = True

            # ---- same market on both bookies ----
            for mkey in _ordered_common_keys(bk_mk, b9_mk):
                bk_o, b9_o = bk_mk[mkey], b9_mk[mkey]
                cover = _spec(mkey).get("cover", 1)
                arb = compute_same_market_arb(bk_o, b9_o, cover)
                if not arb or arb["roi_pct"] < MIN_ARB_ROI:
                    continue
                _print_header(tag, arb["roi_pct"], time_str)
                print(_line(tag, "TEAM", team))
                print(_line(tag, "MKT", _title(mkey)))
                print(_line(tag, "BKING", _fmt(mkey, bk_o)))
                print(_line(tag, "B9JA", _fmt(mkey, b9_o)))
                print(_line(tag, "ARB", _fmt_src(mkey, arb["best"], arb["sources"])))
                print(_SEPARATOR)

            # ---- double chance vs 1X2 ----
            for cross in compute_dc_vs_1x2_arbs(bk_mk, b9_mk):
                if cross["roi_pct"] < MIN_ARB_ROI:
                    continue
                single_lbl = _LBL_1X2[cross["single_key"]]
                _print_header(tag, cross["roi_pct"], time_str)
                print(_line(tag, "TEAM", team))
                print(_line(tag, "MKT", "DOUBLE CHANCE vs 1X2"))
                for name, mk in (("BKING", bk_mk), ("B9JA", b9_mk)):
                    parts = []
                    if mk.get("dc"):
                        parts.append(f"DC[{_fmt('dc', mk['dc'])}]")
                    if mk.get("1x2"):
                        parts.append(f"1X2[{_fmt('1x2', mk['1x2'])}]")
                    print(_line(tag, name, "  ".join(parts)))
                print(_line(
                    tag, "ARB",
                    f"{cross['dc_key']}={cross['dc_odd']}({cross['dc_source']}) "
                    f"{single_lbl}={cross['single_odd']}({cross['single_source']})"
                ))
                print(_SEPARATOR)
        except Exception:
            pass

        await asyncio.sleep(WORKER_POLL_S)
