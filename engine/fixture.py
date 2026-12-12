# engine/fixture.py

import argparse
import asyncio
import difflib
import json
import os
import re
import secrets
import unicodedata
from datetime import datetime, timezone
from functools import lru_cache
from typing import Optional

import sys

try:
    from engine.worker import monitor_fixture, record_status, stop_reason
except ImportError:
    from worker import monitor_fixture, record_status, stop_reason


BETKING_URL = (
    "https://m.betking.com/en-ng/sports/live/football/1"
    "?_data=routes%2F%28%24locale%29.sports.live.%24sportName.%24sportId"
)
BET9JA_URL = (
    "https://sports.bet9ja.com/mobile/feapi/PalimpsestLiveAjax/GetLiveEventsV3"
    "?v_cache_version=1.333.0.253"
)

BETKING_ROW_ID = 1
BET9JA_ROW_ID = 2

HTTP_TIMEOUT_S = 30
MAX_MATCH_TIME = 85
FIXTURE_SCAN_INTERVAL_S = 30
EXIT_CODE_ON_BLOCK = 0       # process exit code after the 403 limit is hit

MATCH_THRESHOLD = 0.74
TOKEN_SIM_MIN = 0.78
TEAM_MIN = 0.40
TEAM_STRONG = 0.80
TEAM_WEAK_ZONE = 0.65
TOURNAMENT_MIN = 0.25
MAX_TIME_DIFF_MIN = 360
AMBIGUITY_MARGIN = 0.04

BET9JA_SOCCER_SID = 3000001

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
    "Referer": "https://m.betking.com/en-ng/sports",
}

BET9JA_HEADERS = {
    **_BASE_HEADERS,
    "Accept": "application/json, text/plain, */*",
    "Accept-Language": "en-US,en;q=0.9",
    "Referer": "https://sports.bet9ja.com/mobile/liveBetting",
}


def _load_db_config() -> dict:
    here = os.path.dirname(os.path.abspath(__file__))
    candidates = [
        os.path.join(here, "db.txt"),
        os.path.join(os.path.dirname(here), "db.txt"),
    ]
    for path in candidates:
        if os.path.exists(path):
            config = {}
            with open(path, "r") as f:
                for line in f:
                    line = line.strip()
                    if not line or line.startswith("#"):
                        continue
                    if "=" in line:
                        k, _, v = line.partition("=")
                        config[k.strip()] = v.strip().strip('"')
            return config
    raise FileNotFoundError(f"db.txt not found in any of: {candidates}")


def _get_supabase():
    from supabase import create_client
    cfg = _load_db_config()
    return create_client(cfg["SUPABASE_URL"], cfg["SUPABASE_KEY"])


def _load_cookie(row_id: int) -> str:
    try:
        sb = _get_supabase()
        res = sb.table("bet_arb").select("cookie").eq("id", row_id).execute()
        if res.data:
            return res.data[0].get("cookie") or ""
    except Exception as e:
        print(f"[fixture] warning   : could not load cookie id={row_id} ({e})")
    return ""


def _traceparent() -> str:
    return f"00-{secrets.token_hex(16)}-{secrets.token_hex(8)}-00"


def _client():
    import httpx
    kwargs = dict(timeout=HTTP_TIMEOUT_S, follow_redirects=True)
    try:
        import h2  # noqa: F401
        kwargs["http2"] = True
    except ImportError:
        pass
    return httpx.AsyncClient(**kwargs)


async def fetch_betking(cookie: str = "") -> dict:
    headers = dict(BETKING_HEADERS)
    headers["Traceparent"] = _traceparent()
    if cookie:
        headers["Cookie"] = cookie
    async with _client() as c:
        r = await c.get(BETKING_URL, headers=headers)
        record_status("betking", r.status_code)
        r.raise_for_status()
        return r.json()


async def fetch_bet9ja(cookie: str = "") -> dict:
    headers = dict(BET9JA_HEADERS)
    if cookie:
        headers["Cookie"] = cookie
    async with _client() as c:
        r = await c.get(BET9JA_URL, headers=headers)
        record_status("bet9ja", r.status_code)
        r.raise_for_status()
        return r.json()


_LEGAL_TOKENS = {
    "fc", "sc", "cf", "afc", "ac", "cd", "ud", "sd", "ssd", "asd", "cs",
    "sfc", "fk", "sk", "bk", "as", "ss", "ssc", "us", "cp", "cfc", "rc",
    "rcd", "ca", "ad", "gd", "bsc", "tsv", "fsv", "vfb", "vfl", "sv",
    "club", "calcio", "football", "futbol", "soccer", "fa",
}

_PARTICLES = {
    "al", "el", "de", "del", "da", "do", "di", "la", "le", "los", "las",
    "the", "of", "and", "y", "e", "von", "van", "der", "den", "du", "des",
    "dos", "das", "st",
}

_TOKEN_ALIASES = {
    "utd": "united", "man": "manchester", "munchen": "munich",
    "internazionale": "inter", "intl": "international",
    "saint": "st", "sankt": "st", "athletico": "atletico",
    "koln": "cologne", "wien": "vienna", "praha": "prague",
}

_PHRASE_ALIASES = {
    "psg": "paris saint germain",
    "paris sg": "paris saint germain",
    "paris saint-germain": "paris saint germain",
}

_WOMEN_RE = re.compile(
    r"\((?:w|f)\)|\bwomen'?s?\b|\bwoman\b|\bladies\b|\bfemenino\b|"
    r"\bfeminin[oae]?\b|\bfeminas?\b|\bdamen\b|\bfrauen\b|\bw$"
)
_AGE_RE = re.compile(r"\bu[-\s]?(\d{2})s?\b|\bunder[-\s]?(\d{2})\b")
_RESERVE_RE = re.compile(r"\s(?:ii|b|res|reserves?)$")
_PARENS_RE = re.compile(r"\([^)]*\)")

_TOUR_STOP = {"the", "of", "and", "soccer", "football"}
_TOUR_GENERIC = {"league", "cup", "division", "championship", "championships",
                 "women", "group", "first", "second"}
_TOUR_ALIASES = {
    "liga": "league", "ligue": "league", "lig": "league", "ligat": "league",
    "coppa": "cup", "copa": "cup", "pokal": "cup", "taca": "cup",
    "divisao": "division", "divizia": "division", "divisie": "division",
    "federacion": "federation",
    "arabian": "arabia",
}
_CONTINENT_WORDS = {
    "asia", "europe", "africa", "world", "oceania", "concacaf", "conmebol",
    "international", "america", "americas", "south", "north", "uefa", "caf",
    "afc",
}


def _strip_accents(text: str) -> str:
    text = unicodedata.normalize("NFKD", text or "")
    return text.encode("ascii", "ignore").decode()


class Name:
    __slots__ = ("raw", "tokens", "quals", "joined", "sorted_joined")

    def __init__(self, raw, tokens, quals):
        self.raw = raw
        self.tokens = tokens
        self.quals = frozenset(quals)
        self.joined = "".join(tokens)
        self.sorted_joined = "".join(sorted(tokens))


def _extract_qualifiers(s: str):
    quals = set()
    if _WOMEN_RE.search(s):
        quals.add("w")
        s = _WOMEN_RE.sub(" ", s)
    for m in _AGE_RE.finditer(s):
        quals.add("u" + (m.group(1) or m.group(2)))
    s = _AGE_RE.sub(" ", s)
    return s, quals


@lru_cache(maxsize=8192)
def normalise_team(raw: str) -> Name:
    s = _strip_accents(raw).lower().strip()
    s, quals = _extract_qualifiers(s)
    s = s.strip()
    m = _RESERVE_RE.search(" " + s)
    if m:
        quals.add("b")
        s = (" " + s)[:m.start()].strip()
    s = _PARENS_RE.sub(" ", s)
    for phrase, repl in _PHRASE_ALIASES.items():
        s = re.sub(rf"\b{re.escape(phrase)}\b", repl, s)
    s = re.sub(r"[^a-z0-9]+", " ", s)
    tokens = [_TOKEN_ALIASES.get(t, t) for t in s.split() if t]
    kept = [t for t in tokens if t not in _LEGAL_TOKENS]
    return Name(raw, tuple(kept or tokens), quals)


class Tour:
    __slots__ = ("raw", "region", "comp", "digits", "quals")

    def __init__(self, raw, region, comp, digits, quals):
        self.raw = raw
        self.region = region
        self.comp = comp
        self.digits = digits
        self.quals = frozenset(quals)


@lru_cache(maxsize=2048)
def normalise_tournament(region_raw: str, comp_raw: str) -> Tour:
    quals = set()
    parts = []
    for raw in (region_raw, comp_raw):
        s = _strip_accents(raw).lower()
        s, q = _extract_qualifiers(s)
        quals |= q
        s = re.sub(r"\bgroup\s*[a-z0-9]{1,2}\b", " ", s)
        s = re.sub(r"\b(?:round|stage|matchday|playoffs?)\b\s*\d*", " ", s)
        s = re.sub(r"[^a-z0-9]+", " ", s)
        toks = [_TOUR_ALIASES.get(t, t) for t in s.split() if t]
        parts.append(tuple(t for t in toks if t not in _TOUR_STOP))
    region, comp = parts
    digits = frozenset(t for t in comp if t.isdigit())
    comp_words = tuple(t for t in comp if not t.isdigit())
    return Tour(f"{region_raw} - {comp_raw}", region, comp_words, digits, quals)


@lru_cache(maxsize=65536)
def _tok_sim(a: str, b: str) -> float:
    if a == b:
        return 1.0
    if a.isdigit() or b.isdigit():
        return 0.0
    short, long_ = (a, b) if len(a) <= len(b) else (b, a)
    if len(short) >= 4 and long_.startswith(short):
        return 0.88
    r = difflib.SequenceMatcher(None, a, b).ratio()
    if min(len(a), len(b)) <= 3:
        return r if r >= 0.9 else 0.0
    return r if r >= TOKEN_SIM_MIN else 0.0


def _weight(tok: str) -> float:
    return 0.35 if tok in _PARTICLES else 1.0


def _align(ta: tuple, tb: tuple):
    pairs = []
    for i, x in enumerate(ta):
        for j, y in enumerate(tb):
            s = _tok_sim(x, y)
            if s:
                pairs.append((s, i, j))
    pairs.sort(reverse=True)
    used_a, used_b = set(), set()
    got_a = got_b = 0.0
    for s, i, j in pairs:
        if i in used_a or j in used_b:
            continue
        used_a.add(i)
        used_b.add(j)
        got_a += _weight(ta[i]) * s
        got_b += _weight(tb[j]) * s
    tot_a = sum(_weight(t) for t in ta) or 1.0
    tot_b = sum(_weight(t) for t in tb) or 1.0
    return got_a / tot_a, got_b / tot_b


def _effective_quals(team: Name, tour: Tour) -> frozenset:
    return team.quals | {q for q in tour.quals if q == "w" or q.startswith("u")}


def team_sim(a: Name, b: Name, qa: frozenset = None, qb: frozenset = None) -> float:
    if not a.tokens or not b.tokens:
        return 0.0
    qa = a.quals if qa is None else qa
    qb = b.quals if qb is None else qb
    if qa != qb:
        return 0.0
    if a.sorted_joined == b.sorted_joined:
        return 1.0
    cov_a, cov_b = _align(a.tokens, b.tokens)
    token_score = 0.6 * max(cov_a, cov_b) + 0.4 * min(cov_a, cov_b)
    best_joined = max(
        difflib.SequenceMatcher(None, a.joined, b.joined).ratio(),
        difflib.SequenceMatcher(None, a.sorted_joined, b.sorted_joined).ratio(),
    )
    joined_score = 0.95 * best_joined if best_joined >= 0.86 else 0.0
    return max(token_score, joined_score)


def _tour_cov(ta: tuple, tb: tuple) -> float:
    if not ta or not tb:
        return 0.0

    def w(t):
        return 0.4 if t in _TOUR_GENERIC else 1.0

    pairs = []
    for i, x in enumerate(ta):
        for j, y in enumerate(tb):
            s = _tok_sim(x, y)
            if s:
                pairs.append((s, i, j))
    pairs.sort(reverse=True)
    ua, ub, ga, gb = set(), set(), 0.0, 0.0
    for s, i, j in pairs:
        if i in ua or j in ub:
            continue
        ua.add(i)
        ub.add(j)
        ga += w(ta[i]) * s
        gb += w(tb[j]) * s
    cov_a = ga / (sum(w(t) for t in ta) or 1.0)
    cov_b = gb / (sum(w(t) for t in tb) or 1.0)
    return 0.7 * max(cov_a, cov_b) + 0.3 * min(cov_a, cov_b)


def _region_sim(bk_region: tuple, bk_comp: tuple, b9_region: tuple,
                b9_comp: tuple) -> float:
    if not bk_region or not b9_region:
        return 0.5
    set_bk = set(bk_region)
    set_b9 = set(b9_region)
    direct = len(set_bk & set_b9) / min(len(set_bk), len(set_b9))
    if direct:
        return min(1.0, direct)
    in_comp = len(set_bk & set(b9_comp)) / len(set_bk)
    if in_comp:
        return 0.9 * min(1.0, in_comp)
    if (set_bk & {"international", "world"}) and (set_b9 & _CONTINENT_WORDS):
        return 0.7
    if (set_b9 & {"international", "world"}) and (set_bk & _CONTINENT_WORDS):
        return 0.7
    return 0.0


def tournament_sim(bk: Tour, b9: Tour) -> float:
    comp = _tour_cov(bk.comp, b9.comp)
    if comp >= 0.75 and bk.digits != b9.digits:
        comp *= 0.35
    region = _region_sim(bk.region, bk.comp, b9.region, b9.comp)
    return 0.7 * comp + 0.3 * region


def _time_score(minutes: Optional[float]) -> float:
    if minutes is None:
        return 0.5
    if minutes < 1:
        return 1.0
    if minutes <= 2:
        return 0.98
    if minutes <= 5:
        return 0.92
    if minutes <= 15:
        return 0.80
    if minutes <= 30:
        return 0.70
    if minutes <= 90:
        return 0.40
    return 0.10


_VIRTUAL_CATEGORY_RE = re.compile(
    r"zoom|esoccer|e-soccer|esports?|ebasket|gt\s*sports|gt\s*leagues?|"
    r"eadriatic|e-?football|virtual|battle|cyber|fifa\s*\d*\s*(?:volta)?\b|"
    r"\bsrl\b|simulated|nba2k",
    re.I,
)
_VIRTUAL_TEAM_RE = re.compile(r"^\s*(?:z|zturbo|v|vs)\.", re.I)
_PLAYER_TAG_RE = re.compile(r"\([A-Z][a-z]+\)\s*$")


def _is_virtual(home: str, away: str, category: str = "") -> bool:
    if category and _VIRTUAL_CATEGORY_RE.search(category):
        return True
    if _VIRTUAL_TEAM_RE.match(home) or _VIRTUAL_TEAM_RE.match(away):
        return True
    if _PLAYER_TAG_RE.search(home) and _PLAYER_TAG_RE.search(away):
        return True
    return False


def _split_teams(name: str):
    if not name or " - " not in name:
        return None
    idxs = [m.start() for m in re.finditer(r" - ", name)]
    mid = len(name) / 2
    i = min(idxs, key=lambda x: abs(x - mid))
    home, away = name[:i].strip(), name[i + 3:].strip()
    if not home or not away:
        return None
    return home, away


def _parse_dt(value) -> Optional[datetime]:
    if not value or not isinstance(value, str):
        return None
    v = value.strip().replace("Z", "+00:00")
    try:
        dt = datetime.fromisoformat(v.replace(" ", "T"))
    except ValueError:
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def _make_fixture(source, ev_id, home, away, tournament, region, comp, start,
                  raw, match_time=None):
    tour = normalise_tournament(region, comp)
    h, a = normalise_team(home), normalise_team(away)
    return {
        "source": source,
        "id": ev_id,
        "home": home,
        "away": away,
        "tournament": tournament,
        "region": region,
        "start": start,
        "match_time": match_time,
        "raw": raw,
        "_h": h,
        "_a": a,
        "_t": tour,
        "_hq": _effective_quals(h, tour),
        "_aq": _effective_quals(a, tour),
    }


def parse_betking(data: dict) -> list:
    fixtures: list = []
    seen: set = set()

    def handle_events(t_name: str, events: list):
        for ev in events:
            if not isinstance(ev, dict):
                continue
            sid = ev.get("sportId")
            if sid is not None and sid != 1:
                continue
            sname = (ev.get("sportName") or "").lower()
            if sname and sname not in ("football", "soccer"):
                continue
            mt = ev.get("matchTime")
            if isinstance(mt, (int, float)) and mt >= MAX_MATCH_TIME:
                continue
            ev_id = ev.get("id")
            if ev_id in seen:
                continue
            home, away = ev.get("homeTeam"), ev.get("awayTeam")
            if not (home and away):
                parts = _split_teams(ev.get("name") or "")
                if not parts:
                    continue
                home, away = parts
            home, away = home.strip(), away.strip()
            category = ev.get("categoryName") or ""
            tname = (ev.get("tournamentName") or t_name or "").strip()
            if _is_virtual(home, away, f"{category} {tname}"):
                continue
            seen.add(ev_id)
            fixtures.append(_make_fixture(
                "betking", ev_id, home, away, tname, category, tname,
                _parse_dt(ev.get("date")), ev, match_time=mt,
            ))

    def walk(obj):
        if isinstance(obj, dict):
            evs = obj.get("events")
            if isinstance(evs, list) and evs and isinstance(evs[0], dict) \
                    and ("name" in evs[0] or "homeTeam" in evs[0]):
                handle_events((obj.get("name") or "").strip(), evs)
            for v in obj.values():
                if isinstance(v, (dict, list)):
                    walk(v)
        elif isinstance(obj, list):
            for item in obj:
                walk(item)

    walk(data)
    return fixtures


_B9_EVENT_FIELDS = {"DS", "GID", "ID", "SGID", "SID", "STARTDATE", "EXTID",
                    "BRMATCHID"}
_B9_TOURNAMENT_FIELDS = {"SPORT", "CATEGORY", "SGID", "G_PRIORITY",
                         "S_PRIORITY"}


def _collect_bet9ja(data: dict):
    events: dict = {}
    tournaments: dict = {}

    def walk(obj):
        if isinstance(obj, dict):
            keys = set(obj.keys())
            if _B9_EVENT_FIELDS.issubset(keys):
                events[obj["ID"]] = obj
                return
            if _B9_TOURNAMENT_FIELDS.issubset(keys):
                tournaments[obj["SGID"]] = obj
                return
            for v in obj.values():
                if isinstance(v, (dict, list)):
                    walk(v)
        elif isinstance(obj, list):
            for item in obj:
                walk(item)

    walk(data)
    return events, tournaments


def parse_bet9ja(data: dict) -> list:
    events, tournaments = _collect_bet9ja(data)
    fixtures: list = []
    for ev in events.values():
        tour = tournaments.get(ev.get("SGID"))
        if not tour:
            continue
        if tour.get("SPORT") != "Soccer":
            continue
        if ev.get("SID") not in (None, BET9JA_SOCCER_SID):
            continue
        parts = _split_teams(ev.get("DS") or "")
        if not parts:
            continue
        home, away = parts
        category = (tour.get("CATEGORY") or "").strip()
        ds = (tour.get("DS") or "").strip()
        if _is_virtual(home, away, f"{category} {ds}"):
            continue
        t_clean = re.sub(r"^\s*soccer\s+", "", category, flags=re.I)
        if " - " in t_clean:
            region, comp = (p.strip() for p in t_clean.split(" - ", 1))
        else:
            region, comp = "", t_clean
        start = _parse_dt(ev.get("STARTDATEUTC")) or _parse_dt(ev.get("STARTDATE"))
        fixtures.append(_make_fixture(
            "bet9ja", ev.get("ID"), home, away, category, region, comp,
            start, ev,
        ))
    return fixtures


def score_pair(bk: dict, b9: dict) -> Optional[dict]:
    minutes = None
    if bk["start"] and b9["start"]:
        minutes = abs((bk["start"] - b9["start"]).total_seconds()) / 60.0
        if minutes > MAX_TIME_DIFF_MIN:
            return None

    d_h = team_sim(bk["_h"], b9["_h"], bk["_hq"], b9["_hq"])
    d_a = team_sim(bk["_a"], b9["_a"], bk["_aq"], b9["_aq"])
    s_h = team_sim(bk["_h"], b9["_a"], bk["_hq"], b9["_aq"])
    s_a = team_sim(bk["_a"], b9["_h"], bk["_aq"], b9["_hq"])

    direct = (d_h, d_a)
    swapped = (s_h, s_a)
    if (sum(swapped) / 2) * 0.97 > (sum(direct) / 2):
        pair, orient, penalty = swapped, "swapped", 0.97
    else:
        pair, orient, penalty = direct, "direct", 1.0

    lo, hi = min(pair), max(pair)
    if lo < TEAM_MIN or hi < TEAM_STRONG:
        return None
    names = (sum(pair) / 2) * penalty

    tour = tournament_sim(bk["_t"], b9["_t"])
    if tour < TOURNAMENT_MIN:
        return None

    tscore = _time_score(minutes)
    if lo < TEAM_WEAK_ZONE:
        if tscore < 0.9 or tour < 0.5 or hi < 0.9:
            return None

    total = 0.55 * names + 0.25 * tour + 0.20 * tscore
    return {
        "total": total,
        "names": names,
        "team_scores": pair,
        "orientation": orient,
        "tournament": tour,
        "time": tscore,
        "minutes": minutes,
    }


def match_fixtures(bk_fixtures: list, b9_fixtures: list,
                   threshold: float = MATCH_THRESHOLD) -> list:
    cands = []
    per_bk: dict = {}
    per_b9: dict = {}
    for i, bk in enumerate(bk_fixtures):
        for j, b9 in enumerate(b9_fixtures):
            sc = score_pair(bk, b9)
            if not sc or sc["total"] < threshold:
                continue
            cands.append((sc["total"], i, j, sc))
            per_bk.setdefault(i, []).append(sc["total"])
            per_b9.setdefault(j, []).append(sc["total"])

    cands.sort(key=lambda x: x[0], reverse=True)

    used_bk, used_b9, matches = set(), set(), []
    for total, i, j, sc in cands:
        if i in used_bk or j in used_b9:
            continue
        used_bk.add(i)
        used_b9.add(j)
        rivals = sorted(per_bk[i], reverse=True)[1:2] + \
            sorted(per_b9[j], reverse=True)[1:2]
        margin = total - max(rivals) if rivals else 1.0
        if total >= 0.88 and margin >= AMBIGUITY_MARGIN:
            confidence = "high"
        elif total >= 0.80 and margin >= AMBIGUITY_MARGIN:
            confidence = "medium"
        else:
            confidence = "low"
        matches.append({
            "score": total,
            "fixture_score": sc["names"],
            "tournament_score": sc["tournament"],
            "time_score": sc["time"],
            "minutes_apart": sc["minutes"],
            "orientation": sc["orientation"],
            "team_scores": sc["team_scores"],
            "confidence": confidence,
            "ambiguous": margin < AMBIGUITY_MARGIN,
            "betking": bk_fixtures[i],
            "bet9ja": b9_fixtures[j],
        })

    return matches


def unmatched(bk_fixtures: list, b9_fixtures: list, matches: list):
    mb = {id(m["betking"]) for m in matches}
    m9 = {id(m["bet9ja"]) for m in matches}
    return ([f for f in bk_fixtures if id(f) not in mb],
            [f for f in b9_fixtures if id(f) not in m9])


_SEPARATOR = "-" * 70


def _fmt_time(dt: Optional[datetime]) -> str:
    return dt.strftime("%H:%M") if dt else "--:--"


def _fmt_match_time(mt) -> str:
    if mt is None:
        return "(?')"
    return f"({mt}')"


def print_matches(matches: list) -> None:
    for idx, m in enumerate(matches, 1):
        bk, b9 = m["betking"], m["bet9ja"]
        flag = " AMBIGUOUS" if m["ambiguous"] else ""
        mt_str = _fmt_match_time(bk.get("match_time"))
        print(f"\n  {idx:>2}. [{m['score']:.3f}] {m['confidence']}{flag}  "
              f"names={m['fixture_score']:.2f} "
              f"tour={m['tournament_score']:.2f} "
              f"time={m['time_score']:.2f} {mt_str} "
              f"({m['orientation']})")
        print(f"      BKING: {bk['home']} vs {bk['away']}  "
              f"| {bk['region']} / {bk['tournament']}  "
              f"| {_fmt_time(bk['start'])}")
        print(f"      B9JA : {b9['home']} vs {b9['away']}  "
              f"| {b9['tournament']}  | {_fmt_time(b9['start'])}")
        print(_SEPARATOR)


def match_payloads(bk_data: dict, b9_data: dict) -> dict:
    bk_fixtures = parse_betking(bk_data)
    b9_fixtures = parse_bet9ja(b9_data)
    matches = match_fixtures(bk_fixtures, b9_fixtures)
    un_bk, un_b9 = unmatched(bk_fixtures, b9_fixtures, matches)
    return {
        "betking": bk_fixtures,
        "bet9ja": b9_fixtures,
        "matches": matches,
        "unmatched_betking": un_bk,
        "unmatched_bet9ja": un_b9,
    }


async def _shutdown(workers: dict) -> None:
    """Cancel every worker (each prints its open-arb summary) and wait."""
    print(f"[fixture] {stop_reason()} - shutting down")
    pending = [t for t in workers.values() if not t.done()]
    for t in pending:
        t.cancel()
    if pending:
        await asyncio.gather(*pending, return_exceptions=True)
    print("[fixture] stopped cleanly")


async def run() -> bool:
    """Returns True if it stopped because of the 403 limit."""
    bk_cookie = _load_cookie(BETKING_ROW_ID)
    b9_cookie = _load_cookie(BET9JA_ROW_ID)

    workers: dict = {}
    seen_keys: set = set()
    next_worker_id = 1

    print("[fixture] starting monitor loop (30s interval) ...")

    while True:
        if stop_reason():
            await _shutdown(workers)
            return True
        try:
            try:
                bk_data = await fetch_betking(bk_cookie)
                b9_data = await fetch_bet9ja(b9_cookie)
            except Exception as e:
                print(f"[fixture] fetch error: {e}")
                if stop_reason():
                    continue          # loop top shuts everything down
                await asyncio.sleep(FIXTURE_SCAN_INTERVAL_S)
                continue

            bk_fixtures = parse_betking(bk_data)
            b9_fixtures = parse_bet9ja(b9_data)
            matches = match_fixtures(bk_fixtures, b9_fixtures)

            current_keys = {
                (m["betking"]["id"], m["bet9ja"]["id"]) for m in matches
            }
            for key in list(workers.keys()):
                if key not in current_keys and workers[key].done():
                    del workers[key]

            new_matches = []
            for m in matches:
                key = (m["betking"]["id"], m["bet9ja"]["id"])
                existing = workers.get(key)
                if existing is not None and not existing.done():
                    continue
                wid = next_worker_id
                next_worker_id += 1
                workers[key] = asyncio.create_task(
                    monitor_fixture(wid, m, bk_cookie, b9_cookie)
                )
                if key not in seen_keys:
                    seen_keys.add(key)
                    new_matches.append(m)

            if new_matches:
                print(f"[fixture] {len(new_matches)} new pair(s) found:")
                print_matches(new_matches)
            else:
                print("[fixture] No new fixtures yet - next run in 30s")
        except Exception as e:
            print(f"[fixture] loop error: {e}")

        await asyncio.sleep(FIXTURE_SCAN_INTERVAL_S)


def _cli() -> None:
    ap = argparse.ArgumentParser(
        description="Match live fixtures across books and spawn arbs workers"
    )
    ap.add_argument("--bk", help="saved BetKing JSON (offline single-shot)")
    ap.add_argument("--b9", help="saved Bet9ja JSON (offline single-shot)")
    args = ap.parse_args()

    if args.bk and args.b9:
        with open(args.bk, encoding="utf-8") as f:
            bk_data = json.load(f)
        with open(args.b9, encoding="utf-8") as f:
            b9_data = json.load(f)
        result = match_payloads(bk_data, b9_data)
        print(f"[fixture] betking   : {len(result['betking'])} fixture(s) "
              f"(matchTime < {MAX_MATCH_TIME} only)")
        print(f"[fixture] bet9ja    : {len(result['bet9ja'])} fixture(s)")
        print(f"[fixture] matched   : {len(result['matches'])} pair(s)")
        print_matches(result["matches"])
    else:
        try:
            blocked = asyncio.run(run())
        except KeyboardInterrupt:
            print("\n[fixture] stopped by user")
            return
        if blocked:
            sys.exit(EXIT_CODE_ON_BLOCK)


if __name__ == "__main__":
    _cli()