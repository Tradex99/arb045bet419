# engine/worker.py

import asyncio
import secrets

import httpx

HTTP_TIMEOUT_S = 20
WORKER_POLL_S = 20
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


def extract_betking_1x2(data):
    if not isinstance(data, dict):
        return None
    for m in data.get("markets") or []:
        if not isinstance(m, dict):
            continue
        if m.get("marketTypeId") == 110 or (m.get("name") or "").lower() == "1x2":
            odds = {}
            for s in m.get("selections") or []:
                if not isinstance(s, dict):
                    continue
                if s.get("status") != "VALID":
                    continue
                name = s.get("name")
                val = (s.get("odd") or {}).get("value") or s.get("price")
                if name in ("1", "X", "2") and val:
                    try:
                        odds[name] = float(val)
                    except (TypeError, ValueError):
                        pass
            if len(odds) == 3:
                return odds
    return None


def extract_betking_match_time(data):
    if not isinstance(data, dict):
        return None
    detail = data.get("liveEventDetail") or {}
    mt = detail.get("matchTime")
    return mt if isinstance(mt, (int, float)) else None


def extract_bet9ja_1x2(data):
    if not isinstance(data, dict):
        return None
    d = data.get("D") or {}
    o = d.get("O") or {}
    odds = {}
    for outcome in ("1", "X", "2"):
        key = f"LIVES_1X2_{outcome}"
        entry = o.get(key)
        if isinstance(entry, dict) and "v" in entry:
            try:
                odds[outcome] = float(entry["v"])
            except (TypeError, ValueError):
                pass
    if len(odds) == 3:
        return odds
    return None


def extract_bet9ja_match_time(data):
    if not isinstance(data, dict):
        return None
    a = (data.get("D") or {}).get("A") or {}
    if a.get("A") is False:
        return MAX_MATCH_TIME
    t = a.get("T")
    return t if isinstance(t, (int, float)) else None


def compute_arb(bk_odds, b9_odds):
    best = {}
    sources = {}
    for o in ("1", "X", "2"):
        bk_val = bk_odds.get(o, 0) or 0
        b9_val = b9_odds.get(o, 0) or 0
        if bk_val >= b9_val:
            best[o] = bk_val
            sources[o] = "BKING"
        else:
            best[o] = b9_val
            sources[o] = "B9JA"
    if any(v <= 1.0 for v in best.values()):
        return None
    inv_sum = sum(1.0 / v for v in best.values())
    if inv_sum < 1.0:
        return {
            "roi_pct": (1.0 - inv_sum) * 100.0,
            "inv_sum": inv_sum,
            "best": best,
            "sources": sources,
        }
    return None


def _align_b9_odds(b9_odds, orientation):
    if orientation == "swapped":
        return {
            "1": b9_odds["2"],
            "X": b9_odds["X"],
            "2": b9_odds["1"],
        }
    return dict(b9_odds)


def _fmt_odds(bk_odds, b9_odds):
    return {
        "H": (bk_odds["1"], b9_odds["1"]),
        "X": (bk_odds["X"], b9_odds["X"]),
        "A": (bk_odds["2"], b9_odds["2"]),
    }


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

            bk_odds = extract_betking_1x2(bk_data) if bk_data else None
            b9_odds_raw = extract_bet9ja_1x2(b9_data) if b9_data else None

            if bk_odds and b9_odds_raw:
                b9_odds = _align_b9_odds(b9_odds_raw, orientation)
                pair = _fmt_odds(bk_odds, b9_odds)

                if not initial_shown:
                    print(f"{tag} initial odds {time_str}")
                    print(f"{tag}   TEAM  : {team}")
                    print(f"{tag}   BKING : H={pair['H'][0]} "
                          f"X={pair['X'][0]} A={pair['A'][0]}")
                    print(f"{tag}   B9JA  : H={pair['H'][1]} "
                          f"X={pair['X'][1]} A={pair['A'][1]}")
                    print(_SEPARATOR)
                    initial_shown = True

                arb = compute_arb(bk_odds, b9_odds)
                if arb and arb["roi_pct"] >= MIN_ARB_ROI:
                    print(f"{tag} *** ARB *** {arb['roi_pct']:.2f}% {time_str}")
                    print(f"{tag}   TEAM  : {team}")
                    print(f"{tag}   BKING : H={pair['H'][0]} "
                          f"X={pair['X'][0]} A={pair['A'][0]}")
                    print(f"{tag}   B9JA  : H={pair['H'][1]} "
                          f"X={pair['X'][1]} A={pair['A'][1]}")
                    print(f"{tag}   BEST  : "
                          f"H={arb['best']['1']}({arb['sources']['1']}) "
                          f"X={arb['best']['X']}({arb['sources']['X']}) "
                          f"A={arb['best']['2']}({arb['sources']['2']})")
                    print(_SEPARATOR)
        except Exception:
            pass

        await asyncio.sleep(WORKER_POLL_S)