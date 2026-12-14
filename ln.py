#!/usr/bin/env python3
"""
LN - Local Now playlist + guide (replaces BuddyChewChew's localnow-playlist-generator).

Method (written from scratch after reading kineticman/FastChannels' Local Now scraper):
  1. GET  https://localnow.com/                      -> __NEXT_DATA__: access token, API host, market
  2. GET  {api}/live/epg/US/website?dma=&market=      -> free channels + their next few programmes
  3. GET  {api}/video/play/{video_id}/1920/1080       -> the channel's stream link (video_m3u8)
City channels ("More Cities") aren't in one market's feed, so they're carried over from the
apsattv playlist Buddy used (https://www.apsattv.com/localnow.m3u), as they are today. That
playlist is also the fallback link for any channel whose own link fails this run.

Why the old guide was choppy: the feed only holds the next few programmes per channel, and each
run replaced the last. Here the guide ROLLS: every run adds to the previous guide (new data wins
where they overlap), so a failed or late run never blanks a channel. Run it hourly.

Outputs: ln.m3u, ln_epg.xml.gz, ln_links.json (last good link per channel; do not delete)
"""
import gzip
import html
import json
import re
import sys
import time
import xml.etree.ElementTree as ET
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone

import requests

HOME = "https://localnow.com/"
API_DEFAULT = "https://data-store-trans-cdn.api.cms.amdvids.com"
APSATTV_M3U = "https://www.apsattv.com/localnow.m3u"
EPG_RAW_URL = "https://raw.githubusercontent.com/s-digweed/LN/main/ln_epg.xml.gz"
M3U_FILE, EPG_FILE, LINKS_FILE = "ln.m3u", "ln_epg.xml.gz", "ln_links.json"
MARKETS_FILE = "ln_markets.json"        # other markets that add local stations (found once a day)
CITY_SEARCH = "https://prod.localnowapi.com/gis/api/v2/City/Search"
DISCOVER_HOUR_UTC = 3                   # the run in this hour looks for new markets
# Big US markets to try besides New York: (city, state, Nielsen DMA code)
MARKETS = [("Los Angeles", "ca", 803), ("Chicago", "il", 602), ("Philadelphia", "pa", 504),
           ("Dallas", "tx", 623), ("Houston", "tx", 618), ("Atlanta", "ga", 524), ("Washington", "dc", 511),
           ("Boston", "ma", 506), ("San Francisco", "ca", 807), ("Phoenix", "az", 753), ("Seattle", "wa", 819),
           ("Tampa", "fl", 539), ("Detroit", "mi", 505), ("Minneapolis", "mn", 613), ("Miami", "fl", 528),
           ("Denver", "co", 751), ("Orlando", "fl", 534), ("Cleveland", "oh", 510), ("Sacramento", "ca", 862),
           ("Charlotte", "nc", 517), ("Portland", "or", 820), ("St. Louis", "mo", 609), ("Pittsburgh", "pa", 508),
           ("Raleigh", "nc", 560), ("Baltimore", "md", 512), ("Nashville", "tn", 659), ("Indianapolis", "in", 527),
           ("San Diego", "ca", 825), ("Salt Lake City", "ut", 770), ("San Antonio", "tx", 641),
           ("Kansas City", "mo", 616), ("Columbus", "oh", 535), ("Las Vegas", "nv", 839)]
DEFAULT_DMA, DEFAULT_MARKET = "501", "nyNewYorkCity"     # New York, if the home page names none
KEEP_PAST_H = 6                 # finished programmes kept this long (catch-up / "what was on")
GAP_CLOSE_S = 5 * 60            # gaps up to 5 min between programmes are closed
WORKERS = 4
UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
      "(KHTML, like Gecko) Chrome/145.0.0.0 Safari/537.36")
PROMO_GENRES = {"recommended", "new on local now", "featured", "popular", "trending"}
CITY_GROUP = "More Cities"
NEWS_GROUPS = {"More Cities", "My City"}   # their programmes get the guide category "News"

S = requests.Session()
S.headers.update({"User-Agent": UA, "Origin": "https://localnow.com", "Referer": HOME,
                  "Accept-Language": "en-US,en;q=0.9"})


def get(url, tries=3, **kw):
    """GET with retries; returns the response or None."""
    for i in range(tries):
        try:
            r = S.get(url, timeout=30, **kw)
            if r.status_code == 200:
                return r
            if r.status_code in (403, 451):
                print(f"  {url.split('?')[0]} refused ({r.status_code}) - Local Now is US-only")
                return None
        except requests.RequestException:
            pass
        time.sleep(2 * (i + 1))
    return None


# ---------------------------------------------------------------------------
# Session: token, API host and market from the home page
# ---------------------------------------------------------------------------

RC = {}


def open_session():
    api, dma, market = API_DEFAULT, DEFAULT_DMA, DEFAULT_MARKET
    r = get(HOME, headers={"Accept": "text/html"})
    m = re.search(r'<script id="__NEXT_DATA__"[^>]*>(.*?)</script>', r.text, re.S) if r else None
    if not m:
        print("Home page gave no session data - using the public feed without a token")
        return api, dma, market
    try:
        nd = json.loads(m.group(1))
    except ValueError:
        return api, dma, market
    rc = nd.get("runtimeConfig") or (nd.get("props") or {}).get("runtimeConfig") or {}
    tok = rc.get("DSP_TOKEN")
    if isinstance(tok, str):
        try:
            tok = json.loads(tok).get("token")
        except ValueError:
            pass
    elif isinstance(tok, dict):
        tok = tok.get("token")
    if tok:
        S.headers["x-access-token"] = tok
    api = (rc.get("DSP_API_URL") or api).rstrip("/")
    if not api.startswith("http"):
        api = "https://" + api
    ck = json.dumps(nd)
    mk = re.search(r'"_ln_myMarket"\s*:\s*"([^"]+)"', ck)
    if mk:
        try:
            v = json.loads(html.unescape(requests.utils.unquote(mk.group(1))))
            dma = str(v.get("dma") or v.get("DMA") or dma)
            market = v.get("market") or v.get("name") or market
        except (ValueError, AttributeError):
            pass
    for k, v in rc.items():                                    # key for Local Now's city search
        if isinstance(v, str) and "KEY" in k.upper() and "TOKEN" not in k.upper() and len(v) > 10:
            RC["city_key"] = v
            break
    print(f"Session: token {'yes' if tok else 'no'}, market {market} (DMA {dma})")
    return api, dma, market


# ---------------------------------------------------------------------------
# Channels, links, guide
# ---------------------------------------------------------------------------

def fetch_feed(api, dma, market):
    r = get(f"{api}/live/epg/US/website", params={"dma": dma, "market": market}) \
        or get(f"{api}/live/epg/US/website")
    if not r:
        raise RuntimeError("Local Now channel feed unavailable")
    chans = {}
    for c in r.json().get("channels") or []:
        if (c.get("subscription_access") or {}).get("unlocked") is False:
            continue                                          # paid channel
        cid = c.get("_id")
        if not cid:
            continue
        if cid in chans:                                       # the feed repeats some channels
            chans[cid]["program"] += c.get("program") or []
            continue
        chans[cid] = c
    return chans


def group_of(c):
    for g in (c.get("genres") or []) + (c.get("category") or []):
        name = g.get("name") if isinstance(g, dict) else g
        if isinstance(name, str) and name.strip() and name.strip().lower() not in PROMO_GENRES:
            return re.sub(r"\bAnd\b", "and", name.strip())
    return "Entertainment"


def resolve(api, c):
    vid = c.get("video_id") or c.get("_id")
    slug = c.get("slug") or ""
    r = get(f"{api}/video/play/{vid}/1920/1080", tries=2, params={
        "page_url": f"https://localnow.com/channels/{slug}",   # requests encodes it once
        "device_devicetype": "desktop_web", "app_version": "0.0.0",
        "app_bundle": "web.localnow", "ccpa_us_privacy": "1YNY"})
    if not r:
        return None
    try:
        j = r.json()
    except ValueError:
        return None
    return j.get("video_m3u8") or j.get("session_m3u8")


def apsattv_channels():
    """{LN_id: {name, logo, group, url}} from the apsattv playlist (city channels + fallback links)."""
    r = get(APSATTV_M3U)
    out = {}
    if not r:
        print("apsattv playlist unavailable this run")
        return out
    lines = r.text.splitlines()
    for i, ln in enumerate(lines):
        if not ln.startswith("#EXTINF") or i + 1 >= len(lines):
            continue
        tid = re.search(r'tvg-id="([^"]+)"', ln)
        url = lines[i + 1].strip()
        if not tid or not url.startswith("http"):
            continue
        grp = re.search(r'group-title="([^"]*)"', ln)
        out[tid.group(1)] = {"name": ln.rsplit(",", 1)[-1].strip(),
                             "logo": (re.search(r'tvg-logo="([^"]*)"', ln) or [None, ""])[1],
                             "group": (grp.group(1).split(":")[-1].strip() if grp else ""),
                             "url": url}
    return out


# ---------------------------------------------------------------------------
# Guide: house style + rolling merge
# ---------------------------------------------------------------------------

def xt(ts):
    return datetime.fromtimestamp(int(ts), timezone.utc).strftime("%Y%m%d%H%M%S +0000")


def ts_of(s):
    try:
        return int(datetime.strptime(s[:14], "%Y%m%d%H%M%S").replace(tzinfo=timezone.utc).timestamp())
    except (TypeError, ValueError):
        return None


_EP_ONLY = re.compile(r"^\s*(episode|ep\.?)\s*\d+\s*$", re.I)
_ACRONYMS = {"USA", "NBA", "UFC", "WWE", "CNN", "ABC", "FOX", "NHL", "MLB", "PBS", "UK", "US", "LA", "NY",
             "DIY", "HGTV", "ESPN", "NCAA", "AEW", "PGA", "MMA", "II", "III", "IV", "OK"}
_KW_WORDS = set("""WAKE WITH KIDS KEEP WEEK WILD WEST WHAT WHEN WILL KING KNOW WORK WINS WINE WISH WORD WALK WANT
WARS WAYS WEAR WELL WERE WIDE WIFE WIND WISE WOLF WOOD KILL KISS KNEW KICK KIND WAIT WALL WARM WASH WAVE WHO WHY WAY
WAR WIN WON WOW KEY KID WAS WHOM WHOS WHEW WEB WED WET WRAP WIRE KNOT KNIT KITE KILN WAGE WAKES WALKS WEEKS KINGS
KIDS WOKE WORE WORN WRIT WREN WHIM WHIP WHAM WARD WART WILT KALE KARMA KEEN KEPT KERN KIRK""".split())
_SMALL = {"a", "an", "and", "as", "at", "but", "by", "for", "in", "nor", "of", "on", "or", "the", "to", "vs", "with"}


def tidy(s):
    s = re.sub(r"\s*--\s*", " — ", (s or "").strip())
    return re.sub(r"\s+", " ", s)


def unshout(t):
    """No block capitals: a fully upper-case title becomes title case (short acronyms kept)."""
    letters = [ch for ch in t if ch.isalpha()]
    if len(letters) < 5 or not all(ch.isupper() for ch in letters):
        return t
    def word(i, w):
        core = re.sub(r"[^A-Za-z]", "", w)
        if (core in _ACRONYMS or (2 <= len(core) <= 4 and not re.search(r"[AEIOUY]", core))
                or (re.fullmatch(r"[KW][A-Z]{2,3}", core) and core not in _KW_WORDS)):     # NFL, CBS, ESPN, station call letters
            return w
        w = w.lower()
        return w if (i and w in _SMALL) else w[:1].upper() + w[1:]
    return " ".join(word(i, w) for i, w in enumerate(t.split(" ")))


def end_punct(d):
    d = d.rstrip()
    return d if not d or d[-1] in ".!?…\"')”’" else d + "."


_SE_IN = re.compile(r"\bS(\d{1,2})\s*:?\s*E(\d{1,4})\b", re.I)
_RATING_TAG = re.compile(r"\s*\((?:TV|NR|PG|G|R|NC)-?[A-Z0-9]*\)\s*$")
_EP_PREFIX = re.compile(r"^T?Episode\s*\d+\s*[-–:]\s*", re.I)


def split_title(t):
    """Season/episode written inside a title -> (show, season, episode, rest).
    'Fridays - S1:E3 - The Clash'              -> Fridays, 1, 3, The Clash
    'Guns & Gear - Flash and Bang - S15E1'      -> Guns & Gear, 15, 1, Flash and Bang
    'Wanted Dead or Alive S1E22 ,Competition'  -> Wanted Dead or Alive, 1, 22, Competition
    'S1E5 Capture & Conquer'                   -> Capture & Conquer, 1, 5, ''"""
    m = _SE_IN.search(t)
    if not m:
        return t, None, None, ""
    before = t[:m.start()].strip(" -–:,")
    after = _RATING_TAG.sub("", t[m.end():]).strip(" -–:,")
    after = _EP_PREFIX.sub("", after)
    if not before:                                             # 'S1E5 Capture & Conquer'
        before, after = after, ""
    parts = [x.strip() for x in re.split(r"\s+[-–]\s+", before) if x.strip()]
    show, rest = parts[0], parts[1:]                           # 'Guns & Gear - Flash and Bang'
    rest += [x.strip() for x in re.split(r"\s+[-–]\s+", after) if x.strip()]
    return show, int(m.group(1)), int(m.group(2)), ": ".join(rest)


def programme(cid, p, cat):
    try:
        a, b = int(float(p.get("starts_at"))), int(float(p.get("ends_at")))
    except (TypeError, ValueError):
        return None
    if b <= a:
        return None
    raw_title, ts, te, tsub = split_title(tidy(p.get("program_title")))
    title = unshout(raw_title) or "Unknown"
    el = ET.Element("programme", {"start": xt(a), "stop": xt(b), "channel": cid})
    ET.SubElement(el, "title", {"lang": "en"}).text = title
    s, e = p.get("season"), p.get("episode")
    # Local Now uses season 0 for "no season": its episode number is then just a running
    # count (Reuters 60 "S00 E02", TMZ "S00 E79"), so S/E is only shown with a real season.
    s = s if isinstance(s, int) and s > 0 else None
    e = e if isinstance(e, int) and e > 0 else None
    if ts and te:                                              # S/E written in the title wins
        s, e = ts, te
    sub = unshout(tidy(p.get("episode_title"))) or unshout(tsub)
    if sub and (sub.lower() == title.lower() or (e and _EP_ONLY.match(sub))):
        sub = ""
    if isinstance(p.get("part"), int) and p["part"] > 0:
        sub = (sub + ": " if sub else "") + f"Part {p['part']}"
    if sub:
        ET.SubElement(el, "sub-title", {"lang": "en"}).text = sub
    desc = end_punct(tidy(p.get("program_description")))
    if desc:
        ET.SubElement(el, "desc", {"lang": "en"}).text = desc
    if cat:
        ET.SubElement(el, "category", {"lang": "en"}).text = cat
    if s and e:
        ET.SubElement(el, "episode-num", {"system": "xmltv_ns"}).text = f"{s - 1}.{e - 1}."
        ET.SubElement(el, "episode-num", {"system": "onscreen"}).text = f"S{s:02d} E{e:02d}"
    return el


def restyle(p):
    """Bring programmes kept from earlier runs up to today's rules."""
    for en in p.findall("episode-num"):
        if en.get("system") == "onscreen" and (en.text or "").startswith("S00"):
            for x in p.findall("episode-num"):
                p.remove(x)
            break
    for c in p.findall("category"):
        if c.text in NEWS_GROUPS:
            c.text = "News"
    return p


def previous_guide():
    """{channel: [<programme>]} from the last run's guide."""
    out = {}
    try:
        with gzip.open(EPG_FILE, "rt", encoding="utf-8") as f:
            root = ET.fromstring(f.read())
    except (OSError, ET.ParseError):
        return out
    for p in root.findall("programme"):
        out.setdefault(p.get("channel"), []).append(p)
    return out


def merge_guide(new, old, now):
    """New programmes win; old ones fill in where new has nothing. Then trim overlaps and
    close small gaps, and drop anything that ended more than KEEP_PAST_H ago."""
    out = {}
    for cid in set(new) | set(old):
        fresh = sorted(new.get(cid, []), key=lambda p: p.get("start"))
        spans = [(ts_of(p.get("start")), ts_of(p.get("stop"))) for p in fresh]
        keep = list(fresh)
        for p in old.get(cid, []):
            a, b = ts_of(p.get("start")), ts_of(p.get("stop"))
            if a is None or b is None or b < now - KEEP_PAST_H * 3600:
                continue
            if not any(a < y and b > x for x, y in spans):         # doesn't clash with fresh data
                keep.append(p)
        keep.sort(key=lambda p: p.get("start"))
        clean = []
        for p in keep:
            if clean:
                prev = clean[-1]
                pa, pb, a = ts_of(prev.get("start")), ts_of(prev.get("stop")), ts_of(p.get("start"))
                if a <= pa:
                    continue                                   # same slot twice
                if a < pb or 0 < a - pb <= GAP_CLOSE_S:
                    prev.set("stop", p.get("start"))           # trim overlap / close small gap
            clean.append(p)
        if clean:
            out[cid] = clean
    return out


def build_epg(channels, guide):
    out = ['<?xml version="1.0" encoding="UTF-8"?>', "<tv>"]
    for cid, ch in channels.items():                            # all channels first, then programmes
        el = ET.Element("channel", {"id": cid})
        ET.SubElement(el, "display-name").text = ch["name"]
        if ch.get("logo"):
            ET.SubElement(el, "icon", {"src": ch["logo"]})
        out.append(ET.tostring(el, encoding="unicode"))
    n = 0
    for cid in channels:
        for p in guide.get(cid, []):
            out.append(ET.tostring(restyle(p), encoding="unicode").strip()); n += 1
    out.append("</tv>")
    return "\n".join(out) + "\n", n


def esc(s):
    return str(s).replace('"', "'").replace("\n", " ").strip()


def build_m3u(channels):
    lines = [f'#EXTM3U url-tvg="{EPG_RAW_URL}"']
    for cid, ch in sorted(channels.items(), key=lambda kv: (kv[1]["group"] == CITY_GROUP,
                                                             kv[1]["group"].lower(), kv[1]["name"].lower())):
        lines.append(f'#EXTINF:-1 tvg-id="{cid}" tvg-name="{esc(ch["name"])}" tvg-logo="{esc(ch.get("logo", ""))}" '
                     f'group-title="{esc(ch["group"])}",{esc(ch["name"])}')
        lines.append(ch["url"])
    return "\n".join(lines) + "\n"


# ---------------------------------------------------------------------------
# Other markets: their local stations, filed under More Cities
# ---------------------------------------------------------------------------

def _feed_strict(api, dma, market):
    """The feed for exactly this market (no fallback), or {}."""
    r = get(f"{api}/live/epg/US/website", tries=2, params={"dma": dma, "market": market})
    if not r:
        return {}
    try:
        chans = r.json().get("channels") or []
    except ValueError:
        return {}
    return {c["_id"]: c for c in chans
            if c.get("_id") and (c.get("subscription_access") or {}).get("unlocked") is not False}


def _find(obj, want):
    """First value whose key matches `want` (a regex), anywhere in a JSON reply."""
    if isinstance(obj, dict):
        for k, v in obj.items():
            if re.fullmatch(want, k, re.I) and isinstance(v, (str, int)) and str(v).strip():
                return str(v)
        obj = list(obj.values())
    if isinstance(obj, list):
        for v in obj:
            hit = _find(v, want)
            if hit:
                return hit
    return None


def _market_codes(city, state, dma):
    """Local Now's market name for a city: from its city search if we have its key,
    otherwise the pattern New York uses (state + city, e.g. caLosAngeles)."""
    guess = state + re.sub(r"[^A-Za-z]", "", city.title())
    if RC.get("city_key"):
        r = get(CITY_SEARCH, tries=1, params={"text": city}, headers={"x-api-key": RC["city_key"]})
        try:
            j = r.json() if r else None
        except ValueError:
            j = None
        if j:
            return (_find(j, r"dma(code|id)?") or str(dma)), (_find(j, r"market(name|key|id)?") or guess)
    return str(dma), guess


def other_markets(api, home_ids, now):
    """{feed id: channel} for local stations that only show up in other markets."""
    try:
        state = json.load(open(MARKETS_FILE, encoding="utf-8"))
    except (OSError, ValueError):
        state = {}
    good = state.get("good") or []
    if not state or time.gmtime(now).tm_hour == DISCOVER_HOUR_UTC:
        print(f"Looking for local stations in {len(MARKETS)} other markets...")
        good = []
        for city, st, dma in MARKETS:
            d, m = _market_codes(city, st, dma)
            ids = set(_feed_strict(api, d, m))
            new = ids - home_ids
            if new:
                good.append([city, d, m])
                print(f"  {city}: {len(new)} extra stations (market {m}, DMA {d})")
            time.sleep(0.5)
        if not good:
            print("  no other market added anything (Local Now may ignore the market we ask for)")
        state = {"good": good, "checked": now}
        with open(MARKETS_FILE, "w", encoding="utf-8") as f:
            json.dump(state, f, indent=1)
    extra = {}
    for city, d, m in good:
        for fid, c in _feed_strict(api, d, m).items():
            if fid not in home_ids and fid not in extra:
                c["_city"] = city
                extra[fid] = c
    if good:
        print(f"Other markets: {len(extra)} extra local stations from {len(good)} markets")
    return extra


# ---------------------------------------------------------------------------
# Status page (status.json for PlexTV's status.html, Local Now tab)
# ---------------------------------------------------------------------------

def write_status(channels, guide, src):
    try:
        from status_page import update_status, epg_stats
    except ImportError:
        print("status_page.py missing - status page skipped"); return
    rows = [{"id": cid, "name": ch["name"], "logo": ch.get("logo") or "", "group": ch["group"],
             "status": "free", "detail": "" if cid in guide else "No listings this run"}
            for cid, ch in channels.items()]
    iso = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    notes = [f"{len(channels):,} channels: {src['own']:,} with Local Now's own links"
             + (f", {src['apsattv']} via apsattv" if src["apsattv"] else "")
             + (f", {src['last run']} kept from the last run" if src["last run"] else ""),
             f"{len(guide):,} channels with listings (rolling guide, refreshed hourly)",
             "Some channels need a US VPN, some don't"]
    health = {"repo": "s-digweed/LN", "every_h": 1, "m3u_updated": iso, "epg_updated": iso, "notes": notes}
    health.update(epg_stats(EPG_FILE))
    update_status("Local Now", {"us": {"name": "United States", "channels": rows}},
                  "status.json", "status_state.json", health=health)


# ---------------------------------------------------------------------------

def main():
    now = int(time.time())
    api, dma, market = open_session()
    feed = fetch_feed(api, dma, market)
    print(f"Feed: {len(feed)} free channels")
    try:
        feed.update(other_markets(api, set(feed), now))
    except Exception as e:                                     # a bonus; never block the main feed
        print(f"Other markets skipped: {e}")
    aps = apsattv_channels()
    try:
        links = json.load(open(LINKS_FILE, encoding="utf-8"))
    except (OSError, ValueError):
        links = {}

    with ThreadPoolExecutor(max_workers=WORKERS) as ex:
        own = dict(zip(feed, ex.map(lambda c: resolve(api, c), feed.values())))

    channels, src = {}, {"own": 0, "apsattv": 0, "last run": 0, "none": 0}
    new_guide = {}
    for fid, c in feed.items():
        cid = "LN_" + fid
        url = own.get(fid)
        how = "own" if url else None
        if not url and aps.get(cid):
            url, how = aps[cid]["url"], "apsattv"
        if not url and links.get(cid):
            url, how = links[cid], "last run"
        if not url:
            src["none"] += 1
            continue
        src[how] += 1
        name = tidy(c.get("name")) or cid
        grp = group_of(c)
        if c.get("_city") and grp == "My City":                # another market's locals
            grp = CITY_GROUP
        channels[cid] = {"name": name, "logo": c.get("logo") or (aps.get(cid) or {}).get("logo", ""),
                         "group": grp, "url": url}
        cat = "News" if grp in NEWS_GROUPS else grp            # city/local channels: a real genre
        progs = [x for x in (programme(cid, p, cat) for p in c.get("program") or []) if x is not None]
        if progs:
            new_guide[cid] = progs
    cities = 0
    for cid, a in aps.items():                                 # city channels, as they are today
        if cid not in channels and a["group"] == CITY_GROUP:
            channels[cid] = {"name": a["name"], "logo": a["logo"], "group": CITY_GROUP, "url": a["url"]}
            cities += 1
    if not channels:
        raise RuntimeError("no channels this run")
    for cid, ch in channels.items():
        links[cid] = ch["url"]

    guide = merge_guide(new_guide, previous_guide(), now)
    epg, n_prog = build_epg(channels, guide)
    with open(M3U_FILE, "w", encoding="utf-8") as f:
        f.write(build_m3u(channels))
    with gzip.open(EPG_FILE, "wt", encoding="utf-8") as f:
        f.write(epg)
    with open(LINKS_FILE, "w", encoding="utf-8") as f:
        json.dump(links, f)

    try:
        write_status(channels, guide, src)
    except Exception as e:                                     # the playlist matters more
        print(f"status page skipped: {e}")

    ahead = [max(ts_of(p.get("stop")) for p in g) - now for g in guide.values()]
    print(f"Links: {src['own']} own, {src['apsattv']} from apsattv, {src['last run']} from the last run, "
          f"{src['none']} with no link (left out) | {cities} city channels carried over")
    print(f"Wrote {M3U_FILE} ({len(channels)} channels) and {EPG_FILE} ({n_prog} programmes, "
          f"{len(guide)} channels with listings; guide reaches "
          f"{(sorted(ahead)[len(ahead) // 2] / 3600 if ahead else 0):.1f} h ahead on a typical channel)")


if __name__ == "__main__":
    try:
        main()
    except Exception as e:
        print(f"ERROR: {e}\nLeaving the previous files untouched.")
        sys.exit(1)
