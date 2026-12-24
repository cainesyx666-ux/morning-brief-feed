#!/usr/bin/env python3
"""Daily Morning Briefing Raw News Fetcher - Cloud / GitHub Actions Edition (Python 3.9+ stdlib only).

Covers all 64 tracked outlets with automatic Google News site-restricted RSS fallback
whenever a direct RSS/API/HTML endpoint is blocked (e.g., HTTP 403 on cloud IPs) or down.
"""

import concurrent.futures
import datetime
import email.utils
import html
import json
import re
import ssl
import urllib.parse
import urllib.request
import xml.etree.ElementTree as ET
from pathlib import Path

BASE_DIR = Path(__file__).resolve().parent
STATE_FILE = BASE_DIR / "last_run.json"
OUTPUT_FILE = BASE_DIR / "daily_raw_news.md"

JST = datetime.timezone(datetime.timedelta(hours=9), name="JST")

HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
        "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/128.0.0.0 Safari/537.36"
    ),
    "Accept": "application/rss+xml, application/xml, text/xml, text/html, application/json, */*",
    "Accept-Language": "zh-CN,zh;q=0.9,fr-FR;q=0.8,fr;q=0.8,en-US;q=0.7,en;q=0.6",
}

SOURCES = [
    # 原有第一部分 (8)
    {"part": "第一部分", "name": "晚点LatePost", "type": "html", "urls": ["https://www.latepost.com/"], "base_url": "https://www.latepost.com", "paywall": False, "lang": "zh"},
    {"part": "第一部分", "name": "财新网", "type": "html", "urls": ["https://m.caixin.com/m/"], "base_url": "https://m.caixin.com", "paywall": True, "lang": "zh", "fallback_domain": "caixin.com"},
    {"part": "第一部分", "name": "The Verge", "type": "rss", "urls": ["https://www.theverge.com/rss/index.xml"], "paywall": False, "lang": "en"},
    {"part": "第一部分", "name": "SCMP", "type": "rss", "urls": ["https://www.scmp.com/rss/91/feed", "https://www.scmp.com/rss/4/feed"], "paywall": True, "lang": "en"},
    {"part": "第一部分", "name": "Techmeme", "type": "rss", "urls": ["https://www.techmeme.com/feed.xml"], "paywall": False, "lang": "en"},
    {"part": "第一部分", "name": "Gizmodo", "type": "rss", "urls": ["https://gizmodo.com/feed"], "paywall": False, "lang": "en"},
    {"part": "第一部分", "name": "财联社", "type": "cls_api", "urls": ["https://www.cls.cn/nodeapi/telegraphList?app=CailianpressWeb&os=web&sv=7.7.5&rn=50"], "paywall": False, "lang": "zh", "fallback_domain": "cls.cn"},
    {"part": "第一部分", "name": "NewsToday", "type": "html", "urls": ["https://pwpnotif.com/static/wall.html"], "base_url": "https://pwpnotif.com", "paywall": False, "lang": "zh"},
    # 原有第二部分 (5)
    {"part": "第二部分", "name": "Bloomberg", "type": "rss", "urls": ["https://feeds.bloomberg.com/markets/news.rss", "https://feeds.bloomberg.com/politics/news.rss", "https://feeds.bloomberg.com/technology/news.rss"], "paywall": True, "lang": "en", "fallback_domain": "bloomberg.com"},
    {"part": "第二部分", "name": "Reuters", "type": "rss", "urls": ["https://news.google.com/rss/search?q=site:reuters.com+when:2d&hl=en-US&gl=US&ceid=US:en"], "paywall": False, "lang": "en"},
    {"part": "第二部分", "name": "Axios", "type": "rss", "urls": ["https://api.axios.com/feed/"], "paywall": False, "lang": "en", "fallback_domain": "axios.com"},
    {"part": "第二部分", "name": "The Guardian US", "type": "rss", "urls": ["https://www.theguardian.com/us/rss"], "paywall": False, "lang": "en"},
    {"part": "第二部分", "name": "Business Insider", "type": "rss", "urls": ["https://feeds.businessinsider.com/custom/all"], "paywall": False, "lang": "en", "fallback_domain": "businessinsider.com"},
    # 原有第三部分 (5)
    {"part": "第三部分", "name": "Fox News", "type": "rss", "urls": ["https://moxie.foxnews.com/google-publisher/latest.xml", "https://moxie.foxnews.com/google-publisher/politics.xml"], "paywall": False, "lang": "en", "fallback_domain": "foxnews.com"},
    {"part": "第三部分", "name": "Roll Call", "type": "rss", "urls": ["https://rollcall.com/feed/"], "paywall": False, "lang": "en"},
    {"part": "第三部分", "name": "Politico", "type": "rss", "urls": ["https://rss.politico.com/politics-news.xml", "https://rss.politico.com/congress.xml"], "paywall": False, "lang": "en", "fallback_domain": "politico.com"},
    {"part": "第三部分", "name": "WSJ", "type": "rss", "urls": ["https://feeds.content.dowjones.io/public/rss/RSSWorldNews", "https://feeds.content.dowjones.io/public/rss/RSSMarketsMain", "https://feeds.content.dowjones.io/public/rss/RSSWSJD"], "paywall": True, "lang": "en", "fallback_domain": "wsj.com"},
    {"part": "第三部分", "name": "Jacobin", "type": "rss", "urls": ["https://jacobin.com/feed/"], "paywall": False, "lang": "en"},
    # 新增第一部分：美媒与防务/海事/网安 (23)
    {"part": "新增第一部分（美媒与防务/海事/网安）", "name": "华盛顿邮报", "type": "rss", "urls": ["https://news.google.com/rss/search?q=site:washingtonpost.com+when:2d&hl=en-US&gl=US&ceid=US:en"], "paywall": True, "lang": "en"},
    {"part": "新增第一部分（美媒与防务/海事/网安）", "name": "USNI News", "type": "rss", "urls": ["https://news.usni.org/feed"], "paywall": False, "lang": "en"},
    {"part": "新增第一部分（美媒与防务/海事/网安）", "name": "Navy Times", "type": "rss", "urls": ["https://www.navytimes.com/feed/"], "paywall": False, "lang": "en"},
    {"part": "新增第一部分（美媒与防务/海事/网安）", "name": "The Maritime Executive", "type": "rss", "urls": ["https://maritime-executive.com/articles.rss"], "paywall": False, "lang": "en"},
    {"part": "新增第一部分（美媒与防务/海事/网安）", "name": "gCaptain", "type": "rss", "urls": ["https://gcaptain.com/feed/"], "paywall": False, "lang": "en"},
    {"part": "新增第一部分（美媒与防务/海事/网安）", "name": "MarineLink", "type": "rss", "urls": ["https://www.marinelink.com/news/rss"], "paywall": False, "lang": "en"},
    {"part": "新增第一部分（美媒与防务/海事/网安）", "name": "Breaking Defense", "type": "rss", "urls": ["https://breakingdefense.com/feed/"], "paywall": False, "lang": "en"},
    {"part": "新增第一部分（美媒与防务/海事/网安）", "name": "Defense News", "type": "rss", "urls": ["https://www.defensenews.com/feed/"], "paywall": False, "lang": "en"},
    {"part": "新增第一部分（美媒与防务/海事/网安）", "name": "Defense One", "type": "rss", "urls": ["https://www.defenseone.com/rss/all/"], "paywall": False, "lang": "en"},
    {"part": "新增第一部分（美媒与防务/海事/网安）", "name": "The War Zone / TWZ", "type": "rss", "urls": ["https://www.twz.com/feed"], "paywall": False, "lang": "en"},
    {"part": "新增第一部分（美媒与防务/海事/网安）", "name": "Inside Defense", "type": "rss", "urls": ["https://insidedefense.com/rss.xml"], "paywall": True, "lang": "en"},
    {"part": "新增第一部分（美媒与防务/海事/网安）", "name": "Defense Daily", "type": "rss", "urls": ["https://www.defensedaily.com/feed/"], "paywall": True, "lang": "en"},
    {"part": "新增第一部分（美媒与防务/海事/网安）", "name": "Air & Space Forces Magazine", "type": "rss", "urls": ["https://www.airandspaceforces.com/feed/"], "paywall": False, "lang": "en"},
    {"part": "新增第一部分（美媒与防务/海事/网安）", "name": "Army Times", "type": "rss", "urls": ["https://www.armytimes.com/feed/"], "paywall": False, "lang": "en"},
    {"part": "新增第一部分（美媒与防务/海事/网安）", "name": "Air Force Times", "type": "rss", "urls": ["https://www.airforcetimes.com/feed/"], "paywall": False, "lang": "en"},
    {"part": "新增第一部分（美媒与防务/海事/网安）", "name": "Marine Corps Times", "type": "rss", "urls": ["https://www.marinecorpstimes.com/feed/"], "paywall": False, "lang": "en"},
    {"part": "新增第一部分（美媒与防务/海事/网安）", "name": "C4ISRNET", "type": "rss", "urls": ["https://www.c4isrnet.com/feed/"], "paywall": False, "lang": "en"},
    {"part": "新增第一部分（美媒与防务/海事/网安）", "name": "DefenseScoop", "type": "rss", "urls": ["https://defensescoop.com/feed/"], "paywall": False, "lang": "en"},
    {"part": "新增第一部分（美媒与防务/海事/网安）", "name": "Federal News Network", "type": "rss", "urls": ["https://federalnewsnetwork.com/feed/"], "paywall": False, "lang": "en"},
    {"part": "新增第一部分（美媒与防务/海事/网安）", "name": "The Cipher Brief", "type": "rss", "urls": ["https://www.thecipherbrief.com/feeds/feed.rss"], "paywall": True, "lang": "en"},
    {"part": "新增第一部分（美媒与防务/海事/网安）", "name": "CyberScoop", "type": "rss", "urls": ["https://cyberscoop.com/feed/"], "paywall": False, "lang": "en"},
    {"part": "新增第一部分（美媒与防务/海事/网安）", "name": "The Record", "type": "rss", "urls": ["https://therecord.media/feed"], "paywall": False, "lang": "en"},
    {"part": "新增第一部分（美媒与防务/海事/网安）", "name": "Stars and Stripes", "type": "rss", "urls": ["https://news.google.com/rss/search?q=site:stripes.com+when:2d&hl=en-US&gl=US&ceid=US:en"], "paywall": False, "lang": "en"},
    # 新增第二部分：法国媒体 (22)
    {"part": "新增第二部分（法国媒体）", "name": "Le Journal du Dimanche（星期日报）", "type": "rss", "urls": ["https://news.google.com/rss/search?q=site:lejdd.fr+when:2d&hl=fr&gl=FR&ceid=FR:fr"], "paywall": True, "lang": "fr"},
    {"part": "新增第二部分（法国媒体）", "name": "CNews（法国新闻电视台）", "type": "rss", "urls": ["https://news.google.com/rss/search?q=site:cnews.fr+when:2d&hl=fr&gl=FR&ceid=FR:fr"], "paywall": False, "lang": "fr"},
    {"part": "新增第二部分（法国媒体）", "name": "Le Monde（世界报）", "type": "rss", "urls": ["https://www.lemonde.fr/rss/une.xml", "https://www.lemonde.fr/rss/en_continu.xml"], "paywall": True, "lang": "fr"},
    {"part": "新增第二部分（法国媒体）", "name": "Le Figaro（费加罗报）", "type": "rss", "urls": ["https://www.lefigaro.fr/rss/figaro_actualites.xml"], "paywall": True, "lang": "fr"},
    {"part": "新增第二部分（法国媒体）", "name": "L'Express（快报）", "type": "rss", "urls": ["https://news.google.com/rss/search?q=site:lexpress.fr+when:2d&hl=fr&gl=FR&ceid=FR:fr"], "paywall": True, "lang": "fr"},
    {"part": "新增第二部分（法国媒体）", "name": "La Croix（十字架报）", "type": "rss", "urls": ["https://www.la-croix.com/feeds/rss/site.xml"], "paywall": True, "lang": "fr"},
    {"part": "新增第二部分（法国媒体）", "name": "BFMTV", "type": "rss", "urls": ["https://www.bfmtv.com/rss/news-24-7/", "https://www.bfmtv.com/rss/international/"], "paywall": False, "lang": "fr"},
    {"part": "新增第二部分（法国媒体）", "name": "LCI（法国新闻频道 / TF1 Info）", "type": "rss", "urls": ["https://news.google.com/rss/search?q=site:tf1info.fr+when:2d&hl=fr&gl=FR&ceid=FR:fr"], "paywall": False, "lang": "fr"},
    {"part": "新增第二部分（法国媒体）", "name": "LCP（法国国民议会电视台）", "type": "rss", "urls": ["https://news.google.com/rss/search?q=site:lcp.fr+when:2d&hl=fr&gl=FR&ceid=FR:fr"], "paywall": False, "lang": "fr"},
    {"part": "新增第二部分（法国媒体）", "name": "Public Sénat（法国参议院公共电视台）", "type": "rss", "urls": ["https://www.publicsenat.fr/feed"], "paywall": False, "lang": "fr"},
    {"part": "新增第二部分（法国媒体）", "name": "Le Grand Continent（大欧洲大陆）", "type": "rss", "urls": ["https://legrandcontinent.eu/fr/feed/"], "paywall": False, "lang": "fr"},
    {"part": "新增第二部分（法国媒体）", "name": "Courrier international（国际邮报）", "type": "rss", "urls": ["https://www.courrierinternational.com/feed/all/rss.xml"], "paywall": True, "lang": "fr"},
    {"part": "新增第二部分（法国媒体）", "name": "Les Échos（回声报）", "type": "rss", "urls": ["https://news.google.com/rss/search?q=site:lesechos.fr+when:2d&hl=fr&gl=FR&ceid=FR:fr"], "paywall": True, "lang": "fr"},
    {"part": "新增第二部分（法国媒体）", "name": "L'Agefi（经济与金融新闻）", "type": "rss", "urls": ["https://www.agefi.fr/index.rss"], "paywall": True, "lang": "fr"},
    {"part": "新增第二部分（法国媒体）", "name": "L'Opinion（舆论报）", "type": "rss", "urls": ["https://www.lopinion.fr/index.rss"], "paywall": True, "lang": "fr"},
    {"part": "新增第二部分（法国媒体）", "name": "Challenges（挑战）", "type": "rss", "urls": ["https://www.challenges.fr/rss.xml"], "paywall": True, "lang": "fr"},
    {"part": "新增第二部分（法国媒体）", "name": "BFM Business（BFM商业新闻）", "type": "rss", "urls": ["https://www.bfmtv.com/rss/economie/"], "paywall": False, "lang": "fr"},
    {"part": "新增第二部分（法国媒体）", "name": "Paris Match（巴黎竞赛画报）", "type": "rss", "urls": ["https://www.parismatch.com/rss/a-la-une.xml"], "paywall": False, "lang": "fr"},
    {"part": "新增第二部分（法国媒体）", "name": "La Provence（普罗旺斯报）", "type": "rss", "urls": ["https://news.google.com/rss/search?q=site:laprovence.com+when:2d&hl=fr&gl=FR&ceid=FR:fr"], "paywall": True, "lang": "fr"},
    {"part": "新增第二部分（法国媒体）", "name": "L'Insoumission（不屈法国官方媒体）", "type": "rss", "urls": ["https://news.google.com/rss/search?q=site:linsoumission.fr+when:2d&hl=fr&gl=FR&ceid=FR:fr"], "paywall": False, "lang": "fr"},
    {"part": "新增第二部分（法国媒体）", "name": "Le Média（媒体）", "type": "rss", "urls": ["https://api.lemediatv.fr/rss.xml"], "paywall": False, "lang": "fr", "fallback_domain": "lemediatv.fr"},
    {"part": "新增第二部分（法国媒体）", "name": "Libération（解放报）", "type": "rss", "urls": ["https://www.liberation.fr/arc/outboundfeeds/rss/?outputType=xml"], "paywall": True, "lang": "fr"},
    # 新增第三部分：The Guardian 英国原版 (1)
    {"part": "新增第三部分（The Guardian 英国原版）", "name": "The Guardian（英国原版）", "type": "rss", "urls": ["https://www.theguardian.com/uk/rss", "https://www.theguardian.com/world/rss"], "paywall": False, "lang": "en"},
]

PARTS = (
    "第一部分",
    "第二部分",
    "第三部分",
    "新增第一部分（美媒与防务/海事/网安）",
    "新增第二部分（法国媒体）",
    "新增第三部分（The Guardian 英国原版）",
)


def load_cutoff() -> datetime.datetime:
    now = datetime.datetime.now(datetime.timezone.utc)
    min_cutoff = now - datetime.timedelta(days=3)
    if STATE_FILE.exists():
        try:
            data = json.loads(STATE_FILE.read_text(encoding="utf-8"))
            if data.get("last_run_utc"):
                dt = datetime.datetime.fromisoformat(data["last_run_utc"])
                if dt.tzinfo is None:
                    dt = dt.replace(tzinfo=datetime.timezone.utc)
                return max(dt - datetime.timedelta(hours=1), min_cutoff)
        except Exception:
            pass
    return now - datetime.timedelta(hours=25)


def http_get(url: str, timeout: int = 20) -> bytes:
    req = urllib.request.Request(url, headers=HEADERS)
    with urllib.request.urlopen(req, timeout=timeout, context=ssl.create_default_context()) as resp:
        return resp.read()


def clean_text(raw: str, max_len: int = 280) -> str:
    if not raw:
        return ""
    text = re.sub(r"\s+", " ", re.sub(r"<[^>]+>", " ", html.unescape(raw))).strip()
    return (text[: max_len - 1].rstrip() + "…") if len(text) > max_len else text


def parse_date(val: str):
    if not val:
        return None
    val = val.strip()
    for fn in (
        email.utils.parsedate_to_datetime,
        lambda s: datetime.datetime.fromisoformat(s.replace("Z", "+00:00")),
    ):
        try:
            dt = fn(val)
            return (
                dt.replace(tzinfo=datetime.timezone.utc) if dt.tzinfo is None else dt
            ).astimezone(datetime.timezone.utc)
        except Exception:
            continue
    return None


def local_tag(tag: str) -> str:
    return tag.split("}", 1)[-1] if "}" in tag else tag


def parse_rss(xml_bytes: bytes, cutoff: datetime.datetime):
    items = []
    root = ET.fromstring(xml_bytes)
    is_atom = local_tag(root.tag).lower() == "feed"
    target = "entry" if is_atom else "item"
    for node in root.iter():
        if local_tag(node.tag) != target:
            continue
        title = link = author = summary = ""
        pub_dt = None
        for child in node:
            tag = local_tag(child.tag)
            if tag == "title" and child.text:
                title = clean_text(child.text, 200)
            elif tag == "link":
                if is_atom:
                    href = child.attrib.get("href", "")
                    if href and (not link or child.attrib.get("rel", "alternate") == "alternate"):
                        link = href
                elif child.text:
                    link = child.text.strip()
            elif tag == "author" and is_atom:
                for sub in child:
                    if local_tag(sub.tag) == "name" and sub.text:
                        author = clean_text(sub.text, 80)
            elif tag in ("creator", "author") and child.text and not author:
                author = clean_text(child.text, 80)
            elif tag in ("summary", "content", "description", "encoded") and child.text and not summary:
                summary = clean_text(child.text, 300)
            elif tag in ("published", "updated", "pubDate", "date") and child.text and pub_dt is None:
                pub_dt = parse_date(child.text)
        if title and (pub_dt is None or pub_dt >= cutoff):
            items.append({
                "title": title,
                "link": link,
                "author": author or "未署名",
                "summary": summary,
                "published": pub_dt.isoformat() if pub_dt else "",
            })
    return items


def parse_cls(raw_bytes: bytes, cutoff: datetime.datetime):
    roll = json.loads(raw_bytes.decode("utf-8", errors="replace")).get("data", {}).get("roll_data", [])
    items = []
    for entry in roll:
        ctime = entry.get("ctime")
        pub_dt = (
            datetime.datetime.fromtimestamp(ctime, tz=datetime.timezone.utc)
            if isinstance(ctime, (int, float))
            else None
        )
        if pub_dt and pub_dt < cutoff:
            continue
        content = clean_text(entry.get("content") or "", 300)
        title = clean_text(entry.get("title") or entry.get("brief") or "", 180) or (
            content[:80] + ("…" if len(content) > 80 else "")
        )
        aid = entry.get("id", "")
        if title:
            items.append({
                "title": title,
                "link": f"https://www.cls.cn/detail/{aid}" if aid else "https://m.cls.cn/",
                "author": "财联社电报",
                "summary": content,
                "published": pub_dt.isoformat() if pub_dt else "",
            })
    return items


def parse_html(raw_bytes: bytes, base_url: str):
    text = raw_bytes.decode("utf-8", errors="replace")
    seen, items = set(), []
    for m in re.finditer(r'<a[^>]+href=["\']([^"\']+)["\'][^>]*>(.*?)</a>', text, re.I | re.S):
        href, title = m.group(1).strip(), clean_text(m.group(2), 180)
        if len(title) < 8:
            continue
        href = (
            ("https:" + href)
            if href.startswith("//")
            else (base_url.rstrip("/") + href if href.startswith("/") else href)
        )
        if not href.startswith("http") or any(
            k in href.lower() for k in ("javascript:", "mailto:", "login", "register", "privacy")
        ):
            continue
        if (title, href) in seen:
            continue
        seen.add((title, href))
        items.append({"title": title, "link": href, "author": "未署名", "summary": "", "published": ""})
        if len(items) >= 35:
            break
    return items


def build_google_news_fallback(src: dict) -> str:
    domain = src.get("fallback_domain")
    if not domain:
        host = urllib.parse.urlparse(src["urls"][0]).netloc.lower()
        if "news.google.com" in host:
            return ""
        domain = host.removeprefix("www.").removeprefix("feeds.").removeprefix("api.").removeprefix("m.")
    lang = src.get("lang", "en")
    if lang == "fr":
        params = "hl=fr&gl=FR&ceid=FR:fr"
    elif lang == "zh":
        params = "hl=zh-CN&gl=CN&ceid=CN:zh-Hans"
    else:
        params = "hl=en-US&gl=US&ceid=US:en"
    return f"https://news.google.com/rss/search?q=site:{domain}+when:2d&{params}"


def fetch_source(src: dict, cutoff: datetime.datetime):
    all_items, errors, seen = [], [], set()
    used_fallback = False

    for url in src["urls"]:
        try:
            raw = http_get(url)
            if src["type"] == "rss":
                parsed = parse_rss(raw, cutoff)
            elif src["type"] == "cls_api":
                parsed = parse_cls(raw, cutoff)
            else:
                parsed = parse_html(raw, src.get("base_url", url))
            for it in parsed:
                key = it["link"] or it["title"]
                if key not in seen:
                    seen.add(key)
                    all_items.append(it)
        except Exception as exc:
            errors.append(f"{url} -> {exc}")

    # Cloud IP resilience: if direct fetch failed with errors and yielded 0 items, fallback to Google News RSS
    if not all_items and errors:
        gn_url = build_google_news_fallback(src)
        if gn_url:
            try:
                raw = http_get(gn_url)
                for it in parse_rss(raw, cutoff):
                    key = it["link"] or it["title"]
                    if key not in seen:
                        seen.add(key)
                        all_items.append(it)
                if all_items:
                    used_fallback = True
            except Exception as exc:
                errors.append(f"fallback {gn_url} -> {exc}")

    return {
        "part": src["part"],
        "name": src["name"],
        "paywall": src["paywall"],
        "items": all_items,
        "errors": [] if used_fallback else errors,
        "used_fallback": used_fallback,
    }


def main():
    now = datetime.datetime.now(datetime.timezone.utc)
    jst_now = now.astimezone(JST)
    cutoff = load_cutoff()
    with concurrent.futures.ThreadPoolExecutor(max_workers=14) as pool:
        results = [f.result() for f in [pool.submit(fetch_source, s, cutoff) for s in SOURCES]]

    unavailable = [r for r in results if not r["items"] and r["errors"]]
    fallback_names = [r["name"] for r in results if r["used_fallback"]]
    lines = [
        f"# 每日原始新闻汇总（抓取时间：{jst_now.strftime('%Y-%m-%d %H:%M:%S %Z')}）",
        f"- 检索起点（UTC）：{cutoff.strftime('%Y-%m-%d %H:%M:%S UTC')}",
        f"- 来源总数：{len(SOURCES)}，成功获取条目来源数：{sum(1 for r in results if r['items'])}",
    ]
    if fallback_names:
        lines.append(f"- 启用云端备用索引（Google News RSS）来源：{', '.join(fallback_names)}")
    lines.append("")

    if unavailable:
        lines.append("## 不可用或抓取失败来源")
        lines.extend(f"- **{r['name']}**（{r['part']}）：{'; '.join(r['errors'])}" for r in unavailable)
        lines.append("")

    for part in PARTS:
        lines.append(f"## {part}")
        for r in results:
            if r["part"] != part:
                continue
            lines.append(f"### {r['name']}{'（付费墙：仅报标题）' if r['paywall'] else ''}")
            if not r["items"]:
                msg = f"本次不可用：{'; '.join(r['errors'])}" if r["errors"] else "自上次运行以来无新更新"
                lines.append(f"- *{msg}*")
                lines.append("")
                continue
            for it in r["items"]:
                title = it["title"].replace("[", "［").replace("]", "］")
                if r["paywall"]:
                    lines.append(f"- [{title}]({it['link']})")
                else:
                    pub = f" | {it['published']}" if it["published"] else ""
                    lines.append(f"- **标题**：[{title}]({it['link']})")
                    lines.append(f"  - **记者名**：{it['author']}{pub}")
                    if it["summary"]:
                        lines.append(f"  - **摘要**：{it['summary']}")
            lines.append("")

    OUTPUT_FILE.write_text("\n".join(lines), encoding="utf-8")
    STATE_FILE.write_text(json.dumps({"last_run_utc": now.isoformat()}, indent=2), encoding="utf-8")
    print(f"Wrote {OUTPUT_FILE} ({len(lines)} lines, {sum(len(r['items']) for r in results)} items).")


if __name__ == "__main__":
    main()
