"""
Business-website scraper.

Given a company website URL it crawls the homepage plus the most promising
internal pages (contact / about / team / impressum ...) and extracts:

    emails, phones, postal address, founder / owner names, social profiles
    (Facebook, Instagram, LinkedIn, X/Twitter, YouTube, TikTok, Pinterest,
    Yelp, Google Business, WhatsApp, Telegram, Threads, Snapchat),
    company name, description, logo, business hours, business type,
    founded year, contact-page URL.

Plain requests + BeautifulSoup + regex + phonenumbers. No browser, no AI, no
database. One call = one website; it is thread-safe (every call builds its
own HTTP session), so the worker pool simply runs many calls in parallel.
"""

from __future__ import annotations

import ipaddress
import json
import re
import socket
import time
from collections import Counter
from dataclasses import dataclass, field
from urllib.parse import parse_qs, unquote, urljoin, urlparse, urlunparse

import phonenumbers
import requests
from bs4 import BeautifulSoup

HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
        "(KHTML, like Gecko) Chrome/131.0 Safari/537.36"
    ),
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
    "Accept-Language": "en-US,en;q=0.9",
}

SKIP_EXT = re.compile(
    r"\.(?:jpe?g|png|gif|svg|webp|ico|bmp|tiff?|pdf|zip|rar|7z|gz|mp[34]|mov|avi|"
    r"webm|wav|ogg|docx?|xlsx?|pptx?|csv|css|js|json|xml|woff2?|ttf|eot)$",
    re.I,
)

# internal pages worth visiting, scored by keyword in URL path / link text
PAGE_KEYWORDS = [  # matched as whole words in the URL path / link text
    ("contact", 10), ("contact us", 10), ("kontakt", 10), ("impressum", 9),
    ("imprint", 9), ("legal notice", 8), ("about", 8), ("about us", 8),
    ("founder", 8), ("founders", 8), ("leadership", 7), ("team", 7),
    ("our team", 7), ("our story", 6), ("who we are", 6), ("meet the team", 6),
    ("staff", 5), ("locations?", 5), ("our people", 4), ("management", 4),
    ("history", 3), ("privacy", 2), ("privacy policy", 2), ("terms", 1),
]
_PAGE_KW_RE = [(re.compile(rf"^(?:our[ _-]|the[ _-]|meet[ _-]the[ _-])?"
                           rf"{kw.replace(' ', '[ _-]')}(?![a-z])"), w)
               for kw, w in PAGE_KEYWORDS]
GUESS_PATHS = ["/contact", "/contact-us", "/about", "/about-us"]


# --------------------------------------------------------------------------
# HTTP
# --------------------------------------------------------------------------

class FetchError(Exception):
    def __init__(self, msg: str, status: int | None = None):
        super().__init__(msg)
        self.status = status


# Status codes that mean "the site is up but refuses automated visitors".
BLOCK_STATUSES = {401, 403, 429, 503}
# Bot-challenge pages that some protections serve with HTTP 200.
_CHALLENGE_RE = re.compile(
    rb"<title>\s*(?:just a moment|attention required|access denied|"
    rb"please wait|verifying you are human|security check)", re.I)


def _is_challenge(body: bytes) -> bool:
    return len(body) < 60_000 and bool(_CHALLENGE_RE.search(body[:20_000]))


# --------------------------------------------------------------------------
# Scraping-API fallback (ScraperAPI / ScrapingBee / ZenRows / any URL template)
# Used only for sites that block direct requests: the provider fetches the
# page through its own browsers + proxy network and returns the HTML.
# --------------------------------------------------------------------------

PROVIDER_PRESETS = {
    # name: (endpoint, api-key param, default params)
    "scraperapi": ("https://api.scraperapi.com/", "api_key", "render=true"),
    "scrapingbee": ("https://app.scrapingbee.com/api/v1/", "api_key",
                    "render_js=true&premium_proxy=true"),
    "zenrows": ("https://api.zenrows.com/v1/", "apikey", "js_render=true&premium_proxy=true"),
}


@dataclass
class Provider:
    name: str                      # scraperapi | scrapingbee | zenrows | custom
    key: str = ""
    params: str = ""               # overrides the preset's default params
    url_template: str = ""         # custom: e.g. https://x.io/?key=K&url={url}
    timeout: int = 70
    max_pages: int = 4             # provider calls cost money: cap per website
    mode: str = "fallback"         # fallback | always
    extra_budget: int = 120        # extra seconds a provider-backed job may take

    @property
    def enabled(self) -> bool:
        if self.name == "custom":
            return "{url}" in self.url_template
        return self.name in PROVIDER_PRESETS and bool(self.key)

    def build(self, target: str) -> str:
        from urllib.parse import quote
        if self.name == "custom":
            return self.url_template.replace("{url}", quote(target, safe=""))
        endpoint, key_param, default = PROVIDER_PRESETS[self.name]
        params = self.params if self.params else default
        q = f"{key_param}={quote(self.key, safe='')}&url={quote(target, safe='')}"
        return f"{endpoint}?{q}" + (f"&{params.lstrip('&')}" if params else "")


def _host_is_public(host: str) -> bool:
    try:
        infos = socket.getaddrinfo(host, None)
    except socket.gaierror:
        return False
    for info in infos:
        ip = ipaddress.ip_address(info[4][0].split("%")[0])
        if (ip.is_private or ip.is_loopback or ip.is_link_local
                or ip.is_reserved or ip.is_multicast or ip.is_unspecified):
            return False
    return True


@dataclass
class Fetcher:
    timeout: int = 15
    max_bytes: int = 3_000_000
    block_private: bool = True
    deadline: float = 0.0
    session: requests.Session = field(default_factory=requests.Session)

    def __post_init__(self):
        self.session.headers.update(HEADERS)

    def time_left(self) -> float:
        return self.deadline - time.monotonic() if self.deadline else 1e9

    def get(self, url: str) -> tuple[str, bytes]:
        """Return (final_url, body). Follows redirects manually so every hop
        is checked against private address space (SSRF guard)."""
        for _hop in range(6):
            if self.time_left() <= 1:
                raise FetchError("time budget exhausted")
            p = urlparse(url)
            if p.scheme not in ("http", "https") or not p.hostname:
                raise FetchError(f"bad url: {url}")
            if self.block_private and not _host_is_public(p.hostname):
                raise FetchError(f"host not resolvable/public: {p.hostname}")
            try:
                r = self.session.get(
                    url, timeout=min(self.timeout, max(2, self.time_left())),
                    allow_redirects=False, stream=True,
                )
            except requests.RequestException as e:
                raise FetchError(f"{type(e).__name__}: {e}") from e
            try:
                if r.is_redirect or r.status_code in (301, 302, 303, 307, 308):
                    loc = r.headers.get("Location")
                    if not loc:
                        raise FetchError("redirect without location")
                    url = urljoin(url, loc)
                    continue
                if r.status_code >= 400:
                    raise FetchError(f"HTTP {r.status_code}", r.status_code)
                ctype = r.headers.get("Content-Type", "").lower()
                if ctype and "html" not in ctype and "xml" not in ctype:
                    raise FetchError(f"not html: {ctype}")
                buf = bytearray()
                for chunk in r.iter_content(65536):
                    buf.extend(chunk)
                    if len(buf) > self.max_bytes:
                        break
                if _is_challenge(bytes(buf)):
                    raise FetchError("bot challenge page (HTTP 403)", 403)
                return url, bytes(buf)
            finally:
                r.close()
        raise FetchError("too many redirects")

    def get_via_provider(self, url: str, provider: Provider) -> tuple[str, bytes]:
        p = urlparse(url)
        if p.scheme not in ("http", "https") or not p.hostname:
            raise FetchError(f"bad url: {url}")
        if self.block_private and not _host_is_public(p.hostname):
            raise FetchError(f"host not resolvable/public: {p.hostname}")
        if self.time_left() <= 5:
            raise FetchError("time budget exhausted")
        try:
            r = requests.get(provider.build(url),
                             timeout=min(provider.timeout, max(5, self.time_left())))
        except requests.RequestException as e:
            raise FetchError(f"provider {type(e).__name__}: {e}") from e
        if r.status_code != 200:
            raise FetchError(f"provider HTTP {r.status_code}: {r.text[:150]}", r.status_code)
        body = r.content[: self.max_bytes]
        if _is_challenge(body):
            raise FetchError("provider returned a bot challenge page", 403)
        # some providers report the final URL after redirects
        final = r.headers.get("Spb-Resolved-Url") or r.headers.get("Zr-Final-Url") or url
        return final, body


# --------------------------------------------------------------------------
# helpers
# --------------------------------------------------------------------------

def normalize_url(url: str) -> str:
    url = (url or "").strip().strip("\"'<>")
    if not url:
        return ""
    if url.startswith("//"):
        url = "https:" + url
    if not re.match(r"^https?://", url, re.I):
        url = "https://" + url
    p = urlparse(url)
    return urlunparse((p.scheme.lower(), p.netloc.lower(), p.path or "/", "", p.query, ""))


def bare_host(url_or_host: str) -> str:
    h = urlparse(url_or_host).hostname if "://" in url_or_host else url_or_host
    h = (h or "").lower()
    return h[4:] if h.startswith("www.") else h


def _same_site(url: str, base: str) -> bool:
    h = bare_host(url)
    return h == base or h.endswith("." + base)


def _clean_space(s: str) -> str:
    return re.sub(r"\s+", " ", s or "").strip()


# --------------------------------------------------------------------------
# JSON-LD
# --------------------------------------------------------------------------

def _jsonld_nodes(soup: BeautifulSoup) -> list[dict]:
    out: list[dict] = []

    def walk(o):
        if isinstance(o, list):
            for i in o:
                walk(i)
        elif isinstance(o, dict):
            out.append(o)
            for v in o.values():
                if isinstance(v, (dict, list)):
                    walk(v)

    for tag in soup.find_all("script", type=re.compile("ld\\+json", re.I)):
        raw = tag.string or tag.get_text() or ""
        raw = re.sub(r"[\x00-\x1f]", " ", raw).strip()
        if not raw:
            continue
        try:
            walk(json.loads(raw))
        except json.JSONDecodeError:
            continue
    return out


def _types(node: dict) -> list[str]:
    t = node.get("@type")
    if isinstance(t, str):
        return [t]
    if isinstance(t, list):
        return [x for x in t if isinstance(x, str)]
    return []


def _as_text(v) -> str:
    if isinstance(v, str):
        return _clean_space(v)
    if isinstance(v, dict):
        return _as_text(v.get("name") or v.get("@value") or v.get("url") or "")
    if isinstance(v, list) and v:
        return _as_text(v[0])
    return ""


GENERIC_TYPES = {"WebSite", "WebPage", "BreadcrumbList", "ListItem", "ImageObject",
                 "SearchAction", "EntryPoint", "SiteNavigationElement", "ReadAction",
                 "CollectionPage", "ItemList", "Person", "PostalAddress",
                 "ContactPoint", "GeoCoordinates", "OpeningHoursSpecification",
                 "Place", "Article", "BlogPosting", "FAQPage", "Question", "Answer",
                 "VideoObject", "Offer", "AggregateRating", "Rating", "Review",
                 "Product", "Brand", "PropertyValue", "AboutPage", "ContactPage",
                 "Thing", "CreativeWork", "WPHeader", "WPFooter", "WPSideBar"}


# --------------------------------------------------------------------------
# emails
# --------------------------------------------------------------------------

EMAIL_RE = re.compile(r"[A-Za-z0-9._%+\-]{1,64}@[A-Za-z0-9\-]+(?:\.[A-Za-z0-9\-]+)*\.[A-Za-z]{2,24}")
OBF_EMAIL_RE = re.compile(
    r"([A-Za-z0-9._%+\-]+)\s*[\[\(\{]\s*at\s*[\]\)\}]\s*"
    r"([A-Za-z0-9\-]+(?:\s*(?:[\[\(\{]\s*dot\s*[\]\)\}]|\.)\s*[A-Za-z0-9\-]+)+)",
    re.I,
)
BAD_EMAIL_TLD = {"png", "jpg", "jpeg", "gif", "svg", "webp", "ico", "css", "js",
                 "bmp", "tif", "tiff", "mp4", "webm", "woff", "woff2", "ttf",
                 "eot", "pdf", "zip", "php", "html", "htm", "avif"}
BAD_EMAIL_DOMAINS = {"example.com", "example.org", "example.net", "domain.com",
                     "yourdomain.com", "email.com", "sentry.io", "wixpress.com",
                     "sentry.wixpress.com", "sentry-next.wixpress.com",
                     "mysite.com", "yoursite.com", "company.com", "test.com",
                     "website.com", "yourcompany.com", "mail.com", "site.com",
                     "godaddy.com", "squarespace.com", "wix.com", "shopify.com"}
BAD_EMAIL_LOCAL = {"name", "email", "your", "youremail", "your.email", "john.doe",
                   "johndoe", "jane.doe", "user", "username", "example", "first.last",
                   "firstname.lastname", "someone", "you"}


def _clean_email(e: str) -> str | None:
    e = unquote(e).strip().strip(".,;:()[]<>\"'").lower()
    e = re.sub(r"^(?:u003e|x3e|mailto:)", "", e)
    if not EMAIL_RE.fullmatch(e):
        return None
    local, _, domain = e.rpartition("@")
    tld = domain.rsplit(".", 1)[-1]
    if tld in BAD_EMAIL_TLD or domain in BAD_EMAIL_DOMAINS or local in BAD_EMAIL_LOCAL:
        return None
    if re.fullmatch(r"[0-9a-f]{24,}", local) or "@2x" in e or "@3x" in e:
        return None
    if domain.endswith(".sentry.io") or "noreply" in local or "no-reply" in local:
        return None
    return e


def _cf_decode(hexstr: str) -> str | None:
    try:
        key = int(hexstr[:2], 16)
        return "".join(chr(int(hexstr[i:i + 2], 16) ^ key) for i in range(2, len(hexstr), 2))
    except ValueError:
        return None


# --------------------------------------------------------------------------
# socials
# --------------------------------------------------------------------------

SOCIAL_HOST_HINT = re.compile(
    r"facebook|fb\.(?:com|me)|instagram|linkedin|twitter|x\.com|youtube|tiktok|"
    r"pinterest|yelp|g\.page|goo\.gl|google\.[a-z.]+/maps|maps\.google|wa\.me|"
    r"whatsapp|t\.me|threads\.(?:net|com)|snapchat", re.I)
URL_IN_TEXT_RE = re.compile(r"https?://[^\s\"'<>\\)\]}]+", re.I)


def classify_social(url: str) -> tuple[str, str] | None:
    """Return (platform, canonical_url) for a social *profile* URL, else None.
    Share buttons, posts, embeds and tracking pixels are rejected."""
    try:
        p = urlparse(url.strip())
    except ValueError:
        return None
    host = (p.hostname or "").lower()
    for pre in ("www.", "m.", "mobile.", "web.", "touch."):
        if host.startswith(pre):
            host = host[len(pre):]
    segs = [s for s in p.path.split("/") if s]
    s0 = segs[0].lower() if segs else ""
    q = parse_qs(p.query)

    if host in ("facebook.com", "fb.com", "fb.me") or host.endswith(".facebook.com"):
        if host.startswith("business.") or host.startswith("developers."):
            return None
        if not segs or s0 in {"sharer", "sharer.php", "share", "share.php", "dialog",
                              "plugins", "tr", "login", "login.php", "policies",
                              "privacy", "help", "legal", "watch", "hashtag",
                              "photo.php", "permalink.php", "story.php", "events",
                              "l.php", "terms", "ads", "business", "gaming", "home.php"}:
            return None
        if s0 == "profile.php":
            pid = q.get("id", [""])[0]
            return ("facebook", f"https://www.facebook.com/profile.php?id={pid}") if pid else None
        return "facebook", "https://www.facebook.com/" + "/".join(segs[:3])

    if host == "instagram.com":
        if not segs or s0 in {"p", "reel", "reels", "explore", "accounts", "stories",
                              "tv", "about", "legal", "developer", "direct", "embed.js"}:
            return None
        return "instagram", f"https://www.instagram.com/{segs[0]}"

    if host == "linkedin.com" or host.endswith(".linkedin.com"):
        if len(segs) >= 2 and s0 in {"company", "in", "school", "showcase"}:
            return "linkedin", f"https://www.linkedin.com/{s0}/{segs[1]}"
        return None

    if host in ("twitter.com", "x.com"):
        if not segs or s0 in {"intent", "share", "home", "hashtag", "i", "search",
                              "login", "signup", "privacy", "tos", "explore",
                              "settings", "widgets.js", "compose", "messages"}:
            return None
        return "twitter", f"https://x.com/{segs[0]}"

    if host == "youtube.com":
        if s0.startswith("@"):
            return "youtube", f"https://www.youtube.com/{segs[0]}"
        if s0 in {"channel", "c", "user"} and len(segs) >= 2:
            return "youtube", f"https://www.youtube.com/{s0}/{segs[1]}"
        return None

    if host == "tiktok.com":
        return ("tiktok", f"https://www.tiktok.com/{segs[0]}") if s0.startswith("@") else None

    if re.fullmatch(r"(?:[a-z]{2}\.)?pinterest\.[a-z.]+", host):
        if not segs or s0 in {"pin", "search", "ideas", "_", "pin-builder", "explore",
                              "pinit.js", "oauth"}:
            return None
        return "pinterest", f"https://www.pinterest.com/{segs[0]}"

    if re.fullmatch(r"yelp\.[a-z.]+", host):
        return ("yelp", f"https://www.yelp.com/biz/{segs[1]}") if s0 == "biz" and len(segs) > 1 else None

    if host in ("g.page", "maps.app.goo.gl") or (host == "goo.gl" and s0 == "maps"):
        return "google_business", urlunparse(("https", p.netloc, p.path, "", "", ""))
    if (re.fullmatch(r"google\.[a-z.]+", host) and s0 == "maps" and "embed" not in p.path) \
            or (host.startswith("maps.google.") and ("cid" in q or "q" in q)):
        if "embed" in p.path or "pb" in q:
            return None
        return "google_business", url.split("#")[0]

    if host in ("wa.me", "api.whatsapp.com", "whatsapp.com"):
        num = (segs[0] if host == "wa.me" and segs else q.get("phone", [""])[0])
        num = re.sub(r"\D", "", num or "")
        return ("whatsapp", f"+{num}") if len(num) >= 8 else None

    if host in ("t.me", "telegram.me"):
        if not segs or s0 in {"share", "joinchat", "iv", "s"}:
            return None
        return "telegram", f"https://t.me/{segs[0]}"

    if host in ("threads.net", "threads.com"):
        return ("threads", f"https://www.threads.net/{segs[0]}") if s0.startswith("@") else None

    if host == "snapchat.com":
        return ("snapchat", f"https://www.snapchat.com/add/{segs[1]}") if s0 == "add" and len(segs) > 1 else None

    return None


# --------------------------------------------------------------------------
# founders / people
# --------------------------------------------------------------------------

ROLE = (r"(?i:co[- ]?founder|founder|ceo|chief executive officer|co[- ]?owner|owner|"
        r"president|principal|managing (?:director|partner)|proprietor)")
NAME = r"[A-Z][a-zA-Z'’\-]+\.?(?:[ ][A-Z][a-zA-Z'’\-]*\.?){1,3}"
SEP = r"[ \t]*(?:[,\-–—|:][ \t]*|\n[ \t]*)?"

FOUNDER_PATTERNS = [
    # "founded by Jane Doe (and John Roe)"
    (re.compile(rf"(?i:founded|started|established|launched|created)[ \t]+"
                rf"(?:in[ \t]+\d{{4}}[ \t]+)?(?i:by)[ \t]+({NAME})"), None),
    # "Jane Doe, Founder & CEO"
    (re.compile(rf"({NAME}){SEP}(?:(?i:is[ \t]+(?:the|our))[ \t]+)?"
                rf"({ROLE}(?:[ \t]*(?:&|and|/|,)[ \t]*{ROLE})?)\b"), "name_first"),
    # "Founder & CEO: Jane Doe" -- same line only; across a line break it
    # would grab the NEXT team card's name
    (re.compile(rf"\b({ROLE}(?:[ \t]*(?:&|and|/)[ \t]*{ROLE})?)[ \t]*(?:[,:|–—-][ \t]*)?({NAME})"),
     "role_first"),
]

NAME_STOP = {
    "our", "the", "meet", "about", "team", "founder", "co-founder", "cofounder", "ceo",
    "owner", "contact", "us", "company", "inc", "llc", "ltd", "home", "read", "more",
    "view", "learn", "message", "from", "founded", "since", "group", "services",
    "president", "principal", "director", "managing", "partner", "chief", "executive",
    "officer", "and", "of", "a", "an", "by", "in", "at", "for", "with", "click",
    "here", "call", "email", "phone", "address", "menu", "close", "open", "get",
    "started", "free", "quote", "book", "now", "today", "welcome", "hello", "hi",
    "my", "your", "we", "i", "is", "are", "was", "story", "history", "mission",
    "vision", "values", "leadership", "management", "staff", "people", "board",
    "privacy", "policy", "terms", "copyright", "all", "rights", "reserved", "llp",
    "corp", "corporation", "co", "pllc", "pc", "pa", "sales", "support", "office",
    "new", "best", "top", "local", "family", "owned", "operated", "proudly",
}
HONORIFICS = {"dr", "dr.", "mr", "mr.", "mrs", "mrs.", "ms", "ms.", "prof", "prof."}


def _clean_name(raw: str) -> str | None:
    toks = raw.replace("’", "'").split()
    while toks and (toks[0].lower().rstrip(".") in NAME_STOP or toks[0].lower() in HONORIFICS):
        toks = toks[1:]
    while toks and toks[-1].lower().rstrip(".,") in NAME_STOP:
        toks = toks[:-1]
    if not 2 <= len(toks) <= 4:
        return None
    if any(t.lower().rstrip(".,") in NAME_STOP for t in toks):
        return None
    if any(not t[0].isupper() for t in toks) or all(len(t.rstrip(".")) <= 1 for t in toks):
        return None
    if any(t.isupper() and len(t) > 3 for t in toks):  # SHOUTING headings
        return None
    return " ".join(toks).rstrip(".,")


def _pretty_title(title: str) -> str:
    t = _clean_space(title).title()
    return re.sub(r"\bCeo\b", "CEO", t)


def _role_rank(title: str) -> int:
    t = (title or "").lower()
    if "founder" in t:
        return 0
    if "owner" in t or "proprietor" in t:
        return 1
    if "ceo" in t or "chief executive" in t:
        return 2
    return 3


# --------------------------------------------------------------------------
# address
# --------------------------------------------------------------------------

US_STATES = {
    "AL": "Alabama", "AK": "Alaska", "AZ": "Arizona", "AR": "Arkansas", "CA": "California",
    "CO": "Colorado", "CT": "Connecticut", "DE": "Delaware", "FL": "Florida", "GA": "Georgia",
    "HI": "Hawaii", "ID": "Idaho", "IL": "Illinois", "IN": "Indiana", "IA": "Iowa",
    "KS": "Kansas", "KY": "Kentucky", "LA": "Louisiana", "ME": "Maine", "MD": "Maryland",
    "MA": "Massachusetts", "MI": "Michigan", "MN": "Minnesota", "MS": "Mississippi",
    "MO": "Missouri", "MT": "Montana", "NE": "Nebraska", "NV": "Nevada", "NH": "New Hampshire",
    "NJ": "New Jersey", "NM": "New Mexico", "NY": "New York", "NC": "North Carolina",
    "ND": "North Dakota", "OH": "Ohio", "OK": "Oklahoma", "OR": "Oregon", "PA": "Pennsylvania",
    "RI": "Rhode Island", "SC": "South Carolina", "SD": "South Dakota", "TN": "Tennessee",
    "TX": "Texas", "UT": "Utah", "VT": "Vermont", "VA": "Virginia", "WA": "Washington",
    "WV": "West Virginia", "WI": "Wisconsin", "WY": "Wyoming", "DC": "District of Columbia",
}
_STATE_ALT = "|".join(sorted(list(US_STATES) + list(US_STATES.values()), key=len, reverse=True))
STREET_SUFFIX = (r"(?:Street|St|Avenue|Ave|Road|Rd|Boulevard|Blvd|Drive|Dr|Lane|Ln|Way|"
                 r"Court|Ct|Circle|Cir|Place|Pl|Parkway|Pkwy|Highway|Hwy|Terrace|Ter|"
                 r"Trail|Trl|Square|Sq|Loop|Pike|Plaza|Plz|Center|Ctr|Broadway|Row|Run)")
US_ADDR_RE = re.compile(
    rf"(?P<street>\b\d{{1,6}}[A-Za-z]?\s+(?:[A-Za-z0-9.'\-]+\s+){{0,5}}?{STREET_SUFFIX}\.?"
    rf"(?:\s+(?:N|S|E|W|NE|NW|SE|SW)\.?)?"
    rf"(?:[\s,]+(?:Suite|Ste|Unit|#|Apt|Floor|Fl|Bldg|Building)\.?\s*#?[A-Za-z0-9\-]+)?)"
    rf"[\s,]+(?P<city>[A-Za-z][A-Za-z .'\-]{{1,35}}?),?\s+"
    rf"(?P<state>{_STATE_ALT})\.?,?\s+(?P<zip>\d{{5}}(?:-\d{{4}})?)\b"
)


def _address_from_jsonld(addr) -> dict | None:
    if isinstance(addr, list):
        addr = addr[0] if addr else None
    if isinstance(addr, str):
        a = _clean_space(addr)
        return {"full": a} if len(a) > 8 else None
    if not isinstance(addr, dict):
        return None
    country = addr.get("addressCountry")
    if isinstance(country, dict):
        country = country.get("name") or country.get("@id")
    out = {
        "street": _clean_space(str(addr.get("streetAddress") or "")),
        "city": _clean_space(str(addr.get("addressLocality") or "")),
        "state": _clean_space(str(addr.get("addressRegion") or "")),
        "postal_code": _clean_space(str(addr.get("postalCode") or "")),
        "country": _clean_space(str(country or "")),
    }
    out = {k: v for k, v in out.items() if v}
    if not out.get("street") and not out.get("city"):
        return None
    out["full"] = ", ".join(v for v in (out.get("street"), out.get("city"),
                                         " ".join(x for x in (out.get("state"), out.get("postal_code")) if x),
                                         out.get("country")) if v)
    return out


def _address_from_text(text: str) -> dict | None:
    m = US_ADDR_RE.search(text)
    if not m:
        return None
    street = _clean_space(m.group("street")).rstrip(",")
    city = _clean_space(m.group("city")).strip(",")
    state = m.group("state")
    z = m.group("zip")
    return {"street": street, "city": city, "state": state, "postal_code": z,
            "country": "US", "full": f"{street}, {city}, {state} {z}"}


# --------------------------------------------------------------------------
# page extraction
# --------------------------------------------------------------------------

@dataclass
class Collected:
    emails: Counter = field(default_factory=Counter)
    mailto: set = field(default_factory=set)
    phones: Counter = field(default_factory=Counter)
    tel_links: set = field(default_factory=set)
    socials: dict = field(default_factory=dict)            # platform -> Counter
    addresses: list = field(default_factory=list)          # (priority, dict)
    people: dict = field(default_factory=dict)             # lower name -> {name,title,rank,src}
    company_names: list = field(default_factory=list)      # (priority, name)
    descriptions: list = field(default_factory=list)
    logos: list = field(default_factory=list)
    hours: list = field(default_factory=list)
    business_types: Counter = field(default_factory=Counter)
    founded_years: Counter = field(default_factory=Counter)
    contact_page: str | None = None


def _add_social(c: Collected, url: str, weight: int):
    r = classify_social(url)
    if r:
        c.socials.setdefault(r[0], Counter())[r[1]] += weight


def _add_person(c: Collected, name: str | None, title: str, src: str, base_rank: int = 0):
    name = _clean_name(name or "") if name else None
    if not name:
        return
    key = name.lower()
    rank = base_rank * 10 + _role_rank(title)
    cur = c.people.get(key)
    if cur is None or rank < cur["rank"] or (
            rank == cur["rank"] and len(_pretty_title(title)) > len(cur["title"])):
        c.people[key] = {"name": name, "title": _pretty_title(title),
                         "rank": rank, "source": src}


def _add_phone(c: Collected, raw: str, region: str, weight: int, strict: bool) -> str | None:
    try:
        num = phonenumbers.parse(raw, region)
    except phonenumbers.NumberParseException:
        return None
    ok = phonenumbers.is_valid_number(num) if strict else phonenumbers.is_possible_number(num)
    if not ok:
        return None
    e164 = phonenumbers.format_number(num, phonenumbers.PhoneNumberFormat.E164)
    c.phones[e164] += weight
    return e164


def extract_page(c: Collected, url: str, body: bytes, region: str, is_home: bool) -> BeautifulSoup:
    soup = BeautifulSoup(body, "lxml")
    raw_html = soup.decode() if len(body) < 1_500_000 else body.decode("utf-8", "ignore")
    raw_html = raw_html.replace("\\/", "/")

    # ---- JSON-LD ---------------------------------------------------------
    for node in _jsonld_nodes(soup):
        types = _types(node)
        is_org = any(t not in GENERIC_TYPES for t in types) or "Organization" in types
        if is_org:
            nm = _as_text(node.get("name"))
            if nm and len(nm) < 120:
                c.company_names.append((0, nm))
            for t in types:
                if t not in GENERIC_TYPES and t != "Organization":
                    c.business_types[t] += 1
            for e in ([node.get("email")] if isinstance(node.get("email"), str) else node.get("email") or []):
                if isinstance(e, str):
                    ce = _clean_email(e.replace("mailto:", ""))
                    if ce:
                        c.emails[ce] += 3
                        c.mailto.add(ce)
            tel = node.get("telephone")
            for t in ([tel] if isinstance(tel, str) else tel or []):
                if isinstance(t, str):
                    e164 = _add_phone(c, t, region, 3, strict=False)
                    if e164:
                        c.tel_links.add(e164)
            loc = node.get("location")
            a = _address_from_jsonld(node.get("address") or
                                     (loc.get("address") if isinstance(loc, dict) else None))
            if a:
                c.addresses.append((0, a))
            logo = node.get("logo")
            logo = logo.get("url") if isinstance(logo, dict) else logo
            if isinstance(logo, str) and logo.startswith(("http", "/")):
                c.logos.append(urljoin(url, logo))
            desc = _as_text(node.get("description"))
            if desc:
                c.descriptions.append(desc)
            fd = str(node.get("foundingDate") or "")
            m = re.search(r"(1[89]\d{2}|20\d{2})", fd)
            if m:
                c.founded_years[m.group(1)] += 3
            for same in (node.get("sameAs") or []) if isinstance(node.get("sameAs"), list) \
                    else [node.get("sameAs")] if isinstance(node.get("sameAs"), str) else []:
                if isinstance(same, str):
                    _add_social(c, same, 3)
            oh = node.get("openingHours")
            if oh:
                c.hours.append(", ".join(oh) if isinstance(oh, list) else str(oh))
            ohs = node.get("openingHoursSpecification")
            if isinstance(ohs, list) and ohs:
                parts = []
                for s in ohs:
                    if not isinstance(s, dict):
                        continue
                    days = s.get("dayOfWeek")
                    days = days if isinstance(days, list) else [days]
                    days = ",".join(str(d).rsplit("/", 1)[-1][:3] for d in days if d)
                    if s.get("opens") and s.get("closes"):
                        parts.append(f"{days} {s['opens']}-{s['closes']}")
                if parts:
                    c.hours.append("; ".join(parts))
            for key in ("founder", "founders"):
                f = node.get(key)
                for person in (f if isinstance(f, list) else [f]):
                    nm = _as_text(person) if person else ""
                    _add_person(c, nm, "Founder", "schema.org", 0)
        if "Person" in types:
            title = _as_text(node.get("jobTitle"))
            if title and re.search(ROLE, title):
                _add_person(c, _as_text(node.get("name")), title, "schema.org", 0)

    # ---- meta ------------------------------------------------------------
    if is_home:
        og = soup.find("meta", property="og:site_name")
        if og and og.get("content"):
            c.company_names.append((1, _clean_space(og["content"])))
        if soup.title and soup.title.string:
            t = re.split(r"\s+[|\-–—:•·]\s+", _clean_space(soup.title.string))
            if t and t[0]:
                c.company_names.append((2, t[0][:120]))
        for attr in ({"name": "description"}, {"property": "og:description"}):
            m = soup.find("meta", attrs=attr)
            if m and m.get("content"):
                c.descriptions.append(_clean_space(m["content"]))
        for img in soup.find_all("img", limit=60):
            blob = " ".join(str(img.get(a, "")) for a in ("class", "id", "alt", "src")).lower()
            src = img.get("src") or img.get("data-src")
            if "logo" in blob and src and not src.startswith("data:"):
                c.logos.append(urljoin(url, src))
                break
        ogimg = soup.find("meta", property="og:image")
        if ogimg and ogimg.get("content"):
            c.logos.append(urljoin(url, ogimg["content"]))

    # ---- microdata address -------------------------------------------------
    for el in soup.find_all(attrs={"itemprop": "address"}, limit=3):
        parts = {k: el.find(attrs={"itemprop": v}) for k, v in
                 (("street", "streetAddress"), ("city", "addressLocality"),
                  ("state", "addressRegion"), ("postal_code", "postalCode"),
                  ("country", "addressCountry"))}
        a = {k: _clean_space(v.get_text(" ")) for k, v in parts.items() if v}
        if a.get("street") or a.get("city"):
            a["full"] = ", ".join(v for v in a.values() if v)
            c.addresses.append((1, a))

    # ---- anchors -----------------------------------------------------------
    for a in soup.find_all("a", href=True):
        href = a["href"].strip()
        low = href.lower()
        in_chrome = a.find_parent(["header", "footer", "nav"]) is not None
        if low.startswith("mailto:"):
            ce = _clean_email(href[7:].split("?")[0])
            if ce:
                c.emails[ce] += 3
                c.mailto.add(ce)
        elif low.startswith(("tel:", "callto:")):
            e164 = _add_phone(c, unquote(href.split(":", 1)[1]), region, 3, strict=False)
            if e164:
                c.tel_links.add(e164)
        elif "/cdn-cgi/l/email-protection#" in low:
            ce = _clean_email(_cf_decode(href.split("#", 1)[1]) or "")
            if ce:
                c.emails[ce] += 2
        elif low.startswith("http") or low.startswith("//"):
            _add_social(c, urljoin(url, href), 3 if in_chrome else 2)
    for el in soup.find_all(attrs={"data-cfemail": True}):
        ce = _clean_email(_cf_decode(el["data-cfemail"]) or "")
        if ce:
            c.emails[ce] += 2

    # social URLs that only appear in scripts / JSON blobs (JS-built footers)
    for m in URL_IN_TEXT_RE.finditer(raw_html):
        u = m.group(0)
        if SOCIAL_HOST_HINT.search(u):
            _add_social(c, u.rstrip(".,;"), 1)

    # ---- visible text ------------------------------------------------------
    for t in soup(["script", "style", "noscript", "svg", "template", "iframe"]):
        t.decompose()
    for addr_tag in soup.find_all("address", limit=3):
        txt = _clean_space(addr_tag.get_text(" "))
        a = _address_from_text(txt)
        if a:
            c.addresses.append((1, a))
        elif 10 < len(txt) < 200:
            c.addresses.append((3, {"full": txt}))
    text = soup.get_text("\n")
    text = re.sub(r"[ \t\xa0]+", " ", text)
    text = re.sub(r"\n\s*\n+", "\n", text)[:300_000]
    flat = text.replace("\n", " ")

    for m in EMAIL_RE.finditer(flat):
        ce = _clean_email(m.group(0))
        if ce:
            c.emails[ce] += 1
    for m in OBF_EMAIL_RE.finditer(flat):
        dom = re.sub(r"\s*(?:[\[\(\{]\s*dot\s*[\]\)\}]|\.)\s*", ".", m.group(2), flags=re.I)
        ce = _clean_email(f"{m.group(1)}@{dom}")
        if ce:
            c.emails[ce] += 1
    # emails hidden in raw html attributes/scripts (lower weight, noisy)
    for m in EMAIL_RE.finditer(raw_html[:1_000_000]):
        ce = _clean_email(m.group(0))
        if ce and ce not in c.emails:
            c.emails[ce] += 0.5

    try:
        for match in phonenumbers.PhoneNumberMatcher(flat[:150_000], region,
                                                     leniency=phonenumbers.Leniency.VALID,
                                                     max_tries=200):
            c.phones[phonenumbers.format_number(match.number,
                                                phonenumbers.PhoneNumberFormat.E164)] += 1
    except Exception:
        pass

    a = _address_from_text(flat)
    if a:
        c.addresses.append((2, a))

    for rx, kind in FOUNDER_PATTERNS:
        for m in rx.finditer(text):
            if kind is None:
                _add_person(c, m.group(1), "Founder", "text", 1)
            elif kind == "name_first":
                _add_person(c, m.group(1), m.group(2), "text", 1)
            else:
                _add_person(c, m.group(2), m.group(1), "text", 2)

    for m in re.finditer(r"(?i:founded|established|since|est\.)[ \t]+(?:in[ \t]+)?(1[89]\d{2}|20[0-2]\d)\b", flat):
        c.founded_years[m.group(1)] += 1

    return soup


# --------------------------------------------------------------------------
# crawl orchestration
# --------------------------------------------------------------------------

def _candidate_links(soup_html: bytes, page_url: str, base: str) -> list[tuple[int, str]]:
    soup = BeautifulSoup(soup_html, "lxml")
    scored: dict[str, int] = {}
    for a in soup.find_all("a", href=True):
        href = urljoin(page_url, a["href"].strip()).split("#")[0]
        p = urlparse(href)
        if p.scheme not in ("http", "https") or bare_host(href) != base:
            continue
        if SKIP_EXT.search(p.path) or p.path in ("", "/"):
            continue
        last_seg = ([x for x in p.path.lower().split("/") if x] or [""])[-1]
        text = _clean_space(a.get_text(" ")).lower()
        score = 0
        for rx, w in _PAGE_KW_RE:
            # keyword must be the page's own slug, or the short link label
            if rx.search(last_seg) or (len(text) <= 30 and rx.search(text)):
                score = max(score, w)
        if score:
            # shallow paths are usually the real page, not a blog post about it
            depth = len([s for s in p.path.split("/") if s])
            score -= max(0, depth - 2)
            key = urlunparse((p.scheme, p.netloc, p.path, "", p.query, ""))
            scored[key] = max(score, scored.get(key, 0))
    return sorted(((s, u) for u, s in scored.items() if s > 0), reverse=True)


def scrape_website(url: str, *, region: str = "US", max_pages: int = 8, timeout: int = 15,
                   budget: int = 90, max_bytes: int = 3_000_000,
                   block_private: bool = True, provider: Provider | None = None) -> dict:
    """Crawl one business website and return everything found.

    Never raises for network problems; the result's `reachable` / `error`
    fields say what happened. With a `provider`, sites that block direct
    requests (401/403/429/503 / challenge page) are fetched through it."""
    started = time.monotonic()
    fetcher = Fetcher(timeout=timeout, max_bytes=max_bytes, block_private=block_private,
                      deadline=started + budget)
    region = (region or "US").upper()
    result: dict = {"input_url": url, "website": None, "reachable": False,
                    "pages_scanned": [], "errors": [], "via_provider": False,
                    "provider_requests": 0}
    provider = provider if provider and provider.enabled else None
    start = normalize_url(url)
    if not start:
        result["errors"].append("empty url")
        return result

    def switch_to_provider():
        if not result["via_provider"]:
            result["via_provider"] = True
            fetcher.deadline += provider.extra_budget

    def provider_get(target: str) -> tuple[str, bytes]:
        if result["provider_requests"] >= provider.max_pages:
            raise FetchError("provider page cap reached")
        result["provider_requests"] += 1
        return fetcher.get_via_provider(target, provider)

    # --- homepage, with http / www fallbacks --------------------------------
    p = urlparse(start)
    tries = [start]
    if p.scheme == "https":
        tries.append(start.replace("https://", "http://", 1))
    if not p.netloc.startswith("www."):
        tries.append(urlunparse(("https", "www." + p.netloc, p.path, "", p.query, "")))
    home_url = home_body = None
    blocked = False
    if not (provider and provider.mode == "always"):
        for t in tries:
            try:
                home_url, home_body = fetcher.get(t)
                break
            except FetchError as e:
                result["errors"].append(f"{t}: {e}")
                blocked = blocked or e.status in BLOCK_STATUSES
    if home_body is None and provider and (blocked or provider.mode == "always"):
        switch_to_provider()
        for t in (start, tries[-1]) if tries[-1] != start else (start,):
            try:
                home_url, home_body = provider_get(t)
                break
            except FetchError as e:
                result["errors"].append(f"{t} (via {provider.name}): {e}")
    if home_body is None:
        result["duration_s"] = round(time.monotonic() - started, 2)
        fetcher.session.close()
        return result

    result["reachable"] = True
    result["website"] = home_url
    base = bare_host(home_url)
    c = Collected()
    extract_page(c, home_url, home_body, region, is_home=True)
    result["pages_scanned"].append(home_url)

    # If the site came back on a different path than requested (e.g. a deep
    # link was given), treat the site root as the homepage too.
    candidates = _candidate_links(home_body, home_url, base)
    # blind guesses can 404, which is free directly but costs provider credits
    if len(candidates) < 2 and not result["via_provider"]:
        root = f"{urlparse(home_url).scheme}://{urlparse(home_url).netloc}"
        known = {u for _, u in candidates}
        candidates += [(1, root + g) for g in GUESS_PATHS if root + g not in known]

    seen = {home_url.rstrip("/")}
    for _score, link in candidates:
        if len(result["pages_scanned"]) >= max_pages or fetcher.time_left() < 3:
            break
        if link.rstrip("/") in seen:
            continue
        seen.add(link.rstrip("/"))
        try:
            if result["via_provider"]:
                final, body = provider_get(link)
            else:
                try:
                    final, body = fetcher.get(link)
                except FetchError as e:
                    # homepage was fine but this page is behind the protection
                    if not (provider and e.status in BLOCK_STATUSES):
                        raise
                    switch_to_provider()
                    final, body = provider_get(link)
        except FetchError as e:
            result["errors"].append(f"{link}: {e}")
            if "page cap" in str(e):
                break
            continue
        if final.rstrip("/") in seen and final != link:
            continue
        seen.add(final.rstrip("/"))
        extract_page(c, final, body, region, is_home=False)
        result["pages_scanned"].append(final)
        if c.contact_page is None and re.search(r"contact|kontakt", final, re.I):
            c.contact_page = final

    fetcher.session.close()
    result.update(_finalize(c, base))
    result["duration_s"] = round(time.monotonic() - started, 2)
    return result


def _finalize(c: Collected, base: str) -> dict:
    # emails: mailto + same-domain first, then frequency
    def email_key(e):
        same = e.rpartition("@")[2].endswith(base) or base.endswith(e.rpartition("@")[2])
        return (-(e in c.mailto), -same, -c.emails[e])
    emails = sorted((e for e, w in c.emails.items() if w >= 1 or e.rpartition("@")[2].endswith(base)),
                    key=email_key)[:10]

    phones = sorted(c.phones, key=lambda p: (-(p in c.tel_links), -c.phones[p]))[:6]

    socials = {}
    whatsapp = None
    for platform, counter in c.socials.items():
        best = counter.most_common(1)[0][0]
        if platform == "whatsapp":
            whatsapp = best
        else:
            socials[platform] = best

    address = None
    if c.addresses:
        # prefer structured (has city) then by source priority
        address = sorted(c.addresses, key=lambda x: (x[0] if x[1].get("city") else x[0] + 5))[0][1]

    people = sorted(c.people.values(), key=lambda p: p["rank"])[:6]
    for p in people:
        p.pop("rank", None)

    company = None
    if c.company_names:
        company = sorted(c.company_names, key=lambda x: x[0])[0][1]

    desc = next((d for d in c.descriptions if 20 <= len(d) <= 600), None) or \
        (c.descriptions[0][:600] if c.descriptions else None)

    return {
        "company_name": company,
        "emails": emails,
        "phones": phones,
        "whatsapp": whatsapp,
        "address": address,
        "people": people,
        "socials": socials,
        "description": desc,
        "logo_url": c.logos[0] if c.logos else None,
        "business_hours": c.hours[0] if c.hours else None,
        "business_type": c.business_types.most_common(1)[0][0] if c.business_types else None,
        "founded_year": c.founded_years.most_common(1)[0][0] if c.founded_years else None,
        "contact_page_url": c.contact_page,
    }


if __name__ == "__main__":  # quick manual check:  python -m scraper.site_scraper example.com
    import sys
    print(json.dumps(scrape_website(sys.argv[1]), indent=2, ensure_ascii=False))
