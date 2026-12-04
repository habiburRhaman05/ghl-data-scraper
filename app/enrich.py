"""
Contact parsing + CRM-vs-website comparison.

parse_contact()  turns whatever GHL posts (standard workflow webhook payload,
                 customData, or a hand-built body) into one flat dict.
flatten_scrape() turns the scraper result into the same flat field names.
build_result()   compares the two and produces the payload sent back to GHL:

    new_data  -> fields the CRM contact does NOT have that the website does
    changes   -> fields the CRM has, but the website shows something different
    scraped   -> everything found on the website (flat)
"""

from __future__ import annotations

import re
from datetime import datetime, timezone
from urllib.parse import urlparse

from scraper.site_scraper import US_STATES, bare_host

# ---------------------------------------------------------------------------
# field catalogue: output name -> accepted input aliases (compared after
# lower-casing and stripping everything that is not a letter or digit)
# ---------------------------------------------------------------------------

FIELD_ALIASES: dict[str, list[str]] = {
    "contact_id": ["contactid", "contact_id", "id", "ghlcontactid"],
    "first_name": ["firstname", "first_name"],
    "last_name": ["lastname", "last_name"],
    "full_name": ["fullname", "name", "contactname"],
    "website": ["website", "websiteurl", "site", "url", "companywebsite",
                "businesswebsite", "domain", "companyurl"],
    "company_name": ["companyname", "company", "businessname", "organization"],
    "email": ["email", "emailaddress", "businessemail"],
    "additional_emails": ["additionalemails"],
    "phone": ["phone", "phonenumber", "businessphone", "mobile"],
    "additional_phones": ["additionalphones"],
    "address1": ["address1", "address", "streetaddress", "street", "addressline1"],
    "city": ["city", "town"],
    "state": ["state", "province", "region"],
    "postal_code": ["postalcode", "zip", "zipcode", "postcode", "postal"],
    "country": ["country", "countrycode"],
    "full_address": ["fulladdress"],
    "founder_name": ["foundername", "founder", "ownername", "owner", "ceoname", "ceo"],
    "founder_title": ["foundertitle", "ownertitle"],
    "other_people": ["otherpeople", "keypeople"],
    "facebook_url": ["facebook", "facebookurl", "facebookpage"],
    "instagram_url": ["instagram", "instagramurl"],
    "linkedin_url": ["linkedin", "linkedinurl", "linkedincompany"],
    "twitter_url": ["twitter", "twitterurl", "x", "xurl"],
    "youtube_url": ["youtube", "youtubeurl"],
    "tiktok_url": ["tiktok", "tiktokurl"],
    "pinterest_url": ["pinterest", "pinteresturl"],
    "yelp_url": ["yelp", "yelpurl"],
    "google_business_url": ["googlebusiness", "googlebusinessurl", "googlemaps",
                            "googlemapsurl", "gmb", "gbp"],
    "whatsapp": ["whatsapp", "whatsappnumber"],
    "telegram_url": ["telegram", "telegramurl"],
    "threads_url": ["threads", "threadsurl"],
    "snapchat_url": ["snapchat", "snapchaturl"],
    "description": ["description", "companydescription", "businessdescription"],
    "logo_url": ["logo", "logourl"],
    "business_hours": ["businesshours", "hours", "openinghours"],
    "business_type": ["businesstype", "industry", "category"],
    "founded_year": ["foundedyear", "yearfounded", "founded"],
    "contact_page_url": ["contactpage", "contactpageurl"],
}

# fields that come back from the scraper (everything except identity fields)
SCRAPED_FIELDS = [f for f in FIELD_ALIASES
                  if f not in ("contact_id", "first_name", "last_name", "full_name")]

SOCIAL_FIELD = {
    "facebook": "facebook_url", "instagram": "instagram_url", "linkedin": "linkedin_url",
    "twitter": "twitter_url", "youtube": "youtube_url", "tiktok": "tiktok_url",
    "pinterest": "pinterest_url", "yelp": "yelp_url",
    "google_business": "google_business_url", "telegram": "telegram_url",
    "threads": "threads_url", "snapchat": "snapchat_url",
}

FREE_EMAIL_DOMAINS = {
    "gmail.com", "googlemail.com", "yahoo.com", "yahoo.co.uk", "ymail.com",
    "hotmail.com", "hotmail.co.uk", "outlook.com", "live.com", "msn.com",
    "aol.com", "icloud.com", "me.com", "mac.com", "protonmail.com", "proton.me",
    "gmx.com", "gmx.de", "mail.com", "zoho.com", "yandex.com", "yandex.ru",
    "comcast.net", "verizon.net", "att.net", "sbcglobal.net", "bellsouth.net",
    "cox.net", "charter.net", "earthlink.net", "rocketmail.com", "web.de",
}

COUNTRY_CODES = {
    "us": "US", "usa": "US", "unitedstates": "US", "unitedstatesofamerica": "US",
    "america": "US", "uk": "GB", "gb": "GB", "unitedkingdom": "GB",
    "greatbritain": "GB", "england": "GB", "scotland": "GB", "wales": "GB",
    "ca": "CA", "canada": "CA", "au": "AU", "australia": "AU", "nz": "NZ",
    "newzealand": "NZ", "in": "IN", "india": "IN", "ae": "AE", "uae": "AE",
    "unitedarabemirates": "AE", "de": "DE", "germany": "DE", "deutschland": "DE",
    "fr": "FR", "france": "FR", "es": "ES", "spain": "ES", "it": "IT", "italy": "IT",
    "nl": "NL", "netherlands": "NL", "ie": "IE", "ireland": "IE", "mx": "MX",
    "mexico": "MX", "br": "BR", "brazil": "BR", "za": "ZA", "southafrica": "ZA",
    "sg": "SG", "singapore": "SG", "ph": "PH", "philippines": "PH", "pk": "PK",
    "pakistan": "PK", "bd": "BD", "bangladesh": "BD", "sa": "SA", "saudiarabia": "SA",
}

ADDRESS_ABBR = {
    "street": "st", "avenue": "ave", "road": "rd", "boulevard": "blvd", "drive": "dr",
    "lane": "ln", "court": "ct", "circle": "cir", "place": "pl", "parkway": "pkwy",
    "highway": "hwy", "terrace": "ter", "trail": "trl", "square": "sq", "suite": "ste",
    "north": "n", "south": "s", "east": "e", "west": "w", "building": "bldg",
    "floor": "fl", "apartment": "apt", "plaza": "plz", "center": "ctr",
}
COMPANY_SUFFIX = {"inc", "llc", "ltd", "limited", "co", "corp", "corporation",
                  "company", "the", "plc", "pllc", "llp", "lp", "pc", "pa", "gmbh"}
_STATE_BY_NAME = {v.lower().replace(" ", ""): k for k, v in US_STATES.items()}


def _key(k: str) -> str:
    return re.sub(r"[^a-z0-9]", "", str(k).lower())


def _str(v) -> str:
    if v is None:
        return ""
    if isinstance(v, (list, tuple)):
        return ", ".join(_str(x) for x in v if _str(x))
    if isinstance(v, dict):
        return ""
    return re.sub(r"\s+", " ", str(v)).strip()


# ---------------------------------------------------------------------------
# input parsing
# ---------------------------------------------------------------------------

def parse_contact(payload: dict) -> dict:
    """Flatten a GHL payload. Values in customData / contact override the
    top level, because that is where workflow builders map fields explicitly."""
    layers = [payload]
    for k in ("contact", "customData", "custom_data", "customFields", "data"):
        v = payload.get(k)
        if isinstance(v, dict):
            layers.append(v)

    lookup: dict[str, str] = {}
    for layer in layers:
        for k, v in layer.items():
            s = _str(v)
            if s and not isinstance(v, dict):
                lookup[_key(k)] = s

    contact: dict[str, str] = {}
    for field, aliases in FIELD_ALIASES.items():
        for alias in [field, *aliases]:
            v = lookup.get(_key(alias))
            if v:
                contact[field] = v
                break

    if not contact.get("full_name"):
        fn = " ".join(x for x in (contact.get("first_name"), contact.get("last_name")) if x)
        if fn:
            contact["full_name"] = fn

    # No website on the contact? A company email domain is the next best thing.
    contact["website_source"] = "contact"
    if not contact.get("website"):
        dom = contact.get("email", "").rpartition("@")[2].lower()
        if dom and dom not in FREE_EMAIL_DOMAINS and "." in dom:
            contact["website"] = dom
            contact["website_source"] = "email_domain"
        else:
            contact["website_source"] = "none"
    return contact


def region_for(contact: dict, default: str) -> str:
    c = _key(contact.get("country", ""))
    if c in COUNTRY_CODES:
        return COUNTRY_CODES[c]
    if len(c) == 2 and c.isalpha():
        return c.upper()
    return default


# ---------------------------------------------------------------------------
# scrape -> flat
# ---------------------------------------------------------------------------

def flatten_scrape(s: dict) -> dict:
    out: dict[str, str] = {}
    emails = s.get("emails") or []
    phones = s.get("phones") or []
    if emails:
        out["email"] = emails[0]
        if len(emails) > 1:
            out["additional_emails"] = ", ".join(emails[1:])
    if phones:
        out["phone"] = phones[0]
        if len(phones) > 1:
            out["additional_phones"] = ", ".join(phones[1:])
    addr = s.get("address") or {}
    for src, dst in (("street", "address1"), ("city", "city"), ("state", "state"),
                     ("postal_code", "postal_code"), ("country", "country"),
                     ("full", "full_address")):
        if addr.get(src):
            out[dst] = addr[src]
    people = s.get("people") or []
    if people:
        out["founder_name"] = people[0]["name"]
        if people[0].get("title"):
            out["founder_title"] = people[0]["title"]
        if len(people) > 1:
            out["other_people"] = "; ".join(
                f"{p['name']} ({p['title']})" if p.get("title") else p["name"]
                for p in people[1:])
    for platform, url in (s.get("socials") or {}).items():
        if platform in SOCIAL_FIELD:
            out[SOCIAL_FIELD[platform]] = url
    for k in ("company_name", "whatsapp", "description", "logo_url", "business_hours",
              "business_type", "founded_year", "contact_page_url"):
        if s.get(k):
            out[k] = str(s[k])
    if s.get("website"):
        out["website"] = s["website"]
    return out


# ---------------------------------------------------------------------------
# comparison
# ---------------------------------------------------------------------------

def _norm_url(v: str) -> str:
    v = v.strip().lower()
    if "://" not in v:
        v = "https://" + v
    p = urlparse(v)
    host = bare_host(p.hostname or "")
    for pre in ("m.", "mobile.", "web."):
        if host.startswith(pre):
            host = host[len(pre):]
    host = {"twitter.com": "x.com", "fb.com": "facebook.com",
            "threads.com": "threads.net"}.get(host, host)
    return host + p.path.rstrip("/")


def _norm_text(v: str) -> str:
    return re.sub(r"[^a-z0-9]", "", v.lower())


def _norm_address(v: str) -> str:
    toks = re.findall(r"[a-z0-9]+", v.lower())
    return " ".join(ADDRESS_ABBR.get(t, t) for t in toks)


def _norm_company(v: str) -> str:
    toks = [t for t in re.findall(r"[a-z0-9]+", v.lower()) if t not in COMPANY_SUFFIX]
    return "".join(toks)


def _norm_state(v: str) -> str:
    k = _key(v)
    return _STATE_BY_NAME.get(k, k.upper() if len(k) == 2 else k)


def _norm_country(v: str) -> str:
    k = _key(v)
    return COUNTRY_CODES.get(k, k)


def _digits(v: str) -> str:
    return re.sub(r"\D", "", v)


def _same(field: str, crm: str, site: str, site_all: list[str]) -> bool:
    """True when the CRM value already agrees with the website."""
    if field in ("email", "additional_emails"):
        crm_set = {e.strip().lower() for e in crm.split(",") if e.strip()}
        return bool(crm_set & {e.lower() for e in site_all})
    if field in ("phone", "additional_phones", "whatsapp"):
        crm_d = [_digits(x)[-10:] for x in re.split(r"[,;/]", crm) if len(_digits(x)) >= 7]
        site_d = {_digits(x)[-10:] for x in site_all}
        return any(d in site_d for d in crm_d) if crm_d else True
    if field == "website" or field.endswith("_url"):
        a, b = _norm_url(crm), _norm_url(site)
        if field == "website":  # only the domain matters, not the landing path
            return a.split("/")[0] == b.split("/")[0]
        return a == b
    if field == "state":
        return _norm_state(crm) == _norm_state(site)
    if field == "country":
        return _norm_country(crm) == _norm_country(site)
    if field in ("address1", "full_address"):
        a, b = _norm_address(crm), _norm_address(site)
        return a == b or (len(a) > 4 and a in b) or (len(b) > 4 and b in a)
    if field == "company_name":
        a, b = _norm_company(crm), _norm_company(site)
        return a == b or (len(a) > 2 and a in b) or (len(b) > 2 and b in a)
    if field == "postal_code":
        return _norm_text(crm)[:5] == _norm_text(site)[:5]
    if field in ("founder_name", "other_people"):
        return _norm_text(crm) in _norm_text(site) or _norm_text(site) in _norm_text(crm)
    return _norm_text(crm) == _norm_text(site)


def compare(contact: dict, scraped_flat: dict, scrape: dict) -> tuple[dict, dict]:
    new_data: dict[str, str] = {}
    changes: dict[str, dict] = {}
    multi = {
        "email": scrape.get("emails") or [], "additional_emails": scrape.get("emails") or [],
        "phone": scrape.get("phones") or [], "additional_phones": scrape.get("phones") or [],
        "whatsapp": [scrape.get("whatsapp")] if scrape.get("whatsapp") else [],
    }
    for field in SCRAPED_FIELDS:
        site = scraped_flat.get(field)
        if not site:
            continue
        crm = contact.get(field, "")
        if field == "website" and contact.get("website_source") != "contact":
            crm = ""
        if not crm:
            new_data.setdefault(field, site)  # incl. website derived from the email domain
            continue
        # additional_* are secondary lists: a mismatch there is not a "change"
        if field in ("additional_emails", "additional_phones", "other_people"):
            continue
        if field == "email" and not _same(field, crm, site, multi["email"]):
            # jane@acme.com in CRM vs info@acme.com on the site is not a change,
            # it is a second mailbox. Only a different domain is a real change.
            crm_dom = crm.rpartition("@")[2].lower()
            site_doms = {e.rpartition("@")[2].lower() for e in multi["email"]}
            if crm_dom in site_doms:
                others = [e for e in multi["email"] if e.lower() != crm.lower()]
                if others and not contact.get("additional_emails"):
                    new_data["additional_emails"] = ", ".join(others)
                continue
        if not _same(field, crm, site, multi.get(field, [site])):
            changes[field] = {"crm_value": crm, "website_value": site}
    return new_data, changes


def build_result(job_id: str, contact: dict, scrape: dict | None, *,
                 error: str | None = None) -> dict:
    now = datetime.now(timezone.utc).isoformat()
    base = {
        "job_id": job_id,
        "contact_id": contact.get("contact_id", ""),
        "contact_name": contact.get("full_name", ""),
        "contact_email": contact.get("email", ""),
        "website": contact.get("website", ""),
        "website_source": contact.get("website_source", ""),
        "processed_at": now,
    }
    if error or scrape is None:
        return {**base, "status": "error", "message": error or "scrape failed",
                "has_new_data": False, "has_changes": False, "new_fields_count": 0,
                "changes_count": 0, "new_data": {}, "changes": {}, "scraped": {}}
    if not scrape.get("reachable"):
        errs = scrape.get("errors") or []
        # 401/403/429/503 on every try = the site is up but refuses automated
        # visitors (bot protection). Different from a dead / mistyped domain.
        blocked = any(re.search(r"HTTP (?:401|403|429|503)\b", e) for e in errs)
        return {**base, "status": "blocked" if blocked else "unreachable",
                "message": "; ".join(scrape.get("errors") or [])[:500] or "website not reachable",
                "has_new_data": False, "has_changes": False, "new_fields_count": 0,
                "changes_count": 0, "new_data": {}, "changes": {}, "scraped": {}}

    flat = flatten_scrape(scrape)
    new_data, changes = compare(contact, flat, scrape)
    found_any = any(k for k in flat if k not in ("website",))
    return {
        **base,
        "website": scrape.get("website") or base["website"],
        "status": "success" if found_any else "no_data",
        "message": "" if found_any else "website reachable but no contact data found",
        "has_new_data": bool(new_data),
        "has_changes": bool(changes),
        "new_fields_count": len(new_data),
        "changes_count": len(changes),
        "new_data": new_data,
        "changes": changes,
        "scraped": flat,
        "pages_scanned": scrape.get("pages_scanned", []),
        "via_provider": scrape.get("via_provider", False),
        "scrape_seconds": scrape.get("duration_s"),
    }
