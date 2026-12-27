import os
import re
import time
import requests
import dns.resolver
from bs4 import BeautifulSoup
from datetime import datetime, timezone
from urllib.parse import urljoin, urlparse
from concurrent.futures import ThreadPoolExecutor, as_completed
from supabase import create_client, Client

supabase: Client = create_client(os.environ["SUPABASE_URL"], os.environ["SUPABASE_SERVICE_KEY"])
GCP_PLACES_KEY = os.environ["GCP_PLACES_KEY"]
PLACES_SEARCH_URL = "".join(["https://", "places.", "googleapis.", "com/v1/places:searchText"])

FIELD_MASK = (
    "places.id,places.displayName,places.formattedAddress,places.location,"
    "places.nationalPhoneNumber,places.websiteUri,places.rating,"
    "places.userRatingCount,places.googleMapsUri,places.businessStatus,"
    "places.regularOpeningHours.weekdayDescriptions,places.types,nextPageToken"
)

EMAIL_REGEX = re.compile(r"[a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\.[a-zA-Z]{2,}")
JUNK_DOMAINS = {
    "sentry.io", "wixpress.com", "example.com", "domain.com",
    "email.com", "squarespace.com", "wordpress.com", "godaddy.com", "schema.org"
}
mx_cache = {}

def safe_db(fn, retries=4):
    for i in range(retries):
        try:
            return fn()
        except Exception:
            if i == retries - 1:
                raise
            time.sleep(2 * (i + 1))

def check_and_increment_quota() -> bool:
    month_key = datetime.now(timezone.utc).strftime("%Y-%m")
    res = safe_db(lambda: supabase.table("api_usage_log").select("*").eq("month_key", month_key).execute())
    if not res.data:
        safe_db(lambda: supabase.table("api_usage_log").insert({"month_key": month_key, "calls_made": 0, "max_allowed": 980}).execute())
        calls_made, max_allowed = 0, 980
    else:
        calls_made = res.data[0]["calls_made"]
        max_allowed = res.data[0]["max_allowed"]

    if calls_made >= max_allowed:
        return False

    safe_db(lambda: supabase.table("api_usage_log").update({
        "calls_made": calls_made + 1,
        "updated_at": datetime.now(timezone.utc).isoformat()
    }).eq("month_key", month_key).execute())
    return True

def slugify(text: str) -> str:
    text = re.sub(r"[^a-z0-9\s-]", "", text.lower().strip())
    return re.sub(r"[\s_-]+", "-", text).strip("-")

def parse_us_address(addr: str):
    if not addr:
        return None, None, None
    parts = [p.strip() for p in addr.split(",")]
    if len(parts) < 3:
        return None, None, None
    sz = parts[-2].split()
    return parts[-3], (sz[0] if sz else None), (sz[1] if len(sz) > 1 else None)

def run_places_discovery(max_seeds=40):
    seeds = safe_db(lambda: supabase.table("scrape_seeds").select("*").eq("region", "US").in_("status", ["pending", "in_progress"]).limit(max_seeds).execute()).data or []
    saved = 0
    for seed in seeds:
        page_token = seed.get("next_page_token")
        query = f"{seed['niche']} in {seed['location_query']}"
        for _ in range(3):
            if not check_and_increment_quota():
                print("[QUOTA LOCK] Monthly Places API limit reached. Halting Places calls ($0 safety lock).")
                return saved

            headers = {
                "Content-Type": "application/json",
                "X-Goog-Api-Key": GCP_PLACES_KEY,
                "X-Goog-FieldMask": FIELD_MASK
            }
            payload = {"textQuery": query, "languageCode": "en", "regionCode": "US", "pageSize": 20}
            if page_token:
                payload["pageToken"] = page_token

            resp = requests.post(PLACES_SEARCH_URL, headers=headers, json=payload, timeout=25)
            if resp.status_code != 200:
                print(f"[API STOP] {resp.status_code}: {resp.text[:160]}")
                return saved

            data = resp.json()
            rows = []
            for p in data.get("places", []):
                if p.get("businessStatus") == "CLOSED_PERMANENTLY":
                    continue
                pid = p.get("id")
                name = (p.get("displayName") or {}).get("text", "").strip()
                if not pid or not name:
                    continue
                addr = p.get("formattedAddress", "")
                city, state, zip_c = parse_us_address(addr)
                loc = p.get("location") or {}
                slug_parts = "-".join([x for x in [slugify(name), slugify(city or ""), slugify(state or ""), pid[-6:].lower()] if x])

                rows.append({
                    "place_id": pid,
                    "niche": seed["niche"],
                    "region": "US",
                    "business_name": name,
                    "address": addr,
                    "city": city,
                    "state": state,
                    "zip_code": zip_c,
                    "lat": loc.get("latitude"),
                    "lng": loc.get("longitude"),
                    "phone": p.get("nationalPhoneNumber"),
                    "website": p.get("websiteUri"),
                    "rating": p.get("rating"),
                    "review_count": p.get("userRatingCount"),
                    "google_maps_url": p.get("googleMapsUri"),
                    "business_status": p.get("businessStatus", "OPERATIONAL"),
                    "opening_hours": (p.get("regularOpeningHours") or {}).get("weekdayDescriptions", []),
                    "types": p.get("types", []),
                    "slug": slug_parts,
                    "enrichment_status": "discovered",
                    "updated_at": datetime.now(timezone.utc).isoformat()
                })
            if rows:
                safe_db(lambda r=rows: supabase.table("local_leads").upsert(r, on_conflict="place_id").execute())
                saved += len(rows)

            page_token = data.get("nextPageToken")
            if not page_token:
                safe_db(lambda sid=seed["id"]: supabase.table("scrape_seeds").update({"status": "completed", "next_page_token": None}).eq("id", sid).execute())
                break
            safe_db(lambda sid=seed["id"], pt=page_token: supabase.table("scrape_seeds").update({"status": "in_progress", "next_page_token": pt}).eq("id", sid).execute())
            time.sleep(2.1)
    return saved

def has_mx(domain: str) -> bool:
    if domain not in mx_cache:
        try:
            mx_cache[domain] = len(dns.resolver.resolve(domain, "MX", lifetime=3)) > 0
        except Exception:
            mx_cache[domain] = False
    return mx_cache[domain]

def enrich_one(lead: dict):
    url = lead.get("website")
    if not url:
        return lead["place_id"], [], {}, {"has_website": False}, 40
    if not url.startswith("http"):
        url = "https://" + url
    headers = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36"}
    emails, socials, flags = set(), {}, {"has_website": True, "https": url.startswith("https://"), "has_schema": False}
    pages = [url]
    try:
        resp = requests.get(url, headers=headers, timeout=8)
        if resp.status_code == 200:
            soup = BeautifulSoup(resp.text, "html.parser")
            if soup.find("script", type="application/ld+json"):
                flags["has_schema"] = True
            for a in soup.find_all("a", href=True):
                href = a["href"].strip()
                low = href.lower()
                if any(k in low for k in ["contact", "about"]):
                    full = urljoin(url, href)
                    if urlparse(full).netloc == urlparse(url).netloc and full not in pages:
                        pages.append(full)
                for s in ("facebook", "instagram", "linkedin", "youtube"):
                    if f"{s}.com/" in low and "sharer" not in low:
                        socials[s] = href
            for p_url in pages[:3]:
                try:
                    r = resp if p_url == url else requests.get(p_url, headers=headers, timeout=6)
                    for m in EMAIL_REGEX.findall(r.text):
                        em = m.lower().strip(".")
                        dom = em.split("@")[-1]
                        if dom not in JUNK_DOMAINS and not em.endswith((".png", ".jpg", ".jpeg", ".gif", ".svg", ".webp", ".css", ".js")) and has_mx(dom):
                            emails.add(em)
                except Exception:
                    continue
    except Exception as e:
        flags["error"] = str(e)[:80]

    score = 40 + (15 if flags["has_website"] else 0) + (10 if flags["https"] else 0) + (10 if flags["has_schema"] else 0) + (15 if (lead.get("review_count") or 0) >= 50 else 0)
    return lead["place_id"], sorted(emails), socials, flags, min(score, 100)

def run_web_enrichment(max_sites=600):
    for _ in range(max_sites // 150):
        leads = safe_db(lambda: supabase.table("local_leads").select("place_id,website,review_count").eq("region", "US").eq("enrichment_status", "discovered").limit(150).execute()).data or []
        if not leads:
            break
        with ThreadPoolExecutor(max_workers=12) as ex:
            results = [f.result() for f in as_completed([ex.submit(enrich_one, l) for l in leads])]
        for pid, emails, socials, flags, score in results:
            safe_db(lambda p=pid, e=emails, s=socials, fl=flags, sc=score: supabase.table("local_leads").update({
                "emails": e,
                "socials": s,
                "audit_data": fl,
                "audit_score": sc,
                "enrichment_status": "enriched" if e else "enriched_no_email",
                "updated_at": datetime.now(timezone.utc).isoformat()
            }).eq("place_id", p).execute())

if __name__ == "__main__":
    added = run_places_discovery(max_seeds=40)
    print(f"Places discovery saved: {added}")
    run_web_enrichment(max_sites=600)
    print("Hourly cycle finished cleanly.")
